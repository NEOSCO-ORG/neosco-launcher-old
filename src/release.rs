use std::path::Path;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

#[derive(Debug, Clone)]
pub struct ReleaseClient {
    pub base_url: String,
    pub repo: String,
    pub token: String,
    client: reqwest::Client,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IndexEntry {
    pub component: String,
    pub version: String,
    pub os: String,
    pub arch: String,
    pub path: String,
    pub sha256: String,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArtifactIndex {
    pub schema_version: u32,
    pub channel: String,
    pub sequence: u64,
    pub generated_at: String,
    pub artifacts: Vec<IndexEntry>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReleaseConfig {
    pub url: Option<String>,
    pub repo: Option<String>,
    pub token: Option<String>,
}

/// Persisted index entry for a named release source. Tokens are never stored
/// here; they live in encrypted settings keyed by source name.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StoredReleaseSource {
    pub name: String,
    pub url: String,
    pub repo: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReleaseSourceInfo {
    pub name: String,
    pub url: String,
    pub repo: String,
    pub token_set: bool,
    pub default: bool,
}

/// Platform names used by the artifact manifest and index.
pub fn platform_os() -> &'static str {
    match std::env::consts::OS {
        "macos" => "macos",
        "windows" => "windows",
        "linux" => "linux",
        _ => "any",
    }
}

pub fn platform_arch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        _ => "any",
    }
}

impl ReleaseClient {
    pub fn new(base_url: String, repo: String, token: String) -> Result<Self> {
        if repo.trim().is_empty() {
            bail!("release repository is required");
        }
        if token.trim().is_empty() {
            bail!("release read token is required");
        }
        let client = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(10))
            .read_timeout(std::time::Duration::from_secs(60))
            .build()?;
        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            repo,
            token,
            client,
        })
    }

    pub fn auth(&self, builder: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        builder.bearer_auth(&self.token)
    }

    pub async fn fetch_index(&self, channel: &str) -> Result<ArtifactIndex> {
        let path = format!(
            "/api/v1/repositories/{}/download/{channel}/index.json",
            self.repo
        );
        let response = self
            .auth(self.client.get(format!("{}{path}", self.base_url)))
            .send()
            .await
            .with_context(|| format!("fetch {channel}/index.json"))?;
        let status = response.status();
        if status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::FORBIDDEN {
            bail!("artifact store rejected the read token (revoked or out of scope)");
        }
        if status == reqwest::StatusCode::NOT_FOUND {
            bail!(
                "artifact store has no {channel}/index.json for repository {}",
                self.repo
            );
        }
        if !status.is_success() {
            bail!(
                "artifact store returned {status} for {channel}/index.json: {}",
                response.text().await.unwrap_or_default()
            );
        }
        let body = response.bytes().await.context("read index body")?;
        let index: ArtifactIndex = serde_json::from_slice(&body).context("parse index")?;
        if index.channel != channel {
            bail!(
                "index channel mismatch: expected {channel}, got {}",
                index.channel
            );
        }
        Ok(index)
    }

    pub async fn resolve(
        &self,
        component: &str,
        channel: &str,
        version: Option<&str>,
    ) -> Result<IndexEntry> {
        let index = self.fetch_index(channel).await?;
        self.resolve_from_index(index, component, channel, version)
    }

    /// Resolve with a monotonic index-sequence guard. A lower sequence than the
    /// last accepted one is treated as a rollback and rejected.
    pub async fn resolve_checked(
        &self,
        component: &str,
        channel: &str,
        version: Option<&str>,
        minimum_sequence: Option<u64>,
    ) -> Result<(IndexEntry, u64)> {
        let index = self.fetch_index(channel).await?;
        if let Some(minimum) = minimum_sequence {
            if index.sequence < minimum {
                bail!(
                    "index rollback for repository {} channel {channel}: got sequence {}, previously accepted {minimum}",
                    self.repo,
                    index.sequence
                );
            }
        }
        let sequence = index.sequence;
        let entry = self.resolve_from_index(index, component, channel, version)?;
        Ok((entry, sequence))
    }

    pub fn resolve_from_index(
        &self,
        index: ArtifactIndex,
        component: &str,
        channel: &str,
        version: Option<&str>,
    ) -> Result<IndexEntry> {
        let os = platform_os();
        let arch = platform_arch();
        let mut candidates: Vec<IndexEntry> = index
            .artifacts
            .into_iter()
            .filter(|entry| entry.component == component)
            .filter(|entry| entry.os == "any" || entry.os == os)
            .filter(|entry| entry.arch == "any" || entry.arch == arch)
            .filter(|entry| version.is_none_or(|wanted| entry.version == wanted))
            .collect();
        candidates.sort_by(|a, b| {
            let a_exact = (a.os == os) as u8 + (a.arch == arch) as u8;
            let b_exact = (b.os == os) as u8 + (b.arch == arch) as u8;
            b_exact.cmp(&a_exact)
        });
        let selected = candidates.into_iter().next().ok_or_else(|| {
            anyhow::anyhow!(
                "no artifact for {component} on {channel} for {os}/{arch}{} in repository {}",
                version
                    .map(|value| format!(" version {value}"))
                    .unwrap_or_default(),
                self.repo
            )
        })?;
        // F-35: Validate 64 ASCII hex chars so downstream slicing never panics.
        if selected.sha256.len() != 64
            || !selected
                .sha256
                .chars()
                .all(|character| character.is_ascii_hexdigit())
        {
            bail!(
                "invalid sha256 digest in index for {} {}",
                selected.component,
                selected.version
            );
        }
        Ok(selected)
    }

    pub async fn download(&self, entry: &IndexEntry, destination: &Path) -> Result<()> {
        if entry.path.starts_with('/') || entry.path.contains("..") {
            bail!("invalid artifact path {}", entry.path);
        }
        let path = format!("/api/v1/repositories/{}/download/{}", self.repo, entry.path);
        let response = self
            .auth(self.client.get(format!("{}{path}", self.base_url)))
            .send()
            .await
            .with_context(|| format!("download {}", entry.path))?;
        let status = response.status();
        if status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::FORBIDDEN {
            bail!("artifact store rejected the read token (revoked or out of scope)");
        }
        if !status.is_success() {
            bail!(
                "artifact store returned {status} for {}: {}",
                entry.path,
                response.text().await.unwrap_or_default()
            );
        }

        let temporary = destination.with_extension("part");
        let mut file = tokio::fs::File::create(&temporary)
            .await
            .with_context(|| format!("create {}", temporary.display()))?;
        let mut hasher = Sha256::new();
        let mut response = response;
        while let Some(chunk) = response.chunk().await.context("read artifact body")? {
            hasher.update(&chunk);
            file.write_all(&chunk).await?;
        }
        file.flush().await?;
        let actual = hex::encode(hasher.finalize());
        if !actual.eq_ignore_ascii_case(&entry.sha256) {
            let _ = tokio::fs::remove_file(&temporary).await;
            bail!(
                "sha256 mismatch for {}: expected {}, got {}",
                entry.path,
                entry.sha256,
                actual
            );
        }
        tokio::fs::rename(&temporary, destination)
            .await
            .with_context(|| format!("rename {}", destination.display()))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(component: &str, version: &str, os: &str, arch: &str, sha256: &str) -> IndexEntry {
        IndexEntry {
            component: component.into(),
            version: version.into(),
            os: os.into(),
            arch: arch.into(),
            path: format!("{component}/{version}/artifact.tar.gz"),
            sha256: sha256.into(),
            size: 123,
        }
    }

    #[test]
    fn preserves_index_publication_order_for_rollbacks_and_validates_sha256() {
        let client = ReleaseClient::new(
            "https://artifacts.example".into(),
            "repo".into(),
            "tok".into(),
        )
        .unwrap();
        let valid_sha = "a".repeat(64);
        // F-11: Index-level rollback prepends older version 1.1.0 ahead of broken 1.2.0.
        let index = ArtifactIndex {
            schema_version: 1,
            channel: "stable".into(),
            sequence: 5,
            generated_at: "2026-12-07T00:00:00Z".into(),
            artifacts: vec![
                entry("app", "1.1.0", "any", "any", &valid_sha),
                entry("app", "1.2.0", "any", "any", &valid_sha),
            ],
        };
        let resolved = client
            .resolve_from_index(index, "app", "stable", None)
            .unwrap();
        assert_eq!(resolved.version, "1.1.0");

        // F-35: Short or non-hex sha256 is rejected safely instead of panicking later.
        let bad_index = ArtifactIndex {
            schema_version: 1,
            channel: "stable".into(),
            sequence: 6,
            generated_at: "2026-12-07T00:00:00Z".into(),
            artifacts: vec![entry("app", "1.3.0", "any", "any", "short")],
        };
        assert!(client
            .resolve_from_index(bad_index, "app", "stable", None)
            .is_err());
    }
}
