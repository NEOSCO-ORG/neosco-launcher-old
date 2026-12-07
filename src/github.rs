use std::path::Path;

use anyhow::{bail, Context, Result};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::release::{platform_arch, platform_os};

#[derive(Debug, Clone)]
pub struct GithubReleases {
    owner: String,
    repo: String,
    client: reqwest::Client,
}

#[derive(Debug, Deserialize)]
pub struct Release {
    pub tag_name: String,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub draft: bool,
    #[serde(default)]
    pub prerelease: bool,
    pub assets: Vec<Asset>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Asset {
    pub name: String,
    pub size: u64,
    pub digest: Option<String>,
    pub browser_download_url: String,
}

/// The platform asset selected from a GitHub release.
#[derive(Debug, Clone)]
pub struct UpdateAsset {
    pub name: &'static str,
    pub binary: &'static str,
    pub sha256: String,
}

impl GithubReleases {
    pub fn new(owner: &str, repo: &str) -> Result<Self> {
        let client = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(10))
            .read_timeout(std::time::Duration::from_secs(120))
            .user_agent("neosco-launcher")
            .build()?;
        Ok(Self {
            owner: owner.to_string(),
            repo: repo.to_string(),
            client,
        })
    }

    pub async fn latest(&self) -> Result<Release> {
        let url = format!(
            "https://api.github.com/repos/{}/{}/releases/latest",
            self.owner, self.repo
        );
        let response = self
            .client
            .get(url)
            .header("Accept", "application/vnd.github+json")
            .send()
            .await
            .context("GitHub release lookup")?;
        if !response.status().is_success() {
            bail!(
                "GitHub release lookup returned {}: {}",
                response.status(),
                response.text().await.unwrap_or_default()
            );
        }
        response.json().await.context("parse GitHub release")
    }

    pub async fn latest_for_channel(&self, channel: &str) -> Result<Release> {
        match channel {
            "stable" => self.latest().await,
            "preview" => self
                .list(30)
                .await?
                .into_iter()
                .find(|release| !release.draft)
                .ok_or_else(|| anyhow::anyhow!("no preview release is available")),
            other => bail!("unsupported update channel {other}; use stable or preview"),
        }
    }

    pub async fn list(&self, limit: usize) -> Result<Vec<Release>> {
        let url = format!(
            "https://api.github.com/repos/{}/{}/releases?per_page={}",
            self.owner,
            self.repo,
            limit.clamp(1, 100)
        );
        let response = self
            .client
            .get(url)
            .header("Accept", "application/vnd.github+json")
            .send()
            .await
            .context("GitHub release list")?;
        if !response.status().is_success() {
            bail!(
                "GitHub release list returned {}: {}",
                response.status(),
                response.text().await.unwrap_or_default()
            );
        }
        response.json().await.context("parse GitHub releases")
    }

    pub async fn asset(&self, release: &Release, name: &str) -> Result<Asset> {
        release
            .assets
            .iter()
            .find(|asset| asset.name == name)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("release {} has no asset {name}", release.tag_name))
    }

    pub async fn download(&self, asset: &Asset, destination: &Path) -> Result<()> {
        let response = self
            .client
            .get(&asset.browser_download_url)
            .send()
            .await
            .with_context(|| format!("download {}", asset.name))?;
        if !response.status().is_success() {
            bail!(
                "download {} returned {}: {}",
                asset.name,
                response.status(),
                response.text().await.unwrap_or_default()
            );
        }
        let temporary = destination.with_extension("part");
        let mut file = tokio::fs::File::create(&temporary)
            .await
            .with_context(|| format!("create {}", temporary.display()))?;
        let mut response = response;
        while let Some(chunk) = response.chunk().await.context("read artifact body")? {
            file.write_all(&chunk).await?;
        }
        file.flush().await?;
        tokio::fs::rename(&temporary, destination).await?;
        Ok(())
    }

    pub async fn verify_asset(&self, asset: &Asset, path: &Path) -> Result<()> {
        let digest = asset
            .digest
            .as_deref()
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "GitHub release asset {} has no sha256 digest; refusing to install it",
                    asset.name
                )
            })?;
        let expected = digest.strip_prefix("sha256:").unwrap_or(digest);
        if expected.len() != 64 {
            bail!("unsupported digest for {}: {digest}", asset.name);
        }
        let bytes = tokio::fs::read(path).await?;
        let actual = hex::encode(Sha256::digest(&bytes));
        if !actual.eq_ignore_ascii_case(expected) {
            let _ = tokio::fs::remove_file(path).await;
            bail!(
                "sha256 mismatch for {}: expected {expected}, got {actual}",
                asset.name
            );
        }
        Ok(())
    }
}

/// Selects the launcher asset for this OS/arch. Release assets are named by
/// convention; GitHub's release API supplies their SHA-256 digests.
pub fn select_asset(release: &Release) -> Result<UpdateAsset> {
    let os = platform_os();
    let arch = platform_arch();
    let (name, binary) = match (os, arch) {
        ("linux", "amd64") => ("launcher-linux-amd64.tar.gz", "neosco-launcher"),
        ("macos", _) => ("launcher-macos-universal.tar.gz", "bin/neosco-launcher"),
        ("windows", "amd64") => ("launcher-windows-amd64.tar.gz", "neosco-launcher.exe"),
        _ => {
            bail!(
                "launcher release {} has no asset for {os}/{arch}",
                release.tag_name
            );
        }
    };
    let asset = release
        .assets
        .iter()
        .find(|asset| asset.name == name)
        .ok_or_else(|| anyhow::anyhow!("release {} has no asset {name}", release.tag_name))?;
    let digest = asset
        .digest
        .as_deref()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "GitHub release asset {} has no sha256 digest; refusing to install it",
                asset.name
            )
        })?;
    let sha256 = digest
        .strip_prefix("sha256:")
        .unwrap_or(digest)
        .to_ascii_lowercase();
    if sha256.len() != 64 {
        bail!("unsupported digest for {}: {digest}", asset.name);
    }
    Ok(UpdateAsset {
        name,
        binary,
        sha256,
    })
}

pub fn release_version(release: &Release) -> String {
    release.tag_name.trim_start_matches('v').to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn release(os_name: &str) -> Release {
        Release {
            tag_name: "v1.2.3".into(),
            body: Some("notes".into()),
            draft: false,
            prerelease: false,
            assets: vec![
                Asset {
                    name: "launcher-linux-amd64.tar.gz".into(),
                    size: 1,
                    digest: Some(format!("sha256:{}", "a".repeat(64))),
                    browser_download_url: format!("https://example.invalid/linux-{os_name}"),
                },
                Asset {
                    name: "launcher-macos-universal.tar.gz".into(),
                    size: 1,
                    digest: Some(format!("sha256:{}", "b".repeat(64))),
                    browser_download_url: "https://example.invalid/macos".into(),
                },
                Asset {
                    name: "launcher-windows-amd64.tar.gz".into(),
                    size: 1,
                    digest: Some(format!("sha256:{}", "c".repeat(64))),
                    browser_download_url: "https://example.invalid/windows".into(),
                },
            ],
        }
    }

    #[test]
    fn release_version_strips_the_tag_prefix() {
        assert_eq!(release_version(&release("linux")), "1.2.3");
    }

    #[test]
    fn selects_the_current_platform_asset() {
        let selected = select_asset(&release("linux")).unwrap();
        let os_name = platform_os();
        match os_name {
            "linux" => assert_eq!(selected.name, "launcher-linux-amd64.tar.gz"),
            "macos" => assert_eq!(selected.name, "launcher-macos-universal.tar.gz"),
            "windows" => assert_eq!(selected.name, "launcher-windows-amd64.tar.gz"),
            _ => {}
        }
        assert_eq!(selected.sha256.len(), 64);
    }
}
