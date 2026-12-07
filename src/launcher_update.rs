use std::path::Path;

use anyhow::{bail, Context, Result};

use crate::github::{release_version, select_asset, GithubReleases};

pub async fn check(repository: &str, channel: &str) -> Result<serde_json::Value> {
    let (owner, repo) = repository
        .split_once('/')
        .ok_or_else(|| anyhow::anyhow!("update repository must be owner/repo"))?;
    let github = GithubReleases::new(owner, repo)?;
    let release = github.latest_for_channel(channel).await?;
    let latest = release_version(&release);
    let current = env!("CARGO_PKG_VERSION").to_string();
    let (update_available, downgrade) = version_status(&current, &latest)?;
    let asset = select_asset(&release)?;
    Ok(serde_json::json!({
        "currentVersion": current,
        "latestVersion": latest,
        "channel": channel,
        "updateAvailable": update_available,
        "downgrade": downgrade,
        "notes": release.body,
        "asset": asset.name,
        "rollbackAvailable": std::env::current_exe()
            .ok()
            .map(|path| path.with_extension("previous").is_file())
            .unwrap_or(false),
    }))
}

fn version_status(current: &str, latest: &str) -> Result<(bool, bool)> {
    let current = semver::Version::parse(current)?;
    let latest = semver::Version::parse(latest)?;
    Ok((latest > current, latest < current))
}

#[derive(Debug, Clone)]
pub struct UpdateOutcome {
    pub version: String,
    pub asset: String,
    pub sha256: String,
    pub already_current: bool,
}

fn check_update_allowed(current: &str, latest: &str, allow_downgrade: bool) -> Result<bool> {
    let (update_available, downgrade) = version_status(current, latest)?;
    if !update_available && !downgrade {
        return Ok(false);
    }
    if downgrade && !allow_downgrade {
        bail!(
            "refusing to downgrade launcher from {current} to {latest}; pass --allow-downgrade to override"
        );
    }
    Ok(true)
}

fn locate_extracted_binary(
    extracted: &Path,
    expected_relative: &str,
) -> Result<std::path::PathBuf> {
    let direct = extracted.join(expected_relative);
    if direct.is_file() {
        return Ok(direct);
    }
    if let Some(file_name) = Path::new(expected_relative).file_name() {
        let flattened = extracted.join(file_name);
        if flattened.is_file() {
            return Ok(flattened);
        }
    }
    bail!(
        "launcher executable {} is missing from extracted update archive",
        expected_relative
    )
}

/// Downloads and installs a launcher update. This is only called from an
/// explicit CLI/desktop action; there is no background or self-update path.
pub async fn run(repository: &str, channel: &str, allow_downgrade: bool) -> Result<UpdateOutcome> {
    let (owner, repo) = repository
        .split_once('/')
        .ok_or_else(|| anyhow::anyhow!("update repository must be owner/repo"))?;
    let github = GithubReleases::new(owner, repo)?;
    let release = github.latest_for_channel(channel).await?;
    let latest = release_version(&release);
    let current = env!("CARGO_PKG_VERSION");
    let selected = select_asset(&release)?;
    if !check_update_allowed(current, &latest, allow_downgrade)? {
        return Ok(UpdateOutcome {
            version: latest,
            asset: selected.name.to_string(),
            sha256: selected.sha256,
            already_current: true,
        });
    }
    let asset = github.asset(&release, selected.name).await?;
    if asset.size == 0 {
        bail!("release {} asset {} is empty", release.tag_name, asset.name);
    }

    let temp =
        std::env::temp_dir().join(format!("neosco-launcher-update-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&temp)?;
    let result = async {
        let archive = temp.join(selected.name);
        github.download(&asset, &archive).await?;
        github.verify_asset(&asset, &archive).await?;

        let extracted = temp.join("extracted");
        std::fs::create_dir_all(&extracted)?;
        crate::archive::extract_tar_gz_exact(&archive, &extracted)?;
        let binary = locate_extracted_binary(&extracted, selected.binary)?;
        install_binary(&binary, &std::env::current_exe()?)?;
        Ok(UpdateOutcome {
            version: latest,
            asset: selected.name.to_string(),
            sha256: selected.sha256,
            already_current: false,
        })
    }
    .await;
    let _ = std::fs::remove_dir_all(&temp);
    result
}

fn previous_path(current_exe: &Path) -> std::path::PathBuf {
    current_exe.with_extension("previous")
}

pub fn rollback(current_exe: &Path) -> Result<()> {
    let current_exe = current_exe
        .canonicalize()
        .unwrap_or_else(|_| current_exe.to_path_buf());
    let previous = previous_path(&current_exe);
    if !previous.is_file() {
        bail!("no previous launcher binary at {}", previous.display());
    }
    let staging = current_exe.with_extension(format!("rollback-{}", uuid::Uuid::new_v4()));
    std::fs::copy(&previous, &staging).with_context(|| format!("stage {}", staging.display()))?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut permissions = std::fs::metadata(&staging)?.permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&staging, permissions)?;
        std::fs::rename(&staging, &current_exe)
            .with_context(|| format!("restore {}", current_exe.display()))?;
    }

    #[cfg(not(unix))]
    {
        let failed = current_exe.with_extension("failed");
        let _ = std::fs::remove_file(&failed);
        std::fs::rename(&current_exe, &failed)
            .with_context(|| format!("move current executable {}", current_exe.display()))?;
        std::fs::rename(&staging, &current_exe)
            .with_context(|| format!("restore {}", current_exe.display()))?;
    }
    Ok(())
}

pub fn install_binary(new_binary: &Path, current_exe: &Path) -> Result<()> {
    let current_exe = current_exe
        .canonicalize()
        .unwrap_or_else(|_| current_exe.to_path_buf());
    let previous = previous_path(&current_exe);
    let _ = std::fs::remove_file(&previous);
    std::fs::copy(&current_exe, &previous)
        .with_context(|| format!("keep previous launcher at {}", previous.display()))?;
    let staging = current_exe.with_extension(format!("new-{}", uuid::Uuid::new_v4()));
    std::fs::copy(new_binary, &staging).with_context(|| format!("stage {}", staging.display()))?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut permissions = std::fs::metadata(&staging)?.permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&staging, permissions)?;
        std::fs::rename(&staging, &current_exe)
            .with_context(|| format!("replace {}", current_exe.display()))?;
    }

    #[cfg(not(unix))]
    {
        let old = current_exe.with_extension("old");
        let _ = std::fs::remove_file(&old);
        std::fs::rename(&current_exe, &old)
            .with_context(|| format!("move running executable {}", current_exe.display()))?;
        std::fs::rename(&staging, &current_exe)
            .with_context(|| format!("replace {}", current_exe.display()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compares_versions_without_string_ordering() {
        assert_eq!(version_status("0.9.0", "0.10.0").unwrap(), (true, false));
        assert_eq!(version_status("1.0.0", "1.0.0").unwrap(), (false, false));
        assert_eq!(version_status("1.1.0", "1.0.9").unwrap(), (false, true));
        // F-27: same version is a no-op; downgrade is rejected unless allowed.
        assert_eq!(
            check_update_allowed("0.5.0", "0.5.0", false).unwrap(),
            false
        );
        assert!(check_update_allowed("0.5.0", "0.4.0", false).is_err());
        assert_eq!(check_update_allowed("0.5.0", "0.4.0", true).unwrap(), true);
        assert_eq!(check_update_allowed("0.5.0", "0.6.0", false).unwrap(), true);
    }

    #[test]
    fn locates_nested_and_flattened_macos_binary() {
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("nested");
        std::fs::create_dir_all(nested.join("bin")).unwrap();
        std::fs::write(nested.join("bin/neosco-launcher"), b"bin").unwrap();
        assert_eq!(
            locate_extracted_binary(&nested, "bin/neosco-launcher").unwrap(),
            nested.join("bin/neosco-launcher")
        );

        let flat = dir.path().join("flat");
        std::fs::create_dir_all(&flat).unwrap();
        std::fs::write(flat.join("neosco-launcher"), b"bin").unwrap();
        assert_eq!(
            locate_extracted_binary(&flat, "bin/neosco-launcher").unwrap(),
            flat.join("neosco-launcher")
        );
    }

    #[test]
    fn keeps_the_previous_binary_and_can_roll_back() {
        let directory = tempfile::tempdir().unwrap();
        let current = directory.path().join("neosco-launcher");
        let new = directory.path().join("new-launcher");
        std::fs::write(&current, b"old").unwrap();
        std::fs::write(&new, b"new").unwrap();
        install_binary(&new, &current).unwrap();
        assert_eq!(std::fs::read(&current).unwrap(), b"new");
        assert_eq!(
            std::fs::read(current.with_extension("previous")).unwrap(),
            b"old"
        );
        rollback(&current).unwrap();
        assert_eq!(std::fs::read(&current).unwrap(), b"old");
    }

    #[test]
    fn replaces_binary_and_sets_executable_mode() {
        let directory = tempfile::tempdir().unwrap();
        let current = directory.path().join("neosco-launcher");
        let new = directory.path().join("new-launcher");
        std::fs::write(&current, b"old").unwrap();
        std::fs::write(&new, b"new").unwrap();
        install_binary(&new, &current).unwrap();
        assert_eq!(std::fs::read(&current).unwrap(), b"new");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_ne!(
                std::fs::metadata(&current).unwrap().permissions().mode() & 0o111,
                0
            );
        }
    }
}
