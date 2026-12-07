use std::fs::File;
use std::path::{Component, Path};

use anyhow::{bail, Context, Result};
use flate2::read::GzDecoder;
use tar::Archive;

pub fn extract_tar_gz(archive_path: &Path, target: &Path) -> Result<()> {
    extract_tar_gz_options(archive_path, target, true)
}

/// Extract a tar.gz archive without flattening a single top-level directory.
pub fn extract_tar_gz_exact(archive_path: &Path, target: &Path) -> Result<()> {
    extract_tar_gz_options(archive_path, target, false)
}

fn extract_tar_gz_options(archive_path: &Path, target: &Path, flatten: bool) -> Result<()> {
    let file = File::open(archive_path)
        .with_context(|| format!("open archive {}", archive_path.display()))?;
    let decoder = GzDecoder::new(file);
    let mut archive = Archive::new(decoder);
    for entry in archive.entries().context("read tar entries")? {
        let mut entry = entry?;
        let entry_type = entry.header().entry_type();
        if entry_type.is_symlink() || entry_type.is_hard_link() {
            let path = entry.path()?.to_path_buf();
            bail!("archive entry uses forbidden link type: {}", path.display());
        }
        let path = entry.path()?.to_path_buf();
        if path.is_absolute()
            || path
                .components()
                .any(|component| matches!(component, Component::ParentDir))
        {
            bail!("archive entry escapes target: {}", path.display());
        }
        entry.unpack_in(target)?;
    }
    if flatten {
        flatten_single_root(target)?;
    }
    Ok(())
}

/// Extract an application artifact archive and require its manifest.
pub fn extract_artifact_tar_gz(archive_path: &Path, target: &Path) -> Result<()> {
    extract_tar_gz(archive_path, target)?;
    if !target.join("manifest.json").exists() {
        bail!("archive does not contain manifest.json");
    }
    Ok(())
}

fn flatten_single_root(target: &Path) -> Result<()> {
    let entries: Vec<_> = std::fs::read_dir(target)?.filter_map(Result::ok).collect();
    if entries.len() == 1 && entries[0].path().is_dir() {
        let root = entries[0].path();
        for entry in std::fs::read_dir(&root)? {
            let entry = entry?;
            std::fs::rename(entry.path(), target.join(entry.file_name()))?;
        }
        std::fs::remove_dir(root)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use std::io::Write;

    fn archive(files: &[(&str, &[u8])]) -> Vec<u8> {
        let encoder = GzEncoder::new(Vec::new(), Compression::default());
        let mut builder = tar::Builder::new(encoder);
        for (path, data) in files {
            let mut header = tar::Header::new_gnu();
            header.set_size(data.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder.append_data(&mut header, path, *data).unwrap();
        }
        let encoder = builder.into_inner().unwrap();
        encoder.finish().unwrap()
    }

    #[test]
    fn extracts_flat_and_single_root_archives() {
        let directory = tempfile::tempdir().unwrap();
        let flat = directory.path().join("flat.tar.gz");
        std::fs::write(&flat, archive(&[("manifest.json", b"{}")])).unwrap();
        let target = directory.path().join("flat");
        std::fs::create_dir_all(&target).unwrap();
        extract_artifact_tar_gz(&flat, &target).unwrap();
        assert!(target.join("manifest.json").exists());

        let nested = directory.path().join("nested.tar.gz");
        std::fs::write(
            &nested,
            archive(&[("app/manifest.json", b"{}"), ("app/dist/index.html", b"ok")]),
        )
        .unwrap();
        let target = directory.path().join("nested");
        std::fs::create_dir_all(&target).unwrap();
        extract_artifact_tar_gz(&nested, &target).unwrap();
        assert!(target.join("manifest.json").exists());
        assert!(target.join("dist/index.html").exists());
    }

    #[test]
    fn extracts_launcher_archive_without_manifest() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("launcher.tar.gz");
        std::fs::write(&path, archive(&[("neosco-launcher", b"binary")])).unwrap();
        let target = directory.path().join("launcher");
        std::fs::create_dir_all(&target).unwrap();
        extract_tar_gz(&path, &target).unwrap();
        assert_eq!(
            std::fs::read(target.join("neosco-launcher")).unwrap(),
            b"binary"
        );
        assert!(extract_artifact_tar_gz(&path, &target).is_err());
    }

    fn malicious_archive(name: &[u8], data: &[u8]) -> Vec<u8> {
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_entry_type(tar::EntryType::Regular);
        header.set_cksum();
        let bytes = header.as_mut_bytes();
        bytes[..name.len()].copy_from_slice(name);
        for byte in &mut bytes[148..156] {
            *byte = b' ';
        }
        let sum: u32 = bytes.iter().map(|byte| *byte as u32).sum();
        let checksum = format!("{:06o}\0 ", sum);
        bytes[148..156].copy_from_slice(checksum.as_bytes());

        let mut builder = tar::Builder::new(Vec::new());
        builder.append(&header, data).unwrap();
        let raw = builder.into_inner().unwrap();

        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&raw).unwrap();
        encoder.finish().unwrap()
    }

    #[test]
    fn rejects_parent_traversal() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("bad.tar.gz");
        std::fs::write(&path, malicious_archive(b"../escape", b"no")).unwrap();
        let target = directory.path().join("target");
        std::fs::create_dir_all(&target).unwrap();
        assert!(extract_tar_gz(&path, &target).is_err());
    }

    #[test]
    fn rejects_symlink_entries_and_preserves_exact_layout() {
        let directory = tempfile::tempdir().unwrap();
        // Symlink archive must be rejected (F-51).
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(tar::EntryType::Symlink);
        header.set_size(0);
        header.set_mode(0o777);
        header.set_cksum();
        let mut builder = tar::Builder::new(Vec::new());
        builder
            .append_link(&mut header, "link", "/etc/passwd")
            .unwrap();
        let raw = builder.into_inner().unwrap();
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&raw).unwrap();
        let sym_path = directory.path().join("symlink.tar.gz");
        std::fs::write(&sym_path, encoder.finish().unwrap()).unwrap();
        let target = directory.path().join("sym-target");
        std::fs::create_dir_all(&target).unwrap();
        assert!(extract_tar_gz(&sym_path, &target).is_err());

        // Exact extraction preserves bin/neosco-launcher (F-47).
        let mac_path = directory.path().join("mac.tar.gz");
        std::fs::write(&mac_path, archive(&[("bin/neosco-launcher", b"universal")])).unwrap();
        let exact_target = directory.path().join("exact");
        std::fs::create_dir_all(&exact_target).unwrap();
        extract_tar_gz_exact(&mac_path, &exact_target).unwrap();
        assert!(exact_target.join("bin/neosco-launcher").is_file());
    }
}
