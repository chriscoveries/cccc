//! Recovery hold state, atomic binary writes, and SHA-256 release verification
//! for `cccc update --keep-agents`.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Cursor, Read, Write};
use std::path::{Path, PathBuf};

use flate2::read::GzDecoder;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tar::Archive;
use tempfile::NamedTempFile;
use thiserror::Error;

use crate::HomeLayout;

pub const SHA256SUMS_ASSET_NAME: &str = "SHA256SUMS";
const RECOVERY_HOLD_FILENAME: &str = "update-recovery-hold.json";

#[derive(Debug, Error)]
pub enum UpdateHoldError {
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid SHA256SUMS line {0}: {1}")]
    InvalidChecksumLine(usize, String),
    #[error("missing checksum for `{0}` in SHA256SUMS")]
    MissingChecksum(String),
    #[error("checksum mismatch for `{0}`: expected {1}, got {2}")]
    ChecksumMismatch(String, String, String),
    #[error("unsupported platform: {0}/{1}")]
    UnsupportedPlatform(String, String),
    #[error("archive `{0}` error: {1}")]
    Archive(String, String),
}

/// Written when an interrupted or failed `cccc update --keep-agents` could not
/// prove the daemon recovered cleanly onto the previous binary. While present,
/// new updates and daemon adoption refuse to reuse a potentially stale process.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RecoveryHold {
    pub reason: String,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_version: Option<String>,
}

impl RecoveryHold {
    #[must_use]
    pub fn now(
        reason: impl Into<String>,
        attempt_id: Option<String>,
        failed_version: Option<String>,
    ) -> Self {
        Self {
            reason: reason.into(),
            created_at: chrono::Utc::now().to_rfc3339(),
            attempt_id,
            failed_version,
        }
    }
}

#[must_use]
pub fn recovery_hold_path(home: &HomeLayout) -> PathBuf {
    home.root().join(RECOVERY_HOLD_FILENAME)
}

pub fn read_recovery_hold(home: &HomeLayout) -> Result<Option<RecoveryHold>, UpdateHoldError> {
    let path = recovery_hold_path(home);
    match fs::read_to_string(&path) {
        Ok(raw) => Ok(Some(serde_json::from_str(&raw)?)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(UpdateHoldError::Io(err)),
    }
}

pub fn write_recovery_hold(home: &HomeLayout, hold: &RecoveryHold) -> Result<(), UpdateHoldError> {
    let path = recovery_hold_path(home);
    let data = serde_json::to_vec_pretty(hold)?;
    write_atomic_fsync(&path, &data)?;
    Ok(())
}

pub fn clear_recovery_hold(home: &HomeLayout) -> io::Result<()> {
    let path = recovery_hold_path(home);
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

/// Returns a human-readable refusal message when a recovery hold is active or
/// unreadable, or `None` when no hold is present.
#[must_use]
pub fn check_recovery_hold_message(home: &HomeLayout) -> Option<String> {
    let path = recovery_hold_path(home);
    match read_recovery_hold(home) {
        Ok(Some(hold)) => Some(format!(
            "update recovery hold is active ({}): {}. Inspect the daemon binary and remove {} once verified.",
            hold.created_at,
            hold.reason,
            path.display()
        )),
        Ok(None) => None,
        Err(err) => Some(format!(
            "update recovery hold file {} is unreadable ({err}); refusing to continue until inspected.",
            path.display()
        )),
    }
}

pub fn write_atomic_fsync(path: &Path, data: &[u8]) -> io::Result<()> {
    write_atomic_fsync_impl(path, data, false)
}

pub fn write_atomic_fsync_preserving_mode(path: &Path, data: &[u8]) -> io::Result<()> {
    write_atomic_fsync_impl(path, data, true)
}

fn write_atomic_fsync_impl(path: &Path, data: &[u8], preserve_mode: bool) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "path has no parent"))?;
    fs::create_dir_all(parent)?;
    let existing_perms = if preserve_mode {
        fs::metadata(path).ok().map(|m| m.permissions())
    } else {
        None
    };

    let mut tmp = NamedTempFile::new_in(parent)?;
    tmp.write_all(data)?;
    tmp.as_file().sync_all()?;

    if let Some(perms) = existing_perms {
        tmp.as_file().set_permissions(perms)?;
    } else if preserve_mode {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            tmp.as_file()
                .set_permissions(fs::Permissions::from_mode(0o755))?;
        }
    }

    tmp.persist(path).map_err(|err| err.error)?;
    #[cfg(unix)]
    if let Ok(dir) = File::open(parent) {
        let _ = dir.sync_all();
    }
    Ok(())
}

fn encode_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[must_use]
pub fn sha256_hex(bytes: &[u8]) -> String {
    encode_hex(&Sha256::digest(bytes))
}

pub fn sha256_file(path: &Path) -> io::Result<String> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    io::copy(&mut file, &mut hasher)?;
    Ok(encode_hex(&hasher.finalize()))
}

pub fn parse_sha256sums(text: &str) -> Result<BTreeMap<String, String>, UpdateHoldError> {
    let mut map = BTreeMap::new();
    for (idx, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut parts = line.split_whitespace();
        let Some(hash) = parts.next() else {
            continue;
        };
        let Some(name_raw) = parts.next() else {
            return Err(UpdateHoldError::InvalidChecksumLine(
                idx + 1,
                "missing filename".into(),
            ));
        };
        let hash_lower = hash.to_ascii_lowercase();
        if hash_lower.len() != 64 || !hash_lower.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(UpdateHoldError::InvalidChecksumLine(
                idx + 1,
                format!("invalid sha256 `{hash}`"),
            ));
        }
        let name = name_raw.trim_start_matches('*').trim_start_matches("./");
        map.insert(name.to_owned(), hash_lower);
    }
    Ok(map)
}

pub fn verify_bytes_against_sha256sums(
    asset_name: &str,
    archive_bytes: &[u8],
    sums_text: &str,
) -> Result<String, UpdateHoldError> {
    let sums = parse_sha256sums(sums_text)?;
    let expected = sums
        .get(asset_name)
        .ok_or_else(|| UpdateHoldError::MissingChecksum(asset_name.to_owned()))?;
    let actual = sha256_hex(archive_bytes);
    if &actual != expected {
        return Err(UpdateHoldError::ChecksumMismatch(
            asset_name.to_owned(),
            expected.clone(),
            actual,
        ));
    }
    Ok(actual)
}

pub fn platform_asset_name(version: &str, os: &str, arch: &str) -> Result<String, UpdateHoldError> {
    let tag = if version.starts_with('v') {
        version.to_owned()
    } else {
        format!("v{version}")
    };
    let (triple, ext) = match (os, arch) {
        ("linux", "x86_64") => ("x86_64-unknown-linux-gnu", "tar.gz"),
        ("linux", "aarch64") => ("aarch64-unknown-linux-gnu", "tar.gz"),
        ("macos", "x86_64") => ("x86_64-apple-darwin", "tar.gz"),
        ("macos", "aarch64") => ("aarch64-apple-darwin", "tar.gz"),
        ("windows", "x86_64") => ("x86_64-pc-windows-msvc", "zip"),
        ("windows", "aarch64") => ("aarch64-pc-windows-msvc", "zip"),
        _ => {
            return Err(UpdateHoldError::UnsupportedPlatform(
                os.to_owned(),
                arch.to_owned(),
            ));
        }
    };
    Ok(format!("cccc-{tag}-{triple}.{ext}"))
}

pub fn extract_binary_from_archive(
    asset_name: &str,
    archive_bytes: &[u8],
) -> Result<Vec<u8>, UpdateHoldError> {
    if asset_name.ends_with(".tar.gz") || asset_name.ends_with(".tgz") {
        let decoder = GzDecoder::new(Cursor::new(archive_bytes));
        let mut archive = Archive::new(decoder);
        for entry in archive.entries()? {
            let mut entry = entry?;
            if !entry.header().entry_type().is_file() {
                continue;
            }
            let path = entry.path()?;
            if path.file_name().and_then(|n| n.to_str()) == Some("cccc") {
                let mut out = Vec::new();
                entry.read_to_end(&mut out)?;
                return Ok(out);
            }
        }
        return Err(UpdateHoldError::Archive(
            asset_name.to_owned(),
            "cccc binary not found".into(),
        ));
    }
    if asset_name.ends_with(".zip") {
        let mut zip = zip::ZipArchive::new(Cursor::new(archive_bytes))
            .map_err(|e| UpdateHoldError::Archive(asset_name.into(), e.to_string()))?;
        for i in 0..zip.len() {
            let mut file = zip
                .by_index(i)
                .map_err(|err| UpdateHoldError::Archive(asset_name.to_owned(), err.to_string()))?;
            if file.is_dir() {
                continue;
            }
            let name = Path::new(file.name())
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("");
            if name == "cccc.exe" || name == "cccc" {
                let mut out = Vec::new();
                file.read_to_end(&mut out)?;
                return Ok(out);
            }
        }
        return Err(UpdateHoldError::Archive(
            asset_name.to_owned(),
            "cccc binary not found".into(),
        ));
    }
    Err(UpdateHoldError::Archive(
        asset_name.to_owned(),
        "unsupported archive format".into(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::Compression;
    use flate2::write::GzEncoder;

    #[test]
    fn recovery_hold_round_trips_and_clears() {
        let dir = tempfile::tempdir().expect("tempdir");
        let home = HomeLayout::from_path(dir.path().join("home")).expect("home");
        assert!(read_recovery_hold(&home).expect("read empty").is_none());
        assert!(check_recovery_hold_message(&home).is_none());

        let hold = RecoveryHold {
            reason: "rollback restore failed".into(),
            created_at: "2026-12-21T00:00:00Z".into(),
            attempt_id: Some("attempt-1".into()),
            failed_version: Some("0.4.83".into()),
        };
        write_recovery_hold(&home, &hold).expect("write hold");
        assert_eq!(
            read_recovery_hold(&home).expect("read hold"),
            Some(hold.clone())
        );
        let msg = check_recovery_hold_message(&home).expect("hold message");
        assert!(msg.contains("rollback restore failed"));

        clear_recovery_hold(&home).expect("clear hold");
        assert!(read_recovery_hold(&home).expect("read cleared").is_none());
    }

    #[test]
    fn verifies_sha256sums_and_extracts_tar_gz_binary() {
        let payload = b"#!/bin/sh\necho cccc\n";
        let mut tar_buf = Vec::new();
        {
            let enc = GzEncoder::new(&mut tar_buf, Compression::default());
            let mut builder = tar::Builder::new(enc);
            let mut header = tar::Header::new_gnu();
            header.set_size(payload.len() as u64);
            header.set_mode(0o755);
            header.set_cksum();
            builder
                .append_data(&mut header, "bin/cccc", &payload[..])
                .expect("append");
            builder
                .into_inner()
                .expect("finish tar")
                .finish()
                .expect("gzip");
        }

        let asset = platform_asset_name("0.4.83", "linux", "x86_64").expect("asset");
        let digest = sha256_hex(&tar_buf);
        let sums = format!("{digest}  {asset}\n");
        let verified = verify_bytes_against_sha256sums(&asset, &tar_buf, &sums).expect("verify");
        assert_eq!(verified, digest);

        let extracted = extract_binary_from_archive(&asset, &tar_buf).expect("extract");
        assert_eq!(extracted, payload);

        let bad_sums = format!("{}  {asset}\n", "0".repeat(64));
        assert!(matches!(
            verify_bytes_against_sha256sums(&asset, &tar_buf, &bad_sums),
            Err(UpdateHoldError::ChecksumMismatch(..))
        ));
        assert!(matches!(
            verify_bytes_against_sha256sums(&asset, &tar_buf, ""),
            Err(UpdateHoldError::MissingChecksum(..))
        ));
    }
}
