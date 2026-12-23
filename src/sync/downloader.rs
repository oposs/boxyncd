use std::path::Path;

use anyhow::{Context, Result};
use sqlx::SqlitePool;

use crate::box_api::BoxClient;
use crate::util::hash;
use crate::util::path as sync_path;

use super::RootProbe;
use super::state::{self, SyncEntry};

/// Set a local file's mtime to match an RFC 3339 timestamp (e.g. from Box's
/// `content_modified_at`).  Uses `File::set_times()` (stable since Rust 1.75).
pub(super) fn set_file_mtime(path: &Path, rfc3339: &str) -> Result<()> {
    let dt = chrono::DateTime::parse_from_rfc3339(rfc3339)
        .with_context(|| format!("Invalid RFC 3339 timestamp: {rfc3339}"))?;
    let system_time = std::time::UNIX_EPOCH
        + std::time::Duration::new(dt.timestamp() as u64, dt.timestamp_subsec_nanos());
    let times = std::fs::FileTimes::new().set_modified(system_time);
    let file = std::fs::File::options()
        .write(true)
        .open(path)
        .with_context(|| format!("Cannot open {} to set mtime", path.display()))?;
    file.set_times(times)
        .with_context(|| format!("Failed to set mtime on {}", path.display()))?;
    Ok(())
}

/// Download a file from Box and record the synced state in the DB.
///
/// Fetches the whole content first, as that can take long, and only then asks
/// `probe` and writes: to a `.boxyncd.tmp` file, then a rename for atomicity.
/// After writing, computes the local SHA-1 and upserts the DB entry.
pub async fn download_and_record(
    client: &BoxClient,
    pool: &SqlitePool,
    box_id: &str,
    relative_path: &str,
    root_index: i64,
    probe: &RootProbe<'_>,
) -> Result<()> {
    let dest = sync_path::local_path(probe.base_path, relative_path, probe.charset);

    let content = client
        .download_file(box_id)
        .await
        .with_context(|| format!("Failed to download {relative_path}"))?;

    // No Box call may come between this and the rename below.
    probe.check().await?;

    // Ensure parent directory exists
    if let Some(parent) = dest.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("Failed to create parent dir: {}", parent.display()))?;
    }

    let tmp_path = dest.with_extension("boxyncd.tmp");
    tokio::fs::write(&tmp_path, content)
        .await
        .with_context(|| format!("Failed to write temp file: {}", tmp_path.display()))?;
    tokio::fs::rename(&tmp_path, &dest)
        .await
        .with_context(|| format!("Failed to rename temp file to {}", dest.display()))?;
    probe.written().await;

    // Get the remote file metadata for DB recording
    let remote_file = client
        .get_file(box_id)
        .await
        .with_context(|| format!("Failed to get metadata for {box_id}"))?;

    // Set local mtime to match Box's content_modified_at
    if let Some(ref remote_mtime) = remote_file.content_modified_at {
        set_file_mtime(&dest, remote_mtime)?;
    }

    // Compute local SHA-1
    let local_sha1 = hash::compute_sha1(&dest).await?;

    // Get local file metadata for mtime/size
    let local_meta = tokio::fs::metadata(&dest).await?;
    let local_mtime = {
        use std::time::UNIX_EPOCH;
        let dur = local_meta
            .modified()?
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        chrono::DateTime::from_timestamp(dur.as_secs() as i64, dur.subsec_nanos())
            .unwrap_or_default()
            .to_rfc3339()
    };

    let entry = SyncEntry {
        id: 0, // ignored by upsert
        sync_root_index: root_index,
        box_id: Some(remote_file.id),
        box_parent_id: remote_file.parent.as_ref().map(|p| p.id.clone()),
        entry_type: "file".into(),
        relative_path: relative_path.to_string(),
        local_sha1: Some(local_sha1),
        remote_sha1: remote_file.sha1,
        remote_etag: remote_file.etag,
        remote_version_id: remote_file.file_version.as_ref().map(|v| v.id.clone()),
        remote_modified_at: remote_file.content_modified_at.or(remote_file.modified_at),
        local_modified_at: Some(local_mtime),
        local_size: Some(local_meta.len() as i64),
        sync_status: "synced".into(),
        last_sync_at: None, // set by upsert
        last_error: None,
        retry_count: 0,
        trashed_at: None,
        trash_path: None,
    };

    state::upsert(pool, &entry).await?;
    tracing::info!(path = relative_path, "downloaded");
    Ok(())
}
