use std::path::Path;

use anyhow::{Context, Result};
use sqlx::SqlitePool;

use crate::box_api::BoxClient;
use crate::util::hash;
use crate::util::path as sync_path;

use super::RootProbe;
use super::observed::{self, Seen};
use super::reconciler::LocalEntry;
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
/// Fails when a folder above the file is a symbolic link.
/// Fails when the local file is no longer the one that was `listed`, or was not
/// listed and is there now. The next full pass then sees both changes.
///
/// The DB entry holds the downloaded content: an edit that follows at once is a
/// change of it.
pub async fn download_and_record(
    client: &BoxClient,
    pool: &SqlitePool,
    box_id: &str,
    relative_path: &str,
    root_index: i64,
    probe: &RootProbe<'_>,
    listed: Option<&LocalEntry>,
) -> Result<()> {
    let dest = sync_path::local_path(probe.base_path, relative_path, probe.charset);

    // Checked here too, so that a file that cannot be written is not fetched.
    let folder = super::folder_of(relative_path);
    super::refuse_symlink(probe.base_path, folder, probe.charset).await?;

    let content = client
        .download_file(box_id)
        .await
        .with_context(|| format!("Failed to download {relative_path}"))?;

    // No Box call may come between this and the rename below.
    probe.check().await?;
    super::refuse_symlink(probe.base_path, folder, probe.charset).await?;

    // Ensure parent directory exists
    if let Some(parent) = dest.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("Failed to create parent dir: {}", parent.display()))?;
    }

    let local_sha1 = hash::sha1_of(&content);
    let known_at = observed::known_since(chrono::Utc::now());
    let tmp_path = dest.with_extension("boxyncd.tmp");
    tokio::fs::write(&tmp_path, content)
        .await
        .with_context(|| format!("Failed to write temp file: {}", tmp_path.display()))?;
    let tmp_meta = tokio::fs::metadata(&tmp_path).await?;
    let at_dest = tokio::fs::symlink_metadata(&dest).await;
    let is_dir = at_dest.as_ref().is_ok_and(|m| m.is_dir());
    let changed = match (listed, at_dest) {
        _ if is_dir => Ok(true),
        (Some(listed), _) => observed::changed_since(&dest, listed).await,
        (None, Ok(meta)) => Ok(meta.is_file()),
        (None, Err(e)) if sync_path::means_absent(&e) => Ok(false),
        (None, Err(e)) => Err(e).with_context(|| format!("Cannot stat {}", dest.display())),
    };
    if !matches!(changed, Ok(false)) {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        changed?;
        anyhow::ensure!(
            !is_dir,
            "{relative_path} is a folder locally, not overwritten"
        );
        anyhow::bail!("{relative_path} changed locally during the download, not overwritten");
    }
    tokio::fs::rename(&tmp_path, &dest)
        .await
        .with_context(|| format!("Failed to rename temp file to {}", dest.display()))?;
    // The rename may change the ctime. An edit before this look shows in the
    // size or the modification time.
    let dest_ctime = tokio::fs::metadata(&dest)
        .await
        .ok()
        .map(|m| observed::ctime(&m));
    probe.written().await;

    // Get the remote file metadata for DB recording
    let remote_file = client
        .get_file(box_id)
        .await
        .with_context(|| format!("Failed to get metadata for {box_id}"))?;

    let written = LocalEntry {
        relative_path: relative_path.to_string(),
        is_dir: false,
        sha1: Some(local_sha1.clone()),
        size: tmp_meta.len(),
        modified_at: observed::mtime(&tmp_meta).to_rfc3339(),
        seen: dest_ctime.map(|ctime| Seen {
            ctime,
            known_at,
            read: false,
        }),
    };
    // Set local mtime to match Box's content_modified_at
    let set = match &remote_file.content_modified_at {
        Some(time) => observed::set_time_if_unchanged(&dest, &written, time).await?,
        None => None,
    };
    let (local_mtime, known_at) =
        set.unwrap_or_else(|| (written.modified_at.clone(), known_at.to_rfc3339()));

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
        local_size: Some(written.size as i64),
        sync_status: "synced".into(),
        last_sync_at: Some(known_at),
        last_error: None,
        retry_count: 0,
        trashed_at: None,
        trash_path: None,
    };

    state::upsert(pool, &entry).await?;
    tracing::info!(path = relative_path, "downloaded");
    Ok(())
}
