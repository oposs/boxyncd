use std::path::Path;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use sqlx::SqlitePool;

use crate::box_api::BoxClient;
use crate::box_api::types::BoxFile;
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

/// A file from Box that was just written.
pub(super) struct Downloaded {
    /// The Box file. Its checksum is the one of the content that was written,
    /// or missing when Box gave none.
    pub remote: BoxFile,
    /// The local file as it was written.
    pub written: LocalEntry,
    /// Since when the content of the local file is known.
    known_at: DateTime<Utc>,
}

/// Download a file from Box and record the synced state in the DB.
pub async fn download_and_record(
    client: &BoxClient,
    pool: &SqlitePool,
    box_id: &str,
    relative_path: &str,
    root_index: i64,
    probe: &RootProbe<'_>,
    listed: Option<&LocalEntry>,
) -> Result<()> {
    let file = download(client, box_id, relative_path, probe, listed).await?;
    record(pool, relative_path, root_index, probe, file).await
}

/// Record a downloaded file as synced and give it its time from Box.
///
/// The DB entry holds the downloaded content: an edit that follows at once is a
/// change of it.
pub(super) async fn record(
    pool: &SqlitePool,
    relative_path: &str,
    root_index: i64,
    probe: &RootProbe<'_>,
    file: Downloaded,
) -> Result<()> {
    let (local_mtime, known_at) = set_box_time(&file, relative_path, probe)
        .await?
        .unwrap_or_else(|| (file.written.modified_at.clone(), file.known_at.to_rfc3339()));
    let Downloaded {
        remote, written, ..
    } = file;

    let entry = SyncEntry {
        id: 0, // ignored by upsert
        sync_root_index: root_index,
        box_id: Some(remote.id),
        box_parent_id: remote.parent.as_ref().map(|p| p.id.clone()),
        entry_type: "file".into(),
        relative_path: relative_path.to_string(),
        local_sha1: written.sha1,
        remote_sha1: remote.sha1,
        remote_etag: remote.etag,
        remote_version_id: remote.file_version.as_ref().map(|v| v.id.clone()),
        remote_modified_at: remote.content_modified_at.or(remote.modified_at),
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
    Ok(())
}

/// Give a downloaded file the modification time it has on Box. Returns what
/// [`observed::set_time_if_unchanged`] does, and `None` without a time.
pub(super) async fn set_box_time(
    file: &Downloaded,
    relative_path: &str,
    probe: &RootProbe<'_>,
) -> Result<Option<(String, String)>> {
    let Some(time) = &file.remote.content_modified_at else {
        return Ok(None);
    };
    let dest = sync_path::local_path(probe.base_path, relative_path, probe.charset);
    observed::set_time_if_unchanged(&dest, &file.written, time).await
}

/// Fetch the content of a Box file with the metadata of that version.
///
/// Box can get a new version between the two calls. The metadata comes first,
/// so a version that arrives during the download is not in it, and the next
/// look at Box finds that version as a change. When the content is newer than
/// the metadata, Box is asked once more. It fails when Box gives the same
/// checksum again: the content is damaged. When yet another version is there,
/// the older metadata is returned with the checksum of the content: its etag
/// then does not match, so Box refuses a delete of a version that never was
/// here.
async fn fetch(
    client: &BoxClient,
    box_id: &str,
    relative_path: &str,
) -> Result<(BoxFile, Vec<u8>)> {
    let mut remote = client
        .get_file(box_id)
        .await
        .with_context(|| format!("Failed to get metadata for {box_id}"))?;
    let content = client
        .download_file(box_id)
        .await
        .with_context(|| format!("Failed to download {relative_path}"))?;

    let sha1 = Some(hash::sha1_of(&content));
    if remote.sha1.is_some() && remote.sha1 != sha1 {
        match client.get_file(box_id).await {
            Ok(newer) if newer.sha1 == sha1 => remote = newer,
            // No new version arrived. Recorded with the checksum of the
            // content, the file would look changed on Box in each pass, and a
            // conflict would write one more copy each time.
            Ok(same) if same.sha1 == remote.sha1 => anyhow::bail!(
                "the content of {relative_path} does not have the checksum that Box \
                 gives for it, nothing written"
            ),
            _ => remote.sha1 = sha1,
        }
    }
    Ok((remote, content))
}

/// Download a file from Box without recording it.
///
/// Fetches the whole content first, as that can take long, and only then asks
/// `probe` and writes: to a `.boxyncd.tmp` file, then a rename for atomicity.
/// Fails when a folder above the file is a symbolic link.
/// Fails when the local file is no longer the one that was `listed`, or was not
/// listed and is there now. The next full pass then sees both changes.
pub(super) async fn download(
    client: &BoxClient,
    box_id: &str,
    relative_path: &str,
    probe: &RootProbe<'_>,
    listed: Option<&LocalEntry>,
) -> Result<Downloaded> {
    let dest = sync_path::local_path(probe.base_path, relative_path, probe.charset);

    // Checked here too, so that a file that cannot be written is not fetched.
    let folder = super::folder_of(relative_path);
    super::refuse_symlink(probe.base_path, folder, probe.charset).await?;

    let (remote, content) = fetch(client, box_id, relative_path).await?;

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
    let known_at = observed::known_since(Utc::now());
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

    let written = LocalEntry {
        relative_path: relative_path.to_string(),
        is_dir: false,
        sha1: Some(local_sha1),
        size: tmp_meta.len(),
        modified_at: observed::mtime(&tmp_meta).to_rfc3339(),
        seen: dest_ctime.map(|ctime| Seen {
            ctime,
            known_at,
            read: false,
        }),
    };
    tracing::info!(path = relative_path, "downloaded");
    Ok(Downloaded {
        remote,
        written,
        known_at,
    })
}
