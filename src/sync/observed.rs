//! What is known about the content of a local file, and since when.
//!
//! `last_sync_at` of a file row says up to which change time (ctime) the row
//! holds the content of the file. User space cannot set the ctime, so a later
//! one means that the file may have changed. The value must therefore never lie
//! after a moment at which the content was not looked at: it is taken before
//! the file is read, not when the row is written.

use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::time::UNIX_EPOCH;

use anyhow::{Context, Result};
use chrono::{DateTime, TimeDelta, Utc};

use super::downloader::set_file_mtime;
use super::reconciler::LocalEntry;
use super::state::SyncEntry;
use crate::util::hash;
use crate::util::path::means_absent;

/// The coarsest time stamps of a file system in use (FAT: 2 seconds). A change
/// can get a ctime that is older than the change by up to this time.
const COARSEST_STAMP: TimeDelta = TimeDelta::seconds(2);

/// The value for `last_sync_at` of a row that does not hold the content of the
/// file: every file changed since then, so it is read and compared.
pub(super) const NEVER_SEEN: &str = "1970-01-01T00:00:00+00:00";

/// How a file looked when its content was read.
#[derive(Debug, Clone)]
pub struct Seen {
    pub ctime: DateTime<Utc>,
    /// The value for `last_sync_at` of a row with this content.
    pub known_at: DateTime<Utc>,
    /// Whether the content was read now, not taken from the row.
    pub read: bool,
}

pub(super) fn ctime(meta: &std::fs::Metadata) -> DateTime<Utc> {
    DateTime::from_timestamp(meta.ctime(), meta.ctime_nsec() as u32).unwrap_or_default()
}

/// The modification time; one before 1970 counts as 1970.
pub(super) fn mtime(meta: &std::fs::Metadata) -> DateTime<Utc> {
    let since_epoch = meta
        .modified()
        .unwrap_or(UNIX_EPOCH)
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    DateTime::from_timestamp(since_epoch.as_secs() as i64, since_epoch.subsec_nanos())
        .unwrap_or_default()
}

/// The value for `last_sync_at` when reading the content starts at `start`:
/// every change after that gets a later ctime.
pub(super) fn known_since(start: DateTime<Utc>) -> DateTime<Utc> {
    start - COARSEST_STAMP
}

/// Whether a file still has the content that its row holds. The modification
/// time tells more than the ctime for a time that boxyncd set itself
/// ([`set_time_if_unchanged`]).
pub(crate) fn unchanged_since_sync(meta: &std::fs::Metadata, entry: &SyncEntry) -> bool {
    let parse = |time: &Option<String>| {
        let time = DateTime::parse_from_rfc3339(time.as_deref()?).ok()?;
        Some(time.to_utc())
    };
    // Rows of uploads hold whole seconds. Folder rows hold no time.
    parse(&entry.last_sync_at).is_some_and(|known_at| ctime(meta) <= known_at)
        && parse(&entry.local_modified_at)
            .is_none_or(|recorded| recorded.timestamp() == mtime(meta).timestamp())
}

/// Whether the regular file `local` no longer has the content it was listed
/// with. A missing file is not a changed one. Fails when the path cannot be
/// read.
pub(super) async fn changed_since(path: &Path, local: &LocalEntry) -> Result<bool> {
    let meta = match tokio::fs::symlink_metadata(path).await {
        Ok(meta) => meta,
        Err(e) if means_absent(&e) => return Ok(false),
        Err(e) => return Err(e).with_context(|| format!("Cannot stat {}", path.display())),
    };
    if !meta.is_file() {
        return Ok(true);
    }
    if local.seen.as_ref().is_some_and(|s| s.ctime == ctime(&meta))
        && local.size == meta.len()
        && local.modified_at == mtime(&meta).to_rfc3339()
    {
        return Ok(false);
    }
    let sha1 = hash::compute_sha1(path).await?;
    Ok(local.sha1.as_deref() != Some(sha1.as_str()))
}

/// Give the file `local` the modification time `rfc3339`, unless its content
/// changed since it was listed. Returns the values for `local_modified_at` and
/// `last_sync_at` of its row, or `None` for a changed file: a row with its
/// former content and `known_at` then lets the next look find the change.
pub(super) async fn set_time_if_unchanged(
    path: &Path,
    local: &LocalEntry,
    rfc3339: &str,
) -> Result<Option<(String, String)>> {
    if changed_since(path, local).await? {
        return Ok(None);
    }
    set_file_mtime(path, rfc3339)?;
    let start = Utc::now();
    let meta = tokio::fs::metadata(path).await?;
    // An edit may have come between the look at the file and the new time.
    let sha1 = hash::compute_sha1(path).await?;
    if local.sha1.as_deref() != Some(sha1.as_str()) {
        return Ok(None);
    }
    let (ctime, mtime) = (ctime(&meta), mtime(&meta));
    // The ctime is of now, so a change that follows at once can get the same
    // one. It also gets a modification time of now, which differs from the time
    // set here if that is old enough.
    let known_at = if mtime < known_since(ctime) {
        ctime
    } else {
        known_since(start)
    };
    Ok(Some((mtime.to_rfc3339(), known_at.to_rfc3339())))
}
