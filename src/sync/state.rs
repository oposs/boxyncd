use anyhow::{Context, Result};
use sqlx::{Row, SqlitePool};

/// A row from the sync_entries table — the baseline for three-way comparison.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct SyncEntry {
    pub id: i64,
    pub sync_root_index: i64,
    pub box_id: Option<String>,
    pub box_parent_id: Option<String>,
    pub entry_type: String,
    pub relative_path: String,
    pub local_sha1: Option<String>,
    pub remote_sha1: Option<String>,
    pub remote_etag: Option<String>,
    pub remote_version_id: Option<String>,
    pub remote_modified_at: Option<String>,
    pub local_modified_at: Option<String>,
    pub local_size: Option<i64>,
    pub sync_status: String,
    pub last_sync_at: Option<String>,
    pub last_error: Option<String>,
    pub retry_count: i64,
    pub trashed_at: Option<String>,
    pub trash_path: Option<String>,
}

impl SyncEntry {
    fn from_row(row: &sqlx::sqlite::SqliteRow) -> Self {
        Self {
            id: row.get("id"),
            sync_root_index: row.get("sync_root_index"),
            box_id: row.get("box_id"),
            box_parent_id: row.get("box_parent_id"),
            entry_type: row.get("entry_type"),
            relative_path: row.get("relative_path"),
            local_sha1: row.get("local_sha1"),
            remote_sha1: row.get("remote_sha1"),
            remote_etag: row.get("remote_etag"),
            remote_version_id: row.get("remote_version_id"),
            remote_modified_at: row.get("remote_modified_at"),
            local_modified_at: row.get("local_modified_at"),
            local_size: row.get("local_size"),
            sync_status: row.get("sync_status"),
            last_sync_at: row.get("last_sync_at"),
            last_error: row.get("last_error"),
            retry_count: row.get("retry_count"),
            trashed_at: row.get("trashed_at"),
            trash_path: row.get("trash_path"),
        }
    }
}

/// Get all sync entries for a given sync root.
pub async fn get_all_for_root(pool: &SqlitePool, root_index: i64) -> Result<Vec<SyncEntry>> {
    let rows =
        sqlx::query("SELECT * FROM sync_entries WHERE sync_root_index = ? AND trashed_at IS NULL")
            .bind(root_index)
            .fetch_all(pool)
            .await
            .context("Failed to fetch sync entries")?;

    Ok(rows.iter().map(SyncEntry::from_row).collect())
}

/// The sync entries strictly below folder `relative_path`. A range on the
/// path ('/' + 1 is '0') uses the (root, path) index and matches neither the
/// folder itself nor siblings such as `x-other` or `xy`.
pub async fn get_below(
    pool: &SqlitePool,
    root_index: i64,
    relative_path: &str,
) -> Result<Vec<SyncEntry>> {
    let rows = sqlx::query(
        "SELECT * FROM sync_entries WHERE sync_root_index = ? AND trashed_at IS NULL
         AND relative_path >= ? AND relative_path < ?",
    )
    .bind(root_index)
    .bind(format!("{relative_path}/"))
    .bind(format!("{relative_path}0"))
    .fetch_all(pool)
    .await
    .context("Failed to fetch sync entries below a folder")?;

    Ok(rows.iter().map(SyncEntry::from_row).collect())
}

/// The migration that drops or resets the rows that older versions wrote for a
/// conflict.
pub(crate) const CONFLICT_COPIES_MIGRATION: i64 = 20261224000000;

const CONFLICT_COPIES_SQL: &str =
    include_str!("../../migrations/20261224000000_forget_conflict_copies.sql");

/// Like [`get_all_for_root`], as [`CONFLICT_COPIES_MIGRATION`] leaves the rows,
/// for a database that is opened read-only and may not be migrated yet. The
/// migration then runs on a copy in memory, whose rows have IDs of their own.
pub async fn get_all_migrated(pool: &SqlitePool, root_index: i64) -> Result<Vec<SyncEntry>> {
    let entries = get_all_for_root(pool, root_index).await?;
    let migrated: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM _sqlx_migrations WHERE version = ?)")
            .bind(CONFLICT_COPIES_MIGRATION)
            .fetch_one(pool)
            .await
            .context("Failed to look for the migration of older conflicts")?;
    if migrated {
        return Ok(entries);
    }
    let copy = crate::db::memory_db().await?;
    for entry in &entries {
        upsert(&copy, entry).await?;
    }
    sqlx::raw_sql(CONFLICT_COPIES_SQL)
        .execute(&copy)
        .await
        .context("Failed to migrate a copy of the sync entries")?;
    get_all_for_root(&copy, root_index).await
}

/// How many sync entries a root has (what `get_all_for_root` would return).
pub async fn count_for_root(pool: &SqlitePool, root_index: i64) -> Result<u64> {
    let n: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sync_entries WHERE sync_root_index = ? AND trashed_at IS NULL",
    )
    .bind(root_index)
    .fetch_one(pool)
    .await
    .context("Failed to count sync entries")?;
    Ok(n as u64)
}

/// Whether a root has any row, also of an item in the local trash.
pub async fn has_rows(pool: &SqlitePool, root_index: i64) -> Result<bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM sync_entries WHERE sync_root_index = ?)")
        .bind(root_index)
        .fetch_one(pool)
        .await
        .context("Failed to look for sync entries")
}

/// Look up a sync entry by (root_index, relative_path).
///
/// Like every lookup here but `has_rows` and `get_expired_trash`, it leaves
/// out the rows of files in the local trash. Such a row only times the cleanup
/// of the copy there: it says nothing about its path or its Box item, which
/// may both be in use again. `upsert` takes it over for a new item at the path.
pub async fn get_by_path(
    pool: &SqlitePool,
    root_index: i64,
    relative_path: &str,
) -> Result<Option<SyncEntry>> {
    let row = sqlx::query(
        "SELECT * FROM sync_entries \
             WHERE sync_root_index = ? AND relative_path = ? AND trashed_at IS NULL",
    )
    .bind(root_index)
    .bind(relative_path)
    .fetch_optional(pool)
    .await
    .context("Failed to fetch sync entry by path")?;

    Ok(row.as_ref().map(SyncEntry::from_row))
}

/// Insert or update a sync entry (upsert on sync_root_index + relative_path).
///
/// `last_sync_at` is now if the entry has none. For a file whose content was
/// read before, the entry must say when: see the module `observed`.
pub async fn upsert(pool: &SqlitePool, e: &SyncEntry) -> Result<i64> {
    let now = || chrono::Utc::now().to_rfc3339();

    let result = sqlx::query(
        r#"INSERT INTO sync_entries (
            sync_root_index, box_id, box_parent_id, entry_type, relative_path,
            local_sha1, remote_sha1, remote_etag, remote_version_id,
            remote_modified_at, local_modified_at, local_size,
            sync_status, last_sync_at, last_error, retry_count,
            trashed_at, trash_path
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL)
        ON CONFLICT(sync_root_index, relative_path) DO UPDATE SET
            box_id = excluded.box_id,
            box_parent_id = excluded.box_parent_id,
            entry_type = excluded.entry_type,
            local_sha1 = excluded.local_sha1,
            remote_sha1 = excluded.remote_sha1,
            remote_etag = excluded.remote_etag,
            remote_version_id = excluded.remote_version_id,
            remote_modified_at = excluded.remote_modified_at,
            local_modified_at = excluded.local_modified_at,
            local_size = excluded.local_size,
            sync_status = excluded.sync_status,
            last_sync_at = excluded.last_sync_at,
            last_error = excluded.last_error,
            retry_count = excluded.retry_count,
            trashed_at = NULL,
            trash_path = NULL"#,
    )
    .bind(e.sync_root_index)
    .bind(&e.box_id)
    .bind(&e.box_parent_id)
    .bind(&e.entry_type)
    .bind(&e.relative_path)
    .bind(&e.local_sha1)
    .bind(&e.remote_sha1)
    .bind(&e.remote_etag)
    .bind(&e.remote_version_id)
    .bind(&e.remote_modified_at)
    .bind(&e.local_modified_at)
    .bind(e.local_size)
    .bind(&e.sync_status)
    .bind(e.last_sync_at.clone().unwrap_or_else(now))
    .bind(&e.last_error)
    .bind(e.retry_count)
    .execute(pool)
    .await
    .context("Failed to upsert sync entry")?;

    Ok(result.last_insert_rowid())
}

/// A look at a local file that still has the content of its row.
pub struct LocalLook<'a> {
    pub row: &'a SyncEntry,
    pub modified_at: &'a str,
    pub known_at: String,
}

/// Record `looks` in the rows that nobody wrote since they were read.
pub async fn record_local_looks(pool: &SqlitePool, looks: &[LocalLook<'_>]) -> Result<()> {
    let mut tx = pool.begin().await.context("Failed to begin transaction")?;
    for look in looks {
        sqlx::query(
            "UPDATE sync_entries SET last_sync_at = ?, local_modified_at = ?
             WHERE id = ? AND last_sync_at IS ?",
        )
        .bind(&look.known_at)
        .bind(look.modified_at)
        .bind(look.row.id)
        .bind(&look.row.last_sync_at)
        .execute(&mut *tx)
        .await
        .context("Failed to record a look at a local file")?;
    }
    tx.commit().await.context("Failed to commit looks at files")
}

/// Delete a sync entry by ID.
pub async fn delete_entry(pool: &SqlitePool, entry_id: i64) -> Result<()> {
    sqlx::query("DELETE FROM sync_entries WHERE id = ?")
        .bind(entry_id)
        .execute(pool)
        .await
        .context("Failed to delete sync entry")?;
    Ok(())
}

/// Mark an entry as errored with a message.
pub async fn set_error(pool: &SqlitePool, entry_id: i64, error: &str) -> Result<()> {
    sqlx::query(
        "UPDATE sync_entries SET sync_status = 'error', last_error = ?, retry_count = retry_count + 1 WHERE id = ?",
    )
    .bind(error)
    .bind(entry_id)
    .execute(pool)
    .await
    .context("Failed to update error status")?;
    Ok(())
}

/// Look up a sync entry by its Box ID (any root).
pub async fn get_by_box_id_any_root(pool: &SqlitePool, box_id: &str) -> Result<Option<SyncEntry>> {
    let row =
        sqlx::query("SELECT * FROM sync_entries WHERE box_id = ? AND trashed_at IS NULL LIMIT 1")
            .bind(box_id)
            .fetch_optional(pool)
            .await
            .context("Failed to fetch sync entry by box_id")?;

    Ok(row.as_ref().map(SyncEntry::from_row))
}

/// Get stream position for a sync root.
pub async fn get_stream_position(pool: &SqlitePool, root_index: i64) -> Result<Option<String>> {
    let row: Option<(String,)> =
        sqlx::query_as("SELECT stream_position FROM stream_positions WHERE sync_root_index = ?")
            .bind(root_index)
            .fetch_optional(pool)
            .await?;
    Ok(row.map(|r| r.0))
}

/// Look up a sync entry by its Box ID and root index.
pub async fn get_by_box_id(
    pool: &SqlitePool,
    root_index: i64,
    box_id: &str,
) -> Result<Option<SyncEntry>> {
    let row = sqlx::query(
        "SELECT * FROM sync_entries \
         WHERE sync_root_index = ? AND box_id = ? AND trashed_at IS NULL",
    )
    .bind(root_index)
    .bind(box_id)
    .fetch_optional(pool)
    .await
    .context("Failed to fetch sync entry by box_id")?;

    Ok(row.as_ref().map(SyncEntry::from_row))
}

/// Find which sync root owns an item by its Box ID.
pub async fn find_root_by_box_id(pool: &SqlitePool, box_id: &str) -> Result<Option<i64>> {
    let row: Option<(i64,)> = sqlx::query_as(
        "SELECT sync_root_index FROM sync_entries WHERE box_id = ? AND trashed_at IS NULL LIMIT 1",
    )
    .bind(box_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| r.0))
}

/// Mark an entry as trashed (moved to local trash bin).
pub async fn mark_trashed(pool: &SqlitePool, entry_id: i64, trash_path_str: &str) -> Result<()> {
    let now = chrono::Utc::now().to_rfc3339();
    sqlx::query("UPDATE sync_entries SET trashed_at = ?, trash_path = ? WHERE id = ?")
        .bind(&now)
        .bind(trash_path_str)
        .bind(entry_id)
        .execute(pool)
        .await
        .context("Failed to mark entry as trashed")?;
    Ok(())
}

/// Get trash entries whose retention period has expired.
pub async fn get_expired_trash(
    pool: &SqlitePool,
    root_index: i64,
    cutoff_rfc3339: &str,
) -> Result<Vec<SyncEntry>> {
    let rows = sqlx::query(
        "SELECT * FROM sync_entries \
         WHERE sync_root_index = ? AND trashed_at IS NOT NULL AND trashed_at < ?",
    )
    .bind(root_index)
    .bind(cutoff_rfc3339)
    .fetch_all(pool)
    .await
    .context("Failed to fetch expired trash entries")?;

    Ok(rows.iter().map(SyncEntry::from_row).collect())
}

/// Set stream position for a sync root.
pub async fn set_stream_position(pool: &SqlitePool, root_index: i64, position: &str) -> Result<()> {
    let now = chrono::Utc::now().to_rfc3339();
    sqlx::query(
        r#"INSERT INTO stream_positions (sync_root_index, stream_position, updated_at)
        VALUES (?, ?, ?)
        ON CONFLICT(sync_root_index) DO UPDATE SET
            stream_position = excluded.stream_position,
            updated_at = excluded.updated_at"#,
    )
    .bind(root_index)
    .bind(position)
    .bind(&now)
    .execute(pool)
    .await
    .context("Failed to update stream position")?;
    Ok(())
}

/// A suspended sync root (its local folder vanished).
#[derive(Debug, Clone)]
pub struct SuspendedRoot {
    pub sync_root_index: i64,
    pub reason: Option<String>,
    pub suspended_at: Option<String>,
}

/// Whether a root is currently suspended.
pub async fn is_suspended(pool: &SqlitePool, root_index: i64) -> Result<bool> {
    let row: Option<(i64,)> =
        sqlx::query_as("SELECT suspended FROM sync_root_state WHERE sync_root_index = ?")
            .bind(root_index)
            .fetch_optional(pool)
            .await
            .context("Failed to query suspension state")?;
    Ok(matches!(row, Some((1,))))
}

/// Mark a root suspended with a human-readable reason.
pub async fn suspend(pool: &SqlitePool, root_index: i64, reason: &str) -> Result<()> {
    let now = chrono::Utc::now().to_rfc3339();
    sqlx::query(
        r#"INSERT INTO sync_root_state (sync_root_index, suspended, reason, suspended_at, alert_written)
           VALUES (?, 1, ?, ?, 0)
           ON CONFLICT(sync_root_index) DO UPDATE SET
               suspended = 1,
               reason = excluded.reason,
               suspended_at = excluded.suspended_at"#,
    )
    .bind(root_index)
    .bind(reason)
    .bind(&now)
    .execute(pool)
    .await
    .context("Failed to suspend root")?;
    Ok(())
}

/// Record that the alert breadcrumb files have been written for a root.
pub async fn mark_alert_written(pool: &SqlitePool, root_index: i64) -> Result<()> {
    sqlx::query("UPDATE sync_root_state SET alert_written = 1 WHERE sync_root_index = ?")
        .bind(root_index)
        .execute(pool)
        .await
        .context("Failed to set alert_written")?;
    Ok(())
}

/// Whether the alert breadcrumb has already been written for a root.
pub async fn alert_written(pool: &SqlitePool, root_index: i64) -> Result<bool> {
    let row: Option<(i64,)> =
        sqlx::query_as("SELECT alert_written FROM sync_root_state WHERE sync_root_index = ?")
            .bind(root_index)
            .fetch_optional(pool)
            .await
            .context("Failed to query alert_written")?;
    Ok(matches!(row, Some((1,))))
}

/// Clear a root's suspension state entirely.
pub async fn clear_suspension(pool: &SqlitePool, root_index: i64) -> Result<()> {
    sqlx::query("DELETE FROM sync_root_state WHERE sync_root_index = ?")
        .bind(root_index)
        .execute(pool)
        .await
        .context("Failed to clear suspension")?;
    Ok(())
}

/// List all currently-suspended roots.
pub async fn list_suspended(pool: &SqlitePool) -> Result<Vec<SuspendedRoot>> {
    let rows = sqlx::query(
        "SELECT sync_root_index, reason, suspended_at FROM sync_root_state WHERE suspended = 1",
    )
    .fetch_all(pool)
    .await
    .context("Failed to list suspended roots")?;
    Ok(rows
        .iter()
        .map(|r| SuspendedRoot {
            sync_root_index: r.get("sync_root_index"),
            reason: r.get("reason"),
            suspended_at: r.get("suspended_at"),
        })
        .collect())
}

/// Per-root state of the sync filter file (confirmed rules and last report).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilterState {
    pub sync_root_index: i64,
    pub local_path: String,
    pub filter_file: String,
    pub confirmed_rules: Option<String>,
    pub confirmed_key: Option<String>,
    pub confirmed_at: Option<String>,
    pub reported_key: Option<String>,
    pub reported_at: Option<String>,
    pub reported_source_cnf: Option<String>,
    pub source_sha256: Option<String>,
}

fn filter_state_from_row(r: &sqlx::sqlite::SqliteRow) -> FilterState {
    FilterState {
        sync_root_index: r.get("sync_root_index"),
        local_path: r.get("local_path"),
        filter_file: r.get("filter_file"),
        confirmed_rules: r.get("confirmed_rules"),
        confirmed_key: r.get("confirmed_key"),
        confirmed_at: r.get("confirmed_at"),
        reported_key: r.get("reported_key"),
        reported_at: r.get("reported_at"),
        reported_source_cnf: r.get("reported_source_cnf"),
        source_sha256: r.get("source_sha256"),
    }
}

/// Load the filter state of a root, if it has one.
pub async fn get_filter_state(pool: &SqlitePool, root_index: i64) -> Result<Option<FilterState>> {
    let row = sqlx::query("SELECT * FROM sync_filter_state WHERE sync_root_index = ?")
        .bind(root_index)
        .fetch_optional(pool)
        .await
        .context("Failed to query filter state")?;
    Ok(row.as_ref().map(filter_state_from_row))
}

/// Bind a root to a local path and filter file. Inserts a fresh (waiting) row;
/// if the stored paths differ, every other column is reset to NULL.
pub async fn bind_filter_state(
    pool: &SqlitePool,
    root_index: i64,
    local_path: &str,
    filter_file: &str,
) -> Result<FilterState> {
    sqlx::query(
        r#"INSERT INTO sync_filter_state (sync_root_index, local_path, filter_file)
           VALUES (?, ?, ?)
           ON CONFLICT(sync_root_index) DO UPDATE SET
               local_path = excluded.local_path,
               filter_file = excluded.filter_file,
               confirmed_rules = NULL,
               confirmed_key = NULL,
               confirmed_at = NULL,
               reported_key = NULL,
               reported_at = NULL,
               reported_source_cnf = NULL,
               source_sha256 = NULL
           WHERE local_path != excluded.local_path
              OR filter_file != excluded.filter_file"#,
    )
    .bind(root_index)
    .bind(local_path)
    .bind(filter_file)
    .execute(pool)
    .await
    .context("Failed to bind filter state")?;
    get_filter_state(pool, root_index)
        .await?
        .context("Filter state missing after bind")
}

/// Remove the filter state of a root.
pub async fn drop_filter_state(pool: &SqlitePool, root_index: i64) -> Result<()> {
    sqlx::query("DELETE FROM sync_filter_state WHERE sync_root_index = ?")
        .bind(root_index)
        .execute(pool)
        .await
        .context("Failed to drop filter state")?;
    Ok(())
}

/// Store the rules the user confirmed, with their key and confirmation time.
pub async fn confirm_filter(
    pool: &SqlitePool,
    root_index: i64,
    rules: &str,
    key: &str,
    at: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE sync_filter_state
         SET confirmed_rules = ?, confirmed_key = ?, confirmed_at = ?
         WHERE sync_root_index = ?",
    )
    .bind(rules)
    .bind(key)
    .bind(at)
    .bind(root_index)
    .execute(pool)
    .await
    .context("Failed to confirm filter")?;
    Ok(())
}

/// Record what was last reported to the user about the filter file. Without
/// `source_sha256` the report never counts as current and is built again.
pub async fn record_report(
    pool: &SqlitePool,
    root_index: i64,
    key: Option<&str>,
    source_cnf: Option<&str>,
    source_sha256: Option<&str>,
    at: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE sync_filter_state
         SET reported_key = ?, reported_source_cnf = ?, source_sha256 = ?, reported_at = ?
         WHERE sync_root_index = ?",
    )
    .bind(key)
    .bind(source_cnf)
    .bind(source_sha256)
    .bind(at)
    .bind(root_index)
    .execute(pool)
    .await
    .context("Failed to record filter report")?;
    Ok(())
}

/// Delete sync entries by id; returns the number of rows removed.
pub async fn delete_entries_by_id(pool: &SqlitePool, ids: &[i64]) -> Result<u64> {
    let mut tx = pool.begin().await.context("Failed to begin transaction")?;
    let mut deleted = 0;
    for id in ids {
        deleted += sqlx::query("DELETE FROM sync_entries WHERE id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .context("Failed to delete sync entry")?
            .rows_affected();
    }
    tx.commit().await.context("Failed to commit deletion")?;
    Ok(deleted)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn test_pool() -> SqlitePool {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./migrations").run(&pool).await.unwrap();
        pool
    }

    #[tokio::test]
    async fn suspend_and_query() {
        let pool = test_pool().await;
        assert!(!is_suspended(&pool, 0).await.unwrap());
        suspend(&pool, 0, "root vanished").await.unwrap();
        assert!(is_suspended(&pool, 0).await.unwrap());

        let list = list_suspended(&pool).await.unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].sync_root_index, 0);
        assert_eq!(list[0].reason.as_deref(), Some("root vanished"));
        assert!(list[0].suspended_at.is_some());
    }

    #[tokio::test]
    async fn alert_written_flag() {
        let pool = test_pool().await;
        suspend(&pool, 1, "x").await.unwrap();
        assert!(!alert_written(&pool, 1).await.unwrap());
        mark_alert_written(&pool, 1).await.unwrap();
        assert!(alert_written(&pool, 1).await.unwrap());
    }

    #[tokio::test]
    async fn clear_suspension_removes_state() {
        let pool = test_pool().await;
        suspend(&pool, 2, "x").await.unwrap();
        clear_suspension(&pool, 2).await.unwrap();
        assert!(!is_suspended(&pool, 2).await.unwrap());
        assert!(list_suspended(&pool).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn bind_creates_waiting_row() {
        let pool = test_pool().await;
        assert!(get_filter_state(&pool, 0).await.unwrap().is_none());
        let s = bind_filter_state(&pool, 0, "/data/box", "filter.txt")
            .await
            .unwrap();
        assert_eq!(s.sync_root_index, 0);
        assert_eq!(s.local_path, "/data/box");
        assert_eq!(s.filter_file, "filter.txt");
        assert!(s.confirmed_rules.is_none());
        assert!(s.confirmed_key.is_none());
        assert!(s.confirmed_at.is_none());
        assert!(s.reported_key.is_none());
        assert!(s.reported_at.is_none());
        assert!(s.reported_source_cnf.is_none());
        assert!(s.source_sha256.is_none());
        assert!(get_filter_state(&pool, 0).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn rebind_same_paths_keeps_confirmation() {
        let pool = test_pool().await;
        bind_filter_state(&pool, 0, "/data/box", "filter.txt")
            .await
            .unwrap();
        confirm_filter(&pool, 0, "rules", "key1", "2026-12-11T00:00:00Z")
            .await
            .unwrap();
        let s = bind_filter_state(&pool, 0, "/data/box", "filter.txt")
            .await
            .unwrap();
        assert_eq!(s.confirmed_rules.as_deref(), Some("rules"));
        assert_eq!(s.confirmed_key.as_deref(), Some("key1"));
        assert_eq!(s.confirmed_at.as_deref(), Some("2026-12-11T00:00:00Z"));
    }

    #[tokio::test]
    async fn rebind_other_filter_file_resets() {
        let pool = test_pool().await;
        bind_filter_state(&pool, 0, "/data/box", "filter.txt")
            .await
            .unwrap();
        confirm_filter(&pool, 0, "rules", "key1", "t")
            .await
            .unwrap();
        record_report(&pool, 0, Some("key1"), Some("cnf"), Some("sha"), "t")
            .await
            .unwrap();
        let s = bind_filter_state(&pool, 0, "/data/box", "other.txt")
            .await
            .unwrap();
        assert_eq!(s.filter_file, "other.txt");
        assert!(s.confirmed_rules.is_none());
        assert!(s.confirmed_key.is_none());
        assert!(s.reported_key.is_none());
        assert!(s.source_sha256.is_none());

        confirm_filter(&pool, 0, "rules", "key1", "t")
            .await
            .unwrap();
        let s = bind_filter_state(&pool, 0, "/elsewhere", "other.txt")
            .await
            .unwrap();
        assert_eq!(s.local_path, "/elsewhere");
        assert!(s.confirmed_rules.is_none());
    }

    #[tokio::test]
    async fn record_report_round_trip() {
        let pool = test_pool().await;
        bind_filter_state(&pool, 0, "/data/box", "filter.txt")
            .await
            .unwrap();
        record_report(&pool, 0, Some("k"), Some("cnf"), Some("sha"), "t1")
            .await
            .unwrap();
        let s = get_filter_state(&pool, 0).await.unwrap().unwrap();
        assert_eq!(s.reported_key.as_deref(), Some("k"));
        assert_eq!(s.reported_source_cnf.as_deref(), Some("cnf"));
        assert_eq!(s.source_sha256.as_deref(), Some("sha"));
        assert_eq!(s.reported_at.as_deref(), Some("t1"));

        record_report(&pool, 0, None, None, Some("sha2"), "t2")
            .await
            .unwrap();
        let s = get_filter_state(&pool, 0).await.unwrap().unwrap();
        assert!(s.reported_key.is_none());
        assert!(s.reported_source_cnf.is_none());
        assert_eq!(s.source_sha256.as_deref(), Some("sha2"));
    }

    #[tokio::test]
    async fn drop_removes_row() {
        let pool = test_pool().await;
        bind_filter_state(&pool, 0, "/data/box", "filter.txt")
            .await
            .unwrap();
        drop_filter_state(&pool, 0).await.unwrap();
        assert!(get_filter_state(&pool, 0).await.unwrap().is_none());
    }
}
