pub mod conflict;
mod downloader;
pub mod filter;
mod filter_flow;
mod filter_report;
pub mod local_watcher;
mod observed;
pub mod reconciler;
pub mod remote_watcher;
pub mod state;
pub mod trash;
mod uploader;

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context, Result};
use sqlx::SqlitePool;
use tokio::sync::Semaphore;

use crate::box_api::BoxClient;
use crate::box_api::types::BoxItem;
use crate::config::{Config, SyncRoot};
use crate::util::hash;
use crate::util::path::{self as sync_path, means_absent};
use filter::{PathFilter, Side, Verdict};

pub use filter_flow::{FILTER_QUIET, FilterScheduler, confirmed_rules};
pub(crate) use observed::unchanged_since_sync;
use reconciler::{LocalEntry, RemoteEntry, RemoteKind, SkippedRemote, SyncAction};
pub use remote_watcher::RemoteEvent;
use state::SyncEntry;

/// The filter a root syncs with, or the reason it does not sync yet.
pub(crate) enum RootFilter {
    /// The root has a filter file whose rules are not confirmed yet.
    Waiting,
    Ready(PathFilter),
}

/// Result of a sync cycle — tells the event loop whether we changed anything
/// on Box so it can suppress the resulting remote watcher echo.
#[derive(Debug, Default)]
pub struct SyncOutcome {
    /// Whether we modified anything on Box (upload, delete, create folder).
    pub modified_remote: bool,
}

impl SyncOutcome {
    fn merge(&mut self, other: SyncOutcome) {
        self.modified_remote |= other.modified_remote;
    }
}

/// Result of resuming a suspended root.
#[derive(Debug)]
pub enum ResumeOutcome {
    /// Suspension cleared; normal sync may proceed.
    Resumed,
    /// Refused: these tracked paths are still missing locally.
    RefusedMissing(Vec<String>),
}

/// Unified CLI-facing resume result across Mode A and Mode B.
#[derive(Debug)]
pub enum ResumeReport {
    Resumed,
    /// Refused: these tracked paths are still missing locally.
    RefusedMissing(Vec<String>),
    /// Refused: these tracked files exist locally but differ from the last
    /// known baseline, so re-pulling from Box would silently overwrite them.
    RefusedModified(Vec<String>),
    /// Refused: Box is never the source of an upload-only root.
    RefusedUploadOnly,
}

/// What a dry-run found for one root.
#[derive(Debug)]
pub enum DryRunPlan {
    /// The filter file is not confirmed yet, so the root syncs nothing.
    WaitsForFilter,
    Actions {
        /// The actions a sync would take now.
        actions: Vec<SyncAction>,
        /// The symbolic links in the place of folders, for which the sync
        /// leaves out downloads.
        linked: Vec<String>,
        /// Tracked paths of a two-way root where a symbolic link or a special
        /// file is now. Nothing changes at and below them on either side.
        replaced: Vec<String>,
    },
}

/// Whether the missing paths of a suspended root can be accepted as deleted.
#[derive(Debug, PartialEq, Eq)]
pub enum MissingCheck {
    /// Yes: these tracked paths are missing locally.
    Acceptable(Vec<String>),
    /// No: Box may be the better copy of a root that syncs both ways.
    TwoWay,
    NotSuspended,
    /// No: which paths count is open until the filter file is confirmed.
    FilterWaiting,
    /// No: the local folder does not pass the vanished-root gate, for this
    /// reason. All its files would count as deleted.
    NoContent(String),
    /// No: whether this path exists cannot be told, because of this error.
    Unreadable(String, String),
}

impl From<ResumeOutcome> for ResumeReport {
    fn from(o: ResumeOutcome) -> Self {
        match o {
            ResumeOutcome::Resumed => ResumeReport::Resumed,
            ResumeOutcome::RefusedMissing(paths) => ResumeReport::RefusedMissing(paths),
        }
    }
}

/// The main sync engine that orchestrates full sync cycles.
pub struct SyncEngine {
    pool: SqlitePool,
    client: Arc<BoxClient>,
    config: Config,
    semaphore: Arc<Semaphore>,
    /// Roots whose missing filter file was not written because the folder
    /// looks unmounted; the reason is logged once per root.
    pub(crate) held_filter_files: std::sync::Mutex<std::collections::HashSet<i64>>,
    /// Per upload-only root the roots whose Box folder overlaps its own.
    /// Without an entry the check has not been made since the last full pass
    /// began.
    overlaps: std::sync::Mutex<std::collections::HashMap<i64, Vec<usize>>>,
}

impl SyncEngine {
    /// Charset for local file names that are not valid UTF-8.
    fn charset(&self) -> sync_path::LegacyCharset {
        self.config.general.legacy_filename_charset
    }

    pub fn new(pool: SqlitePool, client: Arc<BoxClient>, config: Config) -> Self {
        let max_concurrent = config.general.max_concurrent_transfers;
        Self {
            pool,
            client,
            config,
            semaphore: Arc::new(Semaphore::new(max_concurrent)),
            held_filter_files: std::sync::Mutex::new(std::collections::HashSet::new()),
            overlaps: std::sync::Mutex::new(std::collections::HashMap::new()),
        }
    }

    /// The filter of a root for one side. Without a filter file this is the
    /// configured include/exclude filter; with one it is only usable once
    /// confirmed rules are stored that still count, see `confirmed_rules`.
    /// Read-only, so it is safe on a read-only pool.
    pub(crate) async fn root_filter(&self, root_index: i64, side: Side) -> Result<RootFilter> {
        let root = &self.config.sync[root_index as usize];
        let filter = PathFilter::new(root, side);
        if root.filter_file.is_none() {
            return Ok(RootFilter::Ready(filter));
        }
        let confirmed = state::get_filter_state(&self.pool, root_index)
            .await?
            .and_then(|st| confirmed_rules(root, &st));
        Ok(match confirmed {
            Some(rules) => RootFilter::Ready(filter.with_rules(&rules)),
            None => RootFilter::Waiting,
        })
    }

    /// The roots whose Box folder is the same as, contains, or lies inside the
    /// Box folder of this upload-only root; none for a two-way root. To each
    /// of the two the files of the other look deleted locally, so the
    /// upload-only root would trash them.
    ///
    /// Box is asked once per full pass for the folders of all roots, see
    /// [`Self::forget_overlaps`]. An error means that the check could not be
    /// made; it is made again on the next call.
    async fn overlapping_roots(&self, root_index: i64) -> Result<Vec<usize>> {
        let roots = &self.config.sync;
        let index = root_index as usize;
        if !roots[index].is_upload_only() || roots.len() < 2 {
            return Ok(Vec::new());
        }
        if let Some(known) = self.overlaps.lock().unwrap().get(&root_index) {
            return Ok(known.clone());
        }

        // The config alone shows this one, so it needs no answer from Box.
        let same_folder: Vec<usize> = (0..roots.len())
            .filter(|&i| i != index && roots[i].box_folder_id == roots[index].box_folder_id)
            .collect();
        if !same_folder.is_empty() {
            return Ok(same_folder);
        }

        let mut paths = Vec::new();
        for (i, root) in roots.iter().enumerate() {
            let folder = self.client.get_folder_info(&root.box_folder_id).await?;
            let ids = folder.ancestor_ids();
            // "0" is the top folder of every Box account. A path that does
            // not start there may miss the folder of another root.
            anyhow::ensure!(
                folder.path_collection.is_some() && ids.first().is_some_and(|id| id == "0"),
                "Box did not tell where folder {} is",
                root.box_folder_id
            );
            paths.push((i, root.is_upload_only(), ids));
        }
        let conflicts = reconciler::overlap_conflicts(&paths);

        let mut overlaps = self.overlaps.lock().unwrap();
        for (i, _, _) in paths.iter().filter(|(_, upload_only, _)| *upload_only) {
            // Two upload-only roots come as one pair that counts for both.
            let others = conflicts
                .iter()
                .filter_map(|&(a, b)| match *i {
                    i if i == a => Some(b),
                    i if i == b => Some(a),
                    _ => None,
                })
                .collect();
            overlaps.insert(*i as i64, others);
        }
        Ok(overlaps.get(&root_index).cloned().unwrap_or_default())
    }

    /// Name this root and the `others` its Box folder overlaps with.
    fn describe_overlap(&self, root_index: i64, others: &[usize]) -> String {
        let name = |i: usize| {
            let root = &self.config.sync[i];
            format!(
                "{} (Box folder {})",
                root.local_path.display(),
                root.box_folder_id
            )
        };
        let others: Vec<String> = others.iter().map(|&i| name(i)).collect();
        format!(
            "upload-only root {} overlaps on Box with {}",
            name(root_index as usize),
            others.join(", ")
        )
    }

    /// Forget what is known about overlapping Box folders. Every full pass
    /// starts with this, because a folder can be moved on Box at any time;
    /// events between two passes use what the pass found.
    fn forget_overlaps(&self) {
        self.overlaps.lock().unwrap().clear();
    }

    /// Dry-run: walk trees, reconcile, and return actions per root without executing.
    pub async fn dry_run(&self) -> Vec<(usize, Result<DryRunPlan>)> {
        let mut results = Vec::new();
        for (index, root) in self.config.sync.iter().enumerate() {
            let root_index = index as i64;

            let result = async {
                let others = self
                    .overlapping_roots(root_index)
                    .await
                    .context("cannot check whether the Box folder overlaps another root's")?;
                anyhow::ensure!(
                    others.is_empty(),
                    "{}",
                    self.describe_overlap(root_index, &others)
                );

                let (RootFilter::Ready(local_filter), RootFilter::Ready(remote_filter)) = (
                    self.root_filter(root_index, Side::Local).await?,
                    self.root_filter(root_index, Side::Remote).await?,
                ) else {
                    return Ok(DryRunPlan::WaitsForFilter);
                };

                let (remote_tree, remote_unsynced, skipped) = self
                    .walk_remote_tree(
                        &root.box_folder_id,
                        "",
                        &remote_filter,
                        trashes_outside_rules(root),
                    )
                    .await?;
                let db_entries = state::get_all_migrated(&self.pool, root_index).await?;
                let plan = self
                    .plan_root(
                        root_index,
                        &local_filter,
                        &db_entries,
                        remote_tree,
                        &remote_unsynced,
                        &skipped,
                    )
                    .await?;
                Ok(DryRunPlan::Actions {
                    actions: plan.actions,
                    linked: plan.linked,
                    replaced: plan.replaced,
                })
            }
            .await;

            results.push((index, result));
        }
        results
    }

    /// Run a full sync cycle across all configured sync roots.
    pub async fn run_full_sync(&self) -> Result<SyncOutcome> {
        let all: Vec<usize> = (0..self.config.sync.len()).collect();
        self.run_full_sync_of(&all).await
    }

    /// Run a full sync cycle of the given sync roots.
    pub async fn run_full_sync_of(&self, roots: &[usize]) -> Result<SyncOutcome> {
        self.forget_overlaps();
        let mut outcome = SyncOutcome::default();
        for (index, root) in self.config.sync.iter().enumerate() {
            if !roots.contains(&index) {
                continue;
            }
            let root_index = index as i64;
            tracing::info!(
                root = %root.local_path.display(),
                box_folder = %root.box_folder_id,
                "syncing root {}/{}", index + 1, self.config.sync.len(),
            );

            match self.sync_root(root_index).await {
                Ok(root_outcome) => outcome.merge(root_outcome),
                Err(e) => {
                    tracing::error!(
                        root = %root.local_path.display(),
                        error = %e,
                        "sync root failed"
                    );
                }
            }
        }
        Ok(outcome)
    }

    /// Sync a single root: guard health, walk remote, walk local, reconcile, execute.
    async fn sync_root(&self, root_index: i64) -> Result<SyncOutcome> {
        let root = &self.config.sync[root_index as usize];
        let base_path = &root.local_path;

        // A root whose filter file is not confirmed yet syncs nothing; this
        // runs before the vanished-root gate so a waiting root is never suspended.
        let (RootFilter::Ready(local_filter), RootFilter::Ready(remote_filter)) = (
            self.root_filter(root_index, Side::Local).await?,
            self.root_filter(root_index, Side::Remote).await?,
        ) else {
            tracing::info!(
                root = %base_path.display(),
                filter_file = root.filter_rel().as_deref().unwrap_or(""),
                "waiting for the filter file to be confirmed, not syncing"
            );
            return Ok(SyncOutcome::default());
        };

        // --- Vanished-root safety gate (runs BEFORE any create_dir_all) ---
        let db_entries = state::get_all_for_root(&self.pool, root_index).await?;
        let already_suspended = state::is_suspended(&self.pool, root_index).await?;
        let has_content = root_has_content_at(base_path, &local_filter, self.charset()).await;
        let filter_folders = filter_folders_on_disk(base_path, &local_filter, self.charset()).await;
        let db_count = db_entries
            .iter()
            .filter(|e| row_expects_content(e, &filter_folders))
            .count() as u64;

        match reconciler::evaluate_root_guard(
            db_count,
            already_suspended,
            has_content,
            root.direction(),
        ) {
            reconciler::RootGuard::Wait(reason) => {
                tracing::error!(
                    root = %base_path.display(),
                    reason = %reason,
                    "not syncing: waiting for the local folder"
                );
                return Ok(SyncOutcome::default());
            }
            reconciler::RootGuard::Suspend(reason) => {
                if !already_suspended {
                    tracing::error!(
                        root = %base_path.display(),
                        tracked = db_count,
                        reason = %reason,
                        fix = %format!("{} resume", self.config.cli_prefix()),
                        "SUSPENDING sync root: local folder vanished/empty — refusing to \
                         propagate deletions to Box. Run the fix command after restoring it."
                    );
                    state::suspend(&self.pool, root_index, &reason).await?;
                }
                // Write the breadcrumb once it has reached Box; until then
                // retry on every pass (the network may not be up at boot).
                if !state::alert_written(&self.pool, root_index).await?
                    && self
                        .write_alert_files(root_index, db_count, &reason, &local_filter)
                        .await
                {
                    state::mark_alert_written(&self.pool, root_index).await?;
                }
                return Ok(SyncOutcome::default());
            }
            reconciler::RootGuard::Ok => {}
        }

        match self.overlapping_roots(root_index).await {
            Ok(others) if others.is_empty() => {}
            Ok(others) => {
                tracing::error!(
                    "not syncing: {}. Change the config and restart boxyncd, \
                     or move the folder on Box",
                    self.describe_overlap(root_index, &others)
                );
                return Ok(SyncOutcome::default());
            }
            Err(e) => {
                tracing::warn!(
                    root = %base_path.display(),
                    error = format!("{e:#}"),
                    "not syncing yet: cannot check whether the Box folder of this \
                     upload-only root overlaps the one of another root"
                );
                return Ok(SyncOutcome::default());
            }
        }

        // Ensure local root directory exists — ONLY on first-ever sync. Never
        // recreate a root with any row, also one that the guard does not count
        // or that is in the local trash, and never create an upload-only root:
        // Box has nothing to put there.
        if !root.is_upload_only() && !state::has_rows(&self.pool, root_index).await? {
            tokio::fs::create_dir_all(base_path)
                .await
                .with_context(|| format!("Failed to create sync root: {}", base_path.display()))?;
        }

        // 1. Walk the remote tree
        tracing::debug!("walking remote tree");
        let (remote_tree, remote_unsynced, skipped) = self
            .walk_remote_tree(
                &root.box_folder_id,
                "",
                &remote_filter,
                trashes_outside_rules(root),
            )
            .await?;
        tracing::debug!(count = remote_tree.len(), "remote entries found");

        // 2. Walk the local tree and reconcile; the DB baseline is loaded above.
        tracing::debug!(count = db_entries.len(), "DB entries loaded");
        let RootPlan {
            actions,
            linked,
            replaced,
            local_tree,
            remote_tree,
        } = self
            .plan_root(
                root_index,
                &local_filter,
                &db_entries,
                remote_tree,
                &remote_unsynced,
                &skipped,
            )
            .await?;
        let mut outcome = if actions.is_empty() {
            if linked.is_empty() && replaced.is_empty() {
                tracing::info!("everything in sync");
            }
            SyncOutcome::default()
        } else {
            tracing::info!(count = actions.len(), "actions to execute");
            // 3. Execute actions
            let probe = RootProbe {
                base_path,
                filter: &local_filter,
                charset: self.charset(),
                // Files that are not tracked yet get their rows in this pass.
                expects_content: AtomicBool::new(db_count > 0 || has_content),
                filter_folders,
                leaving: local_deletes(&actions),
            };
            self.execute_actions(root_index, &actions, &probe, &remote_tree, &local_tree)
                .await?
        };

        // 4. Fixup timestamps for already-synced files whose local mtime
        //    doesn't match Box's content_modified_at (e.g. files synced
        //    before timestamp preservation was added).
        let fixup = self
            .fixup_timestamps(
                root_index,
                base_path,
                &db_entries,
                &remote_tree,
                &local_tree,
            )
            .await;
        self.remember_unchanged(&db_entries, &local_tree).await?;
        outcome.merge(fixup?);

        Ok(outcome)
    }

    /// Walk the local tree of a root and work out what a pass has to do, from
    /// the listed Box tree and the DB baseline. A local folder that went away
    /// since the first check is an error, so nothing is executed; only a
    /// two-way root that tracks nothing may be empty. An upload-only root also
    /// trashes `skipped` Box items, before anything else: one can hold the name
    /// of a file or folder this pass creates.
    async fn plan_root(
        &self,
        root_index: i64,
        local_filter: &PathFilter,
        db_entries: &[SyncEntry],
        mut remote_tree: Vec<RemoteEntry>,
        remote_unsynced: &UnsyncedDirs,
        skipped: &[SkippedRemote],
    ) -> Result<RootPlan> {
        let root = &self.config.sync[root_index as usize];
        let base_path = &root.local_path;
        let db_by_path: std::collections::HashMap<&str, &SyncEntry> = db_entries
            .iter()
            .map(|e| (e.relative_path.as_str(), e))
            .collect();

        // Skips SHA1 for files unchanged since last sync.
        tracing::debug!("walking local tree");
        let walk = self
            .walk_local_tree(base_path, local_filter, &db_by_path, true)
            .await?;
        // A two-way root that tracks nothing deletes nothing, and its first
        // sync fills an empty folder.
        let has_content = root_has_content_at(base_path, local_filter, self.charset()).await;
        let trusted = walk_is_trusted(&walk, has_content);
        let filter_folders = filter_folders_on_disk(base_path, local_filter, self.charset()).await;
        let expects_content = db_entries
            .iter()
            .any(|e| row_expects_content(e, &filter_folders));
        if !trusted && (root.is_upload_only() || expects_content) {
            // Listing Box takes time: the share may have been unmounted since
            // the check before it, and its files would look deleted. An error
            // instead of a suspension: a dry-run gets here too and must not
            // write to the DB, and the next pass suspends the root if the
            // folder is still empty.
            anyhow::ensure!(
                !has_content,
                "local folder is not empty, but reading it found nothing that syncs \
                 (file system mounted just now?), nothing was changed"
            );
            anyhow::bail!(
                "local folder is empty or missing after reading it \
                 (file system not mounted?), nothing was changed"
            );
        }

        let replaced = walk.replaced_items(root, local_filter, db_entries);
        let LocalWalk {
            entries: mut local_tree,
            unsynced: local_unsynced,
            unreadable,
            ..
        } = walk;
        local_filter.prune_pass_through(&mut local_tree, &mut remote_tree);
        reconciler::prune_unsynced_only_dirs(
            &mut local_tree,
            &mut remote_tree,
            db_entries,
            &local_unsynced,
            remote_unsynced,
        );
        tracing::debug!(count = local_tree.len(), "local entries found");

        let mut actions = if root.is_upload_only() {
            reconciler::trash_actions(skipped, trashes_outside_rules(root), |p| {
                local_filter.is_control_file(p)
            })
        } else {
            Vec::new()
        };
        actions.extend(reconciler::reconcile(
            &local_tree,
            &remote_tree,
            db_entries,
            root.direction(),
        ));
        let actions = leave_unreadable_alone(root, actions, &unreadable, db_entries);
        let mut actions = reconciler::keep_unreadable(actions, &replaced, db_entries);
        let mut replaced: Vec<String> = replaced.into_iter().collect();
        replaced.sort();
        for path in &replaced {
            tracing::warn!(
                root = %root.local_path.display(),
                path = %path,
                "a symbolic link or special file is in the place of this synced item, \
                 nothing is changed for it here or on Box"
            );
        }
        if !trusted {
            // Only the folders that lead to the filter file can be tracked
            // here. With the share not mounted they look deleted.
            actions.retain(|a| {
                let SyncAction::DeleteRemote { relative_path, .. } = a else {
                    return true;
                };
                tracing::info!(
                    path = %relative_path,
                    "kept on Box: the local folder is empty (file system not mounted?)"
                );
                false
            });
        }
        let (actions, linked) = leave_links_alone(root, actions, self.charset()).await;
        Ok(RootPlan {
            actions,
            linked,
            replaced,
            local_tree,
            remote_tree,
        })
    }

    /// Fix up timestamps for already-synced files where the local mtime doesn't
    /// match Box's `content_modified_at`.  Keeps the older timestamp, pushing it
    /// to whichever side is newer.  This handles files that were synced before
    /// timestamp preservation was added.
    ///
    /// In an upload-only root the local timestamp is never changed; only a
    /// newer one on Box is set back.
    async fn fixup_timestamps(
        &self,
        root_index: i64,
        base_path: &Path,
        db_entries: &[SyncEntry],
        remote_tree: &[RemoteEntry],
        local_tree: &[LocalEntry],
    ) -> Result<SyncOutcome> {
        let remote_by_path: std::collections::HashMap<&str, &RemoteEntry> = remote_tree
            .iter()
            .map(|e| (e.relative_path.as_str(), e))
            .collect();
        let local_by_path: std::collections::HashMap<&str, &LocalEntry> = local_tree
            .iter()
            .map(|e| (e.relative_path.as_str(), e))
            .collect();

        let upload_only = self.config.sync[root_index as usize].is_upload_only();
        let mut outcome = SyncOutcome::default();
        let mut fixed = 0u64;

        for db in db_entries {
            if db.entry_type != "file" || db.sync_status != "synced" {
                continue;
            }

            let Some(remote) = remote_by_path.get(db.relative_path.as_str()) else {
                continue;
            };
            let Some(local) = local_by_path.get(db.relative_path.as_str()) else {
                continue;
            };

            let Some(remote_ts) = remote
                .modified_at
                .as_deref()
                .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            else {
                continue;
            };
            let Ok(local_ts) = chrono::DateTime::parse_from_rfc3339(&local.modified_at) else {
                continue;
            };

            if remote_ts == local_ts {
                continue;
            }
            if upload_only && remote_ts < local_ts {
                continue;
            }

            let path = &db.relative_path;

            // `db`, `remote` and `local` are from before the actions ran. An
            // action that wrote the row (every write sets `last_sync_at`) has
            // set the times too, and one that failed left its error there.
            let Some(row) = state::get_by_path(&self.pool, root_index, path).await? else {
                continue;
            };
            if row.last_sync_at != db.last_sync_at || row.sync_status != "synced" {
                continue;
            }
            // The row is about another Box item than the listed one.
            if upload_only && row.box_id.as_deref() != Some(remote.box_id.as_str()) {
                continue;
            }

            if remote_ts < local_ts {
                // Remote is older — set local mtime to match
                let full_path = sync_path::local_path(base_path, path, self.charset());
                let ts_str = remote.modified_at.as_deref().unwrap_or_default();
                let Some((modified_at, known_at)) =
                    observed::set_time_if_unchanged(&full_path, local, ts_str).await?
                else {
                    tracing::info!(path = %path, "changed locally during the sync, handled later");
                    continue;
                };
                let mut entry = row;
                entry.local_modified_at = Some(modified_at);
                entry.last_sync_at = Some(known_at);
                state::upsert(&self.pool, &entry).await?;
                fixed += 1;
                tracing::debug!(path = %path, "fixup: set local mtime to older remote timestamp");
            } else {
                // Local is older — push to Box
                if let Some(ref box_id) = row.box_id {
                    let new_time = whole_seconds(&local_ts);
                    self.client.update_file_info(box_id, &new_time).await?;
                    let mut entry = row.clone();
                    entry.remote_modified_at = Some(new_time);
                    // `last_sync_at` stays: nobody looked at the local file.
                    state::upsert(&self.pool, &entry).await?;
                    outcome.modified_remote = true;
                    fixed += 1;
                    tracing::debug!(
                        path = %path,
                        "fixup: set remote mtime to older local timestamp"
                    );
                }
            }
        }

        if fixed > 0 {
            tracing::info!(count = fixed, "timestamps consolidated");
        }

        Ok(outcome)
    }

    /// Record when the files that were read in this pass and still have the
    /// content of their row were looked at, so that the next pass does not read
    /// them again. Rows written in this pass are left alone.
    async fn remember_unchanged(
        &self,
        db_entries: &[SyncEntry],
        local_tree: &[LocalEntry],
    ) -> Result<()> {
        let db_by_path: std::collections::HashMap<&str, &SyncEntry> = db_entries
            .iter()
            .map(|e| (e.relative_path.as_str(), e))
            .collect();
        let mut looks = Vec::new();
        for local in local_tree {
            // A file changed just now is read once more in the next pass.
            let Some(seen) = &local.seen else { continue };
            if !seen.read || seen.ctime > seen.known_at {
                continue;
            }
            let Some(row) = db_by_path.get(local.relative_path.as_str()) else {
                continue;
            };
            if row.entry_type == "file" && local.sha1.is_some() && local.sha1 == row.local_sha1 {
                looks.push(state::LocalLook {
                    row,
                    modified_at: &local.modified_at,
                    known_at: seen.known_at.to_rfc3339(),
                });
            }
        }
        state::record_local_looks(&self.pool, &looks).await
    }

    /// Walk the remote Box folder tree concurrently, building a flat list of RemoteEntry.
    ///
    /// Uses a bounded `JoinSet` (up to 4 concurrent API calls) so that large
    /// hierarchies are listed in parallel instead of sequentially.
    ///
    /// Also returns the skipped items: the web links inside the rules and,
    /// with `collect_skipped`, everything outside the rules. Only then are
    /// folders outside the rules entered.
    async fn walk_remote_tree(
        &self,
        folder_id: &str,
        prefix: &str,
        filter: &PathFilter,
        collect_skipped: bool,
    ) -> Result<(Vec<RemoteEntry>, UnsyncedDirs, Vec<SkippedRemote>)> {
        let api_sem = Arc::new(Semaphore::new(4));
        let client = Arc::clone(&self.client);
        let filter = Arc::new(filter.clone());
        let mut entries = Vec::new();
        let mut unsynced = UnsyncedDirs::new();
        let mut skipped = Vec::new();
        let mut join_set = tokio::task::JoinSet::new();

        // Start with the root folder
        let mut to_list = vec![RemoteFolder {
            box_id: folder_id.to_string(),
            path: prefix.to_string(),
            outside_rules: false,
        }];

        loop {
            for folder in to_list {
                let sem = Arc::clone(&api_sem);
                let cl = Arc::clone(&client);
                let flt = Arc::clone(&filter);
                join_set.spawn(async move {
                    let _permit = sem.acquire().await.map_err(|e| anyhow::anyhow!("{e}"))?;
                    list_remote_folder(&cl, folder, &flt, collect_skipped).await
                });
            }
            let Some(result) = join_set.join_next().await else {
                break;
            };
            let listing = result.context("remote tree walk task panicked")??;
            entries.extend(listing.entries);
            skipped.extend(listing.skipped);
            if listing.holds_unsynced {
                unsynced.insert(listing.prefix);
            }
            to_list = listing.subfolders;
        }

        Ok((entries, unsynced, skipped))
    }

    /// Recursively walk the local directory tree, building a flat list of LocalEntry.
    /// Uses DB entries to skip SHA1 computation for files unchanged since last sync
    /// (based on inode ctime), avoiding unnecessary file reads and inotify noise.
    async fn walk_local_tree<'a>(
        &self,
        base_path: &Path,
        filter: &PathFilter,
        db_by_path: &std::collections::HashMap<&'a str, &'a SyncEntry>,
        hash_unknown: bool,
    ) -> Result<LocalWalk> {
        let mut walk = LocalWalk::default();
        self.walk_local_dir(
            base_path,
            base_path,
            String::new(),
            filter,
            &mut walk,
            db_by_path,
            hash_unknown,
        )
        .await?;
        Ok(walk)
    }

    #[allow(clippy::too_many_arguments)]
    fn walk_local_dir<'a>(
        &'a self,
        base_path: &'a Path,
        dir: &'a Path,
        dir_rel: String,
        filter: &'a PathFilter,
        walk: &'a mut LocalWalk,
        db_by_path: &'a std::collections::HashMap<&'a str, &'a SyncEntry>,
        hash_unknown: bool,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let mut read_dir = tokio::fs::read_dir(dir)
                .await
                .with_context(|| format!("Failed to read dir: {}", dir.display()))?;

            while let Some(entry) = read_dir.next_entry().await? {
                let path = entry.path();
                let look = chrono::Utc::now();
                let meta = match tokio::fs::symlink_metadata(&path).await {
                    Ok(m) => m,
                    Err(e) => {
                        tracing::warn!(path = %path.display(), error = %e, "cannot stat, skipping");
                        if e.kind() != std::io::ErrorKind::NotFound {
                            walk.unreadable.insert(sync_path::relative_path(
                                base_path,
                                &path,
                                self.charset(),
                            )?);
                        }
                        continue;
                    }
                };

                // Skip symlinks
                if meta.is_symlink() {
                    tracing::debug!(path = %path.display(), "skipping symlink");
                    walk.unsynced.insert(dir_rel.clone());
                    // The UTF-8 twin of a legacy name is what syncs at the path.
                    let (key_name, converted) =
                        sync_path::name_to_key(&entry.file_name(), self.charset());
                    let has_twin = converted
                        && tokio::fs::symlink_metadata(dir.join(&key_name))
                            .await
                            .is_ok();
                    if !has_twin {
                        walk.not_followed.insert(sync_path::relative_path(
                            base_path,
                            &path,
                            self.charset(),
                        )?);
                    }
                    continue;
                }

                let relative = sync_path::relative_path(base_path, &path, self.charset())?;
                let (key_name, converted) =
                    sync_path::name_to_key(&entry.file_name(), self.charset());
                if converted {
                    // A UTF-8 twin would map to the same sync key: sync only
                    // the UTF-8 one and leave the legacy-named entry alone.
                    if tokio::fs::symlink_metadata(dir.join(&key_name))
                        .await
                        .is_ok()
                    {
                        tracing::warn!(
                            path = %relative,
                            "skipping non-UTF-8 name: an entry with the same name in UTF-8 exists"
                        );
                        walk.unsynced.insert(dir_rel.clone());
                        continue;
                    }
                    tracing::debug!(
                        path = %relative,
                        charset = ?self.charset(),
                        "decoded non-UTF-8 file name"
                    );
                }

                // Check include/exclude rules
                if !filter.allows(&relative, meta.is_dir()) {
                    tracing::debug!(path = %relative, "filtered out (local)");
                    walk.unsynced.insert(dir_rel.clone());
                    continue;
                }

                if meta.is_dir() {
                    walk.entries.push(LocalEntry {
                        relative_path: relative.clone(),
                        is_dir: true,
                        sha1: None,
                        size: 0,
                        modified_at: String::new(),
                        seen: None,
                    });

                    // Recurse
                    self.walk_local_dir(
                        base_path,
                        &path,
                        relative,
                        filter,
                        walk,
                        db_by_path,
                        hash_unknown,
                    )
                    .await?;
                } else if meta.is_file() {
                    let size = meta.len();
                    let mtime = observed::mtime(&meta).to_rfc3339();
                    let seen = observed::Seen {
                        ctime: observed::ctime(&meta),
                        known_at: observed::known_since(look),
                        read: true,
                    };

                    let (sha1, seen) =
                        if let Some(cached) = cached_sha1(&meta, look, &relative, db_by_path) {
                            cached
                        } else if !hash_unknown {
                            (None, seen)
                        } else {
                            match hash::compute_sha1(&path).await {
                                Ok(h) => (Some(h), seen),
                                Err(e) => {
                                    tracing::warn!(
                                        path = %relative, error = %e, "SHA-1 failed, skipping"
                                    );
                                    if !e
                                        .downcast_ref::<std::io::Error>()
                                        .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound)
                                    {
                                        walk.unreadable.insert(relative);
                                    }
                                    continue;
                                }
                            }
                        };

                    walk.entries.push(LocalEntry {
                        relative_path: relative,
                        is_dir: false,
                        sha1,
                        size,
                        modified_at: mtime,
                        seen: Some(seen),
                    });
                } else {
                    // A socket, FIFO or device: never synced.
                    walk.unsynced.insert(dir_rel.clone());
                    walk.not_followed.insert(relative);
                }
            }

            Ok(())
        })
    }

    /// Execute a list of sync actions, returning what was touched for echo
    /// suppression. A failed action does not stop the others, except when the
    /// local folder of the root went away ([`RootVanished`]).
    async fn execute_actions(
        &self,
        root_index: i64,
        actions: &[SyncAction],
        probe: &RootProbe<'_>,
        remote_tree: &[RemoteEntry],
        local_tree: &[LocalEntry],
    ) -> Result<SyncOutcome> {
        // Build a lookup for remote entries (to resolve parent IDs)
        let remote_by_path: std::collections::HashMap<&str, &RemoteEntry> = remote_tree
            .iter()
            .map(|e| (e.relative_path.as_str(), e))
            .collect();

        let mut outcome = SyncOutcome::default();
        let mut created = self.config.sync[root_index as usize]
            .is_upload_only()
            .then(CreatedFolders::new);

        // Folders this pass had to delete locally that still have their row, so
        // that failed. The row holds the ID of a Box folder that is no longer
        // in the root: what is sent there would leave the root, and the next
        // pass would delete it locally. New items below run after the deletes.
        let mut kept: HashSet<&str> = HashSet::new();
        for action in actions {
            if let SyncAction::Upload { relative_path, .. }
            | SyncAction::CreateRemoteDir { relative_path, .. } = action
                && reconciler::in_folder_of(relative_path, &kept)
            {
                tracing::warn!(
                    path = %relative_path,
                    "not sent to Box yet: its folder is gone from its place there, \
                     and something in the folder could not be deleted locally"
                );
                continue;
            }
            let _permit = self.semaphore.acquire().await?;

            match self
                .execute_action(
                    action,
                    root_index,
                    probe,
                    &remote_by_path,
                    local_tree,
                    created.as_mut(),
                )
                .await
            {
                Ok(action_outcome) => outcome.merge(action_outcome),
                // The outcome so far is lost with it: the events that Box
                // sends for this pass's own changes are not suppressed, but
                // checked one by one.
                Err(e) if e.is::<RootVanished>() => return Err(e),
                Err(e) => {
                    tracing::error!(error = format!("{e:#}"), action = ?action, "action failed");
                    if let Some(path) = action_path(action)
                        && let Ok(Some(entry)) =
                            state::get_by_path(&self.pool, root_index, path).await
                    {
                        let _ = state::set_error(&self.pool, entry.id, &format!("{e:#}")).await;
                    }
                }
            }
            if let SyncAction::DeleteLocal { relative_path } = action
                && state::get_by_path(&self.pool, root_index, relative_path)
                    .await?
                    .is_some()
            {
                kept.insert(relative_path);
            }
        }

        Ok(outcome)
    }

    /// Execute a single sync action, returning whether remote was modified.
    /// `created` is set in a full pass of an upload-only root only, see
    /// [`Self::resolve_parent_id`].
    async fn execute_action(
        &self,
        action: &SyncAction,
        root_index: i64,
        probe: &RootProbe<'_>,
        remote_by_path: &std::collections::HashMap<&str, &RemoteEntry>,
        local_tree: &[LocalEntry],
        created: Option<&mut CreatedFolders>,
    ) -> Result<SyncOutcome> {
        let root = &self.config.sync[root_index as usize];
        let base_path = probe.base_path;
        if reconciler::refuses_local_write(root.direction(), action) {
            tracing::error!(
                root = %root.local_path.display(),
                path = action_path(action).unwrap_or(""),
                action = ?action,
                "refused: upload-only root never writes locally"
            );
            return Ok(SyncOutcome::default());
        }
        if reconciler::refuses_box_trash(root.direction(), action) {
            tracing::error!(
                root = %root.local_path.display(),
                path = action_path(action).unwrap_or(""),
                action = ?action,
                "refused: only an upload-only root trashes Box items that never sync"
            );
            return Ok(SyncOutcome::default());
        }

        // The link or special file can be newer than the decision.
        if let Some(path) = action_path(action)
            && let Some(item) = self.replaced_item(root_index, path).await?
        {
            anyhow::bail!("nothing changed: {item} is a symbolic link or special file");
        }

        // The local item of the action as it was listed.
        let listed = || {
            let path = action_path(action)?;
            local_tree.iter().find(|e| e.relative_path == path)
        };
        let mut outcome = SyncOutcome::default();
        match action {
            SyncAction::Download {
                relative_path,
                box_id,
            } => {
                tracing::info!(path = %relative_path, "downloading");
                downloader::download_and_record(
                    &self.client,
                    &self.pool,
                    box_id,
                    relative_path,
                    root_index,
                    probe,
                    listed(),
                )
                .await?;
            }

            SyncAction::Upload {
                relative_path,
                parent_id,
            } => {
                // Resolve parent ID: if empty, look it up from the remote tree
                let resolved_parent = if parent_id.is_empty() {
                    self.resolve_parent_id(
                        relative_path,
                        root_index,
                        remote_by_path,
                        created.as_deref(),
                    )
                    .await?
                } else {
                    parent_id.clone()
                };

                tracing::info!(path = %relative_path, parent = %resolved_parent, "uploading");
                uploader::upload_and_record(
                    &self.client,
                    &self.pool,
                    relative_path,
                    base_path,
                    &resolved_parent,
                    root_index,
                    self.charset(),
                )
                .await?;
                outcome.modified_remote = true;
            }

            SyncAction::UploadVersion {
                relative_path,
                file_id,
                etag,
            } => {
                tracing::info!(path = %relative_path, "uploading new version");
                uploader::upload_version_and_record(
                    &self.client,
                    &self.pool,
                    relative_path,
                    &sync_path::local_path(base_path, relative_path, self.charset()),
                    file_id,
                    etag.as_deref(),
                    root_index,
                )
                .await?;
                outcome.modified_remote = true;
            }

            SyncAction::DeleteLocal { relative_path } => {
                let full_path = sync_path::local_path(base_path, relative_path, self.charset());

                refuse_symlink(base_path, folder_of(relative_path), self.charset()).await?;
                let on_disk_dir = tokio::fs::symlink_metadata(&full_path)
                    .await
                    .is_ok_and(|m| m.is_dir());
                let tracked_dir = state::get_by_path(&self.pool, root_index, relative_path)
                    .await?
                    .is_some_and(|e| e.entry_type == "folder");
                if on_disk_dir || tracked_dir {
                    self.delete_local_dir(root_index, probe, relative_path)
                        .await?;
                } else if let Some(listed) = listed()
                    && observed::changed_since(&full_path, listed).await?
                {
                    // The row stays, so the next look uploads the file.
                    tracing::info!(path = %relative_path, "file kept: it changed since the last sync");
                } else if let Some(trash_base) = root.resolved_remote_trash_path() {
                    // Move to trash instead of deleting
                    let meta = tokio::fs::metadata(&full_path).await;
                    match meta {
                        Ok(_) => {
                            tracing::info!(path = %relative_path, "moving to trash");
                            let dest = trash::move_to_trash(&trash_base, relative_path, &full_path)
                                .await?;
                            if let Some(entry) =
                                state::get_by_path(&self.pool, root_index, relative_path).await?
                            {
                                state::mark_trashed(&self.pool, entry.id, &dest.to_string_lossy())
                                    .await?;
                            }
                        }
                        Err(e) if !means_absent(&e) => {
                            return Err(e)
                                .with_context(|| format!("Cannot stat {}", full_path.display()));
                        }
                        Err(_) => {
                            probe.check_absent(&self.pool, root_index).await?;
                            tracing::debug!(path = %relative_path, "already gone locally");
                            if let Some(entry) =
                                state::get_by_path(&self.pool, root_index, relative_path).await?
                            {
                                state::delete_entry(&self.pool, entry.id).await?;
                            }
                        }
                    }
                } else {
                    // Direct deletion (no trash configured)
                    tracing::info!(path = %relative_path, "deleting locally");

                    let meta = tokio::fs::metadata(&full_path).await;
                    match meta {
                        Ok(_) => {
                            tokio::fs::remove_file(&full_path).await.with_context(|| {
                                format!("Failed to remove file: {}", full_path.display())
                            })?;
                        }
                        Err(e) if !means_absent(&e) => {
                            return Err(e)
                                .with_context(|| format!("Cannot stat {}", full_path.display()));
                        }
                        Err(_) => {
                            probe.check_absent(&self.pool, root_index).await?;
                            tracing::debug!(path = %relative_path, "already gone locally");
                        }
                    }

                    // Remove from DB
                    if let Some(entry) =
                        state::get_by_path(&self.pool, root_index, relative_path).await?
                    {
                        state::delete_entry(&self.pool, entry.id).await?;
                    }
                }
            }

            SyncAction::DeleteRemote {
                relative_path,
                box_id,
                etag,
                is_dir,
            } => {
                if *is_dir {
                    return self
                        .delete_remote_dir(root_index, box_id, relative_path)
                        .await;
                }
                tracing::info!(path = %relative_path, box_id = %box_id, "deleting on Box");
                self.client.delete_file(box_id, etag.as_deref()).await?;

                if let Some(row) = state::get_by_box_id(&self.pool, root_index, box_id).await? {
                    state::delete_entry(&self.pool, row.id).await?;
                }
                outcome.modified_remote = true;
            }

            SyncAction::TrashRemote {
                relative_path,
                box_id,
                kind,
            } => {
                let reason = match kind {
                    RemoteKind::WebLink => "a web link",
                    RemoteKind::File | RemoteKind::Folder => "outside the rules",
                };
                tracing::info!(
                    root = %root.local_path.display(),
                    path = %relative_path,
                    kind = ?kind,
                    "moving to the Box trash: {reason}"
                );
                match kind {
                    RemoteKind::File => self.client.delete_file(box_id, None).await?,
                    RemoteKind::Folder => self.client.delete_folder_recursive(box_id).await?,
                    RemoteKind::WebLink => self.client.delete_web_link(box_id).await?,
                }
                outcome.modified_remote = true;
                self.forget_at_and_below(root_index, relative_path).await?;
            }

            SyncAction::CreateLocalDir { relative_path } => {
                let full_path = sync_path::local_path(base_path, relative_path, self.charset());
                probe.check().await?;
                // A link in the place of the folder itself would pass for it.
                refuse_symlink(base_path, relative_path, self.charset()).await?;
                tracing::info!(path = %relative_path, "creating local directory");
                tokio::fs::create_dir_all(&full_path)
                    .await
                    .with_context(|| format!("Failed to create dir: {}", full_path.display()))?;
                probe.written().await;

                // Record the directory in DB
                if let Some(remote) = remote_by_path.get(relative_path.as_str()) {
                    let entry = SyncEntry {
                        id: 0,
                        sync_root_index: root_index,
                        box_id: Some(remote.box_id.clone()),
                        box_parent_id: Some(remote.parent_id.clone()),
                        entry_type: "folder".into(),
                        relative_path: relative_path.clone(),
                        local_sha1: None,
                        remote_sha1: None,
                        remote_etag: remote.etag.clone(),
                        remote_version_id: None,
                        remote_modified_at: remote.modified_at.clone(),
                        local_modified_at: None,
                        local_size: None,
                        sync_status: "synced".into(),
                        last_sync_at: None,
                        last_error: None,
                        retry_count: 0,
                        trashed_at: None,
                        trash_path: None,
                    };
                    state::upsert(&self.pool, &entry).await?;
                }
            }

            SyncAction::CreateRemoteDir {
                relative_path,
                parent_id,
            } => {
                let dir_name = relative_path.rsplit('/').next().unwrap_or(relative_path);

                let resolved_parent = if parent_id.is_empty() {
                    self.resolve_parent_id(
                        relative_path,
                        root_index,
                        remote_by_path,
                        created.as_deref(),
                    )
                    .await?
                } else {
                    parent_id.clone()
                };

                tracing::info!(path = %relative_path, "creating remote directory");
                let folder = self
                    .client
                    .create_folder(dir_name, &resolved_parent)
                    .await?;
                if let Some(created) = created {
                    created.insert(relative_path.clone(), folder.id.clone());
                }

                let entry = SyncEntry {
                    id: 0,
                    sync_root_index: root_index,
                    box_id: Some(folder.id),
                    box_parent_id: Some(resolved_parent),
                    entry_type: "folder".into(),
                    relative_path: relative_path.clone(),
                    local_sha1: None,
                    remote_sha1: None,
                    remote_etag: folder.etag,
                    remote_version_id: None,
                    remote_modified_at: None,
                    local_modified_at: None,
                    local_size: None,
                    sync_status: "synced".into(),
                    last_sync_at: None,
                    trashed_at: None,
                    trash_path: None,
                    last_error: None,
                    retry_count: 0,
                };
                state::upsert(&self.pool, &entry).await?;
                outcome.modified_remote = true;
            }

            SyncAction::Conflict {
                relative_path,
                box_id,
            } => {
                // Download the remote version under a conflict name,
                // keep the local version as-is.
                let conflict_rel = conflict::conflict_path(relative_path);
                tracing::warn!(
                    path = %relative_path,
                    conflict_copy = %conflict_rel,
                    "conflict detected — downloading remote as conflict copy"
                );

                // The copy gets no row: the only Box item it could name is the
                // one of `relative_path`. It is a new local file, which the next
                // look sends to Box under its own name.
                let copy =
                    downloader::download(&self.client, box_id, &conflict_rel, probe, None).await?;
                // Without the row below the next pass would write one more copy.
                if let Err(e) = downloader::set_box_time(&copy, &conflict_rel, probe).await {
                    tracing::warn!(
                        path = %conflict_rel,
                        error = format!("{e:#}"),
                        "conflict copy keeps the time of the download"
                    );
                }

                // The Box version in the copy becomes the baseline of both
                // sides, so the local version counts as an edit of it: the next
                // look uploads it, or finds a new conflict when Box changed
                // again. Recorded as synced, a later Box version would replace
                // it although it is nowhere on Box.
                let local_path = sync_path::local_path(base_path, relative_path, self.charset());
                if let Some(local) = listed()
                    && local_path.exists()
                {
                    let remote = copy.remote;
                    // A folder has no content to upload.
                    let baseline = if local.is_dir {
                        None
                    } else {
                        copy.written.sha1
                    };
                    let pending = local.is_dir || local.sha1 != baseline;
                    let entry = SyncEntry {
                        id: 0,
                        sync_root_index: root_index,
                        box_id: Some(remote.id),
                        box_parent_id: remote.parent.map(|p| p.id),
                        entry_type: "file".into(),
                        relative_path: relative_path.clone(),
                        local_sha1: baseline,
                        remote_sha1: remote.sha1,
                        remote_etag: remote.etag,
                        remote_version_id: remote.file_version.map(|v| v.id),
                        remote_modified_at: remote.content_modified_at.or(remote.modified_at),
                        local_modified_at: None,
                        local_size: None,
                        sync_status: if pending { "conflict" } else { "synced" }.into(),
                        last_sync_at: Some(observed::NEVER_SEEN.into()),
                        last_error: None,
                        retry_count: 0,
                        trashed_at: None,
                        trash_path: None,
                    };
                    state::upsert(&self.pool, &entry).await?;
                }
            }

            SyncAction::RemoveDbEntry { entry_id } => {
                tracing::debug!(entry_id, "removing stale DB entry");
                state::delete_entry(&self.pool, *entry_id).await?;
            }

            SyncAction::RecordSynced { relative_path } => {
                tracing::debug!(path = %relative_path, "recording as synced");
                // Build entry from current local + remote state
                let remote = remote_by_path.get(relative_path.as_str());
                let local = listed();

                let is_file = !local.is_some_and(|l| l.is_dir);

                // Timestamp consolidation for files: keep the older timestamp
                // on both sides so mtime stays consistent. In an upload-only
                // root the local one always counts.
                let mut final_local_mtime = local.map(|l| l.modified_at.clone());
                let mut final_remote_mtime = remote.and_then(|r| r.modified_at.clone());
                let mut known_at = local
                    .and_then(|l| l.seen.as_ref())
                    .map(|s| s.known_at.to_rfc3339());

                if is_file
                    && let (Some(local_ts), Some(remote_ts)) = (
                        local.and_then(|l| {
                            chrono::DateTime::parse_from_rfc3339(&l.modified_at).ok()
                        }),
                        remote.and_then(|r| {
                            r.modified_at
                                .as_deref()
                                .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                        }),
                    )
                {
                    if root.is_upload_only() {
                        // Box keeps whole seconds: a finer difference is none.
                        if local_ts.timestamp() != remote_ts.timestamp()
                            && let Some(r) = remote
                        {
                            let ts_str = whole_seconds(&local_ts);
                            self.client.update_file_info(&r.box_id, &ts_str).await?;
                            final_remote_mtime = Some(ts_str);
                            outcome.modified_remote = true;
                            tracing::debug!(
                                path = %relative_path,
                                "set remote mtime to the local timestamp"
                            );
                        }
                    } else if remote_ts < local_ts {
                        // Remote is older — pull it to local
                        let full_path =
                            sync_path::local_path(base_path, relative_path, self.charset());
                        let ts_str = remote
                            .and_then(|r| r.modified_at.clone())
                            .unwrap_or_default();
                        if let Some(local) = local
                            && let Some((modified_at, set_at)) =
                                observed::set_time_if_unchanged(&full_path, local, &ts_str).await?
                        {
                            final_local_mtime = Some(modified_at);
                            known_at = Some(set_at);
                            tracing::debug!(
                                path = %relative_path,
                                "consolidated: set local mtime to older remote timestamp"
                            );
                        }
                    } else if local_ts < remote_ts {
                        // Local is older — push it to Box
                        if let Some(r) = remote {
                            let ts_str = whole_seconds(&local_ts);
                            self.client.update_file_info(&r.box_id, &ts_str).await?;
                            final_remote_mtime = Some(ts_str);
                            outcome.modified_remote = true;
                            tracing::debug!(
                                path = %relative_path,
                                "consolidated: set remote mtime to older local timestamp"
                            );
                        }
                    }
                }

                let entry = SyncEntry {
                    id: 0,
                    sync_root_index: root_index,
                    box_id: remote.map(|r| r.box_id.clone()),
                    box_parent_id: remote.map(|r| r.parent_id.clone()),
                    entry_type: if !is_file { "folder" } else { "file" }.into(),
                    relative_path: relative_path.clone(),
                    local_sha1: local.and_then(|l| l.sha1.clone()),
                    remote_sha1: remote.and_then(|r| r.sha1.clone()),
                    remote_etag: remote.and_then(|r| r.etag.clone()),
                    remote_version_id: None,
                    trashed_at: None,
                    trash_path: None,
                    remote_modified_at: final_remote_mtime,
                    local_modified_at: final_local_mtime,
                    local_size: local.map(|l| l.size as i64),
                    sync_status: "synced".into(),
                    last_sync_at: known_at,
                    last_error: None,
                    retry_count: 0,
                };
                state::upsert(&self.pool, &entry).await?;
            }
        }

        Ok(outcome)
    }

    /// Resolve the Box parent folder ID for a given relative path.
    ///
    /// Looks up the parent directory in the remote tree or DB.
    /// For root-level files, returns the sync root's box_folder_id.
    ///
    /// With `created`, the folders a full pass of an upload-only root has
    /// created so far, the DB does not count: the folder tracked there was
    /// moved out of the root on Box when the pass did not list it, and
    /// uploads into it would land outside the root. The item then fails, and
    /// a later pass sends it once its folder exists.
    async fn resolve_parent_id(
        &self,
        relative_path: &str,
        root_index: i64,
        remote_by_path: &std::collections::HashMap<&str, &RemoteEntry>,
        created: Option<&CreatedFolders>,
    ) -> Result<String> {
        // If the file is at root level (no '/'), use the sync root folder ID
        let parent_rel = match relative_path.rsplit_once('/') {
            Some((parent, _)) => parent,
            None => {
                return Ok(self.config.sync[root_index as usize].box_folder_id.clone());
            }
        };

        // Check remote tree first
        if let Some(remote) = remote_by_path.get(parent_rel) {
            return Ok(remote.box_id.clone());
        }

        if let Some(created) = created {
            return created.get(parent_rel).cloned().with_context(|| {
                format!("folder {parent_rel} is not on Box and was not created in this pass")
            });
        }

        // Check DB
        if let Some(entry) = state::get_by_path(&self.pool, root_index, parent_rel).await?
            && let Some(box_id) = entry.box_id
        {
            return Ok(box_id);
        }

        // Not tracked yet (e.g. a file saved inside a folder that only exists
        // locally): create the missing folder chain on Box.
        self.ensure_remote_parents(root_index, relative_path).await
    }

    /// Return the Box ID of the parent folder of `relative_path`, creating
    /// each missing folder of the chain on Box from the top down and
    /// recording it as a `folder` entry.
    async fn ensure_remote_parents(&self, root_index: i64, relative_path: &str) -> Result<String> {
        let mut parent_id = self.config.sync[root_index as usize].box_folder_id.clone();
        let Some((parent_rel, _)) = relative_path.rsplit_once('/') else {
            return Ok(parent_id);
        };

        let mut prefix = String::new();
        for name in parent_rel.split('/') {
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(name);

            if let Some(entry) = state::get_by_path(&self.pool, root_index, &prefix).await?
                && entry.entry_type == "folder"
                && let Some(box_id) = entry.box_id
            {
                parent_id = box_id;
                continue;
            }

            tracing::info!(path = %prefix, "creating remote directory");
            let (folder_id, etag) = match self.client.create_folder(name, &parent_id).await {
                Ok(f) => (f.id, f.etag),
                Err(e) if format!("{e:#}").contains("already exists") => {
                    let items = self.client.list_folder_items(&parent_id).await?;
                    let found = items
                        .into_iter()
                        .find(|i| i.is_folder() && i.name == name)
                        .with_context(|| {
                            format!(
                                "Folder '{name}' reported as existing but not found in {parent_id}"
                            )
                        })?;
                    (found.id, found.etag)
                }
                Err(e) => return Err(e),
            };

            let entry = SyncEntry {
                id: 0,
                sync_root_index: root_index,
                box_id: Some(folder_id.clone()),
                box_parent_id: Some(parent_id.clone()),
                entry_type: "folder".into(),
                relative_path: prefix.clone(),
                local_sha1: None,
                remote_sha1: None,
                remote_etag: etag,
                remote_version_id: None,
                remote_modified_at: None,
                local_modified_at: None,
                local_size: None,
                sync_status: "synced".into(),
                last_sync_at: None,
                trashed_at: None,
                trash_path: None,
                last_error: None,
                retry_count: 0,
            };
            state::upsert(&self.pool, &entry).await?;
            parent_id = folder_id;
        }

        Ok(parent_id)
    }

    /// Whether the filter lets a single-path event through to the engine.
    /// Pass-through folders sync only via their files, so they are skipped too.
    async fn targeted_path_allowed(
        &self,
        root_index: i64,
        side: Side,
        relative_path: &str,
    ) -> Result<bool> {
        let root = &self.config.sync[root_index as usize];
        let RootFilter::Ready(filter) = self.root_filter(root_index, side).await? else {
            tracing::debug!(
                root_index,
                "filter file not confirmed, skipping targeted sync"
            );
            return Ok(false);
        };
        let full = sync_path::local_path(&root.local_path, relative_path, self.charset());
        let is_dir = match tokio::fs::symlink_metadata(&full).await {
            Ok(m) => m.is_dir(),
            Err(_) => state::get_by_path(&self.pool, root_index, relative_path)
                .await?
                .is_some_and(|e| e.entry_type == "folder"),
        };
        let verdict = filter.verdict(relative_path, is_dir);
        if verdict != Verdict::Sync {
            tracing::debug!(path = %relative_path, ?verdict, "filtered, skipping targeted sync");
            return Ok(false);
        }
        if let Some(item) = self.replaced_item(root_index, relative_path).await? {
            tracing::info!(
                path = %relative_path,
                "nothing changed: {item} is a symbolic link or special file"
            );
            return Ok(false);
        }
        // The walk of a full pass does not follow links. A row recorded for a
        // path behind one would look deleted locally to the next pass.
        if let Some(link) =
            symlink_on_path(&root.local_path, folder_of(relative_path), self.charset()).await?
        {
            tracing::info!(path = %relative_path, "not synced: the folder {link} is a symbolic link");
            return Ok(false);
        }
        // A folder boxyncd made for its filter file syncs like a
        // pass-through folder; the full sync decides once it holds more.
        if is_dir
            && side == Side::Local
            && state::get_by_path(&self.pool, root_index, relative_path)
                .await?
                .is_none()
            && control_only_folder(&root.local_path, relative_path, &filter, self.charset()).await
        {
            tracing::debug!(
                path = %relative_path,
                "folder holds only boxyncd control files, skipping targeted sync"
            );
            return Ok(false);
        }
        Ok(true)
    }

    /// The first path at or above `relative_path` where a symbolic link or a
    /// special file is in the place of something tracked: what
    /// [`LocalWalk::replaced_items`] is for a pass. Fails when that cannot be
    /// told.
    async fn replaced_item(&self, root_index: i64, relative_path: &str) -> Result<Option<String>> {
        let root = &self.config.sync[root_index as usize];
        if root.is_upload_only() {
            return Ok(None);
        }
        let Some(item) = unsynced_on_path(&root.local_path, relative_path, self.charset()).await?
        else {
            return Ok(None);
        };
        let tracked = state::get_by_path(&self.pool, root_index, &item)
            .await?
            .is_some()
            || !state::get_below(&self.pool, root_index, &item)
                .await?
                .is_empty();
        Ok(tracked.then_some(item))
    }

    // ── Targeted (per-file) sync ────────────────────────────────────

    /// Tracked entries below `relative_path`, deepest first, when that path
    /// is gone locally; empty while it exists.
    async fn removed_folder_descendants(
        &self,
        root_index: i64,
        relative_path: &str,
    ) -> Result<Vec<String>> {
        let base_path = &self.config.sync[root_index as usize].local_path;
        let full = sync_path::local_path(base_path, relative_path, self.charset());
        if tokio::fs::symlink_metadata(&full).await.is_ok() {
            return Ok(Vec::new());
        }
        let entries = state::get_below(&self.pool, root_index, relative_path).await?;
        Ok(tracked_below(entries, relative_path)
            .into_iter()
            .map(|e| e.relative_path)
            .collect())
    }

    /// Sync a single locally-changed file without walking the tree.
    pub async fn sync_local_change(
        &self,
        root_index: i64,
        relative_path: &str,
    ) -> Result<SyncOutcome> {
        // For "rm -r" the watcher reports only the folder. A tracked folder
        // that syncs is deleted on Box child by child (delete_remote_dir);
        // for any other folder the tracked entries below it go one by one.
        let tracked = state::get_by_path(&self.pool, root_index, relative_path)
            .await?
            .is_some();
        if !tracked
            || !self
                .targeted_path_allowed(root_index, Side::Local, relative_path)
                .await?
        {
            let below = self
                .removed_folder_descendants(root_index, relative_path)
                .await?;
            if !below.is_empty() {
                tracing::info!(
                    path = %relative_path,
                    count = below.len(),
                    "folder removed locally: syncing the tracked entries below it"
                );
                // Skips the whole folder in a vanished root. Each Box delete
                // below checks again.
                let mut outcome = SyncOutcome::default();
                if !self.targeted_guard(root_index).await? {
                    return Ok(outcome);
                }
                for rel in below {
                    if !self
                        .targeted_path_allowed(root_index, Side::Local, &rel)
                        .await?
                    {
                        continue;
                    }
                    match self.sync_local_entry_guarded(root_index, &rel).await {
                        Ok(o) => outcome.merge(o),
                        Err(e) => {
                            tracing::error!(path = %rel, error = format!("{e:#}"), "targeted local sync failed")
                        }
                    }
                }
                return Ok(outcome);
            }
        }
        self.sync_local_entry(root_index, relative_path).await
    }

    /// Sync one local path without looking below it.
    async fn sync_local_entry(&self, root_index: i64, relative_path: &str) -> Result<SyncOutcome> {
        if !self
            .targeted_path_allowed(root_index, Side::Local, relative_path)
            .await?
            || !self.targeted_guard(root_index).await?
        {
            return Ok(SyncOutcome::default());
        }
        self.sync_local_entry_guarded(root_index, relative_path)
            .await
    }

    /// The gate of a targeted change: false when the root is suspended, gets
    /// suspended now, or waits for its local folder, and for an upload-only
    /// root that overlaps another one on Box or was not checked for that yet.
    async fn targeted_guard(&self, root_index: i64) -> Result<bool> {
        let root = &self.config.sync[root_index as usize];
        let base_path = &root.local_path;
        // --- Vanished-root safety gate: never propagate a targeted deletion
        // when the whole root has vanished. First rm -rf event trips + suspends;
        // subsequent events see the suspended flag and skip cheaply. ---
        let already_suspended = state::is_suspended(&self.pool, root_index).await?;
        if already_suspended {
            tracing::debug!(root_index, "root suspended — skipping targeted change");
            return Ok(false);
        }
        let RootFilter::Ready(local_filter) = self.root_filter(root_index, Side::Local).await?
        else {
            return Ok(false);
        };
        let has_content = root_has_content_at(base_path, &local_filter, self.charset()).await;
        let filter_folders = filter_folders_on_disk(base_path, &local_filter, self.charset()).await;
        let db_count = count_expecting_content(&self.pool, root_index, &filter_folders).await?;
        // A download would create the folder. The full pass creates it for a
        // root without any row only, and then does the first sync.
        if !has_content
            && db_count == 0
            && !tokio::fs::metadata(base_path)
                .await
                .is_ok_and(|m| m.is_dir())
            && state::has_rows(&self.pool, root_index).await?
        {
            tracing::debug!(
                root = %base_path.display(),
                "skipping targeted change: the local folder is missing"
            );
            return Ok(false);
        }
        match reconciler::evaluate_root_guard(db_count, false, has_content, root.direction()) {
            // Only the full pass warns: events would fill the log.
            reconciler::RootGuard::Ok => match self.overlapping_roots(root_index).await {
                Ok(others) if others.is_empty() => Ok(true),
                Ok(others) => {
                    tracing::debug!(
                        "skipping targeted change: {}",
                        self.describe_overlap(root_index, &others)
                    );
                    Ok(false)
                }
                Err(e) => {
                    tracing::debug!(
                        root = %base_path.display(),
                        error = format!("{e:#}"),
                        "skipping targeted change: cannot check for overlapping Box folders"
                    );
                    Ok(false)
                }
            },
            reconciler::RootGuard::Wait(reason) => {
                tracing::error!(
                    root = %base_path.display(),
                    reason = %reason,
                    "not syncing a single change: waiting for the local folder"
                );
                Ok(false)
            }
            reconciler::RootGuard::Suspend(reason) => {
                tracing::error!(
                    root = %base_path.display(),
                    tracked = db_count,
                    reason = %reason,
                    fix = %format!("{} resume", self.config.cli_prefix()),
                    "SUSPENDING sync root from targeted change: local folder vanished/empty. \
                     Run the fix command after restoring it."
                );
                state::suspend(&self.pool, root_index, &reason).await?;
                if !state::alert_written(&self.pool, root_index).await?
                    && self
                        .write_alert_files(root_index, db_count, &reason, &local_filter)
                        .await
                {
                    state::mark_alert_written(&self.pool, root_index).await?;
                }
                Ok(false)
            }
        }
    }

    /// Whether an event may run `action`, which was decided for the Box item
    /// `remote`.
    ///
    /// A Box call lies between the vanished-root gate and the look at the
    /// local path, so the root may have been unmounted in between: a Box
    /// delete needs the gate to pass once more.
    ///
    /// The tracked Box IDs date from the last sync, and a tracked folder may
    /// have been moved to another place on Box since. A local file sent or
    /// recorded there would leave the root, and the next full pass of a two-way
    /// root would delete it locally as "deleted on Box". An upload-only root
    /// would also trash a file added there as "new on Box". So Box is
    /// asked for the place first. When it is another one or the request fails,
    /// nothing changes and the next full pass, which lists the real tree,
    /// decides. An answer without a usable path stops an upload-only root only.
    async fn event_action_allowed(
        &self,
        root_index: i64,
        action: &SyncAction,
        remote: Option<&RemoteEntry>,
    ) -> Result<bool> {
        if let SyncAction::DeleteRemote { relative_path, .. } = action {
            if !self.targeted_guard(root_index).await? {
                return Ok(false);
            }
            // The gate also passes for an empty folder of a root that tracks
            // no more than the way to its filter file.
            let RootFilter::Ready(filter) = self.root_filter(root_index, Side::Local).await? else {
                return Ok(false);
            };
            let base_path = &self.config.sync[root_index as usize].local_path;
            if !root_has_content_at(base_path, &filter, self.charset()).await {
                tracing::info!(
                    path = %relative_path,
                    "kept on Box: the local folder is empty (file system not mounted?)"
                );
                return Ok(false);
            }
        }
        let upload_only = self.config.sync[root_index as usize].is_upload_only();
        let in_place = match action {
            // Tracks the item in the folder the DB names, or sends it there.
            SyncAction::Upload { relative_path, .. }
            | SyncAction::CreateRemoteDir { relative_path, .. } => {
                self.receivers_in_root(root_index, relative_path).await
            }
            SyncAction::RecordSynced { relative_path }
            | SyncAction::Conflict { relative_path, .. }
                if !upload_only =>
            {
                self.receivers_in_root(root_index, relative_path).await
            }
            _ if !upload_only => return Ok(true),
            SyncAction::DeleteRemote {
                relative_path,
                box_id,
                is_dir,
                ..
            } => self
                .box_item_place(root_index, relative_path, box_id, *is_dir)
                .await
                .map(|place| place == BoxItemPlace::AsTracked),
            SyncAction::UploadVersion {
                relative_path,
                file_id,
                ..
            } => self
                .box_item_place(root_index, relative_path, file_id, false)
                .await
                .map(|place| place == BoxItemPlace::AsTracked),
            // Records the Box ID and may set the time stamp on Box.
            SyncAction::RecordSynced { relative_path } => match remote {
                Some(r) => self
                    .box_item_place(root_index, relative_path, &r.box_id, r.is_dir)
                    .await
                    .map(|place| place == BoxItemPlace::AsTracked),
                None => Ok(true),
            },
            SyncAction::Download { .. }
            | SyncAction::DeleteLocal { .. }
            | SyncAction::CreateLocalDir { .. }
            | SyncAction::Conflict { .. }
            | SyncAction::RemoveDbEntry { .. }
            | SyncAction::TrashRemote { .. } => Ok(true),
        };
        let path = action_path(action).unwrap_or("");
        match in_place {
            Ok(true) => Ok(true),
            Ok(false) => {
                tracing::info!(
                    path = %path,
                    "nothing changed on Box: the item or its folder was moved or renamed there, \
                     the next full sync handles it"
                );
                Ok(false)
            }
            Err(e) => {
                tracing::warn!(
                    path = %path,
                    error = format!("{e:#}"),
                    "nothing changed on Box: cannot check where the item is, \
                     the next full sync handles it"
                );
                Ok(false)
            }
        }
    }

    /// Ask Box where an item is now: at `relative_path` below the Box folder of
    /// the root and in the folder tracked for it, or not. An error means that
    /// Box gave no usable answer.
    async fn box_item_place(
        &self,
        root_index: i64,
        relative_path: &str,
        box_id: &str,
        is_dir: bool,
    ) -> Result<BoxItemPlace> {
        let answer = if is_dir {
            self.client
                .get_folder_info(box_id)
                .await
                .map(|f| (f.name, f.item_status, f.parent, f.path_collection))
        } else {
            self.client
                .get_file(box_id)
                .await
                .map(|f| (f.name, f.item_status, f.parent, f.path_collection))
        };
        let (name, status, parent, path) = match answer {
            Ok(a) => a,
            Err(e) if classify_delete_error(&e) == DeleteFailure::NotFound => {
                return Ok(BoxItemPlace::Gone);
            }
            Err(e) => return Err(e),
        };
        if status.as_deref() == Some("trashed") {
            return Ok(BoxItemPlace::Gone);
        }
        let (Some(parent), Some(path)) = (parent, path) else {
            anyhow::bail!("Box did not tell where item {box_id} is");
        };
        let root_folder = &self.config.sync[root_index as usize].box_folder_id;
        let expected = self
            .resolve_parent_id_from_db(relative_path, root_index)
            .await?;
        let as_tracked = path_below_root(&path, root_folder, &name)?.as_deref()
            == Some(relative_path)
            && expected.is_some_and(|id| id == parent.id);
        Ok(if as_tracked {
            BoxItemPlace::AsTracked
        } else {
            BoxItemPlace::Elsewhere
        })
    }

    /// Whether the tracked Box folders that receive something when
    /// `relative_path` is sent are still at their tracked paths in the Box
    /// folder of the root: its parent, or for a parent not yet on Box the
    /// folder the missing ones are created in.
    ///
    /// In a two-way root only a clear answer counts as no: the folder is gone,
    /// in the trash or at another place. One that Box gives without a usable
    /// path is passed over, or new files would wait for the next full pass
    /// wherever Box does not show the folders above. An upload-only root needs
    /// the confirmation, so there it is an error or a no.
    async fn receivers_in_root(&self, root_index: i64, relative_path: &str) -> Result<bool> {
        let upload_only = self.config.sync[root_index as usize].is_upload_only();
        let root_folder = &self.config.sync[root_index as usize].box_folder_id;
        let mut last_tracked = (root_folder.clone(), "");
        let mut receivers = Vec::new();
        for (end, _) in relative_path.match_indices('/') {
            let folder_path = &relative_path[..end];
            let entry = state::get_by_path(&self.pool, root_index, folder_path).await?;
            match entry.and_then(|e| e.box_id) {
                Some(box_id) => last_tracked = (box_id, folder_path),
                None => receivers.push(last_tracked.clone()),
            }
        }
        receivers.push(last_tracked);
        receivers.dedup();
        for (folder_id, tracked_path) in receivers.iter().filter(|(id, _)| id != root_folder) {
            let folder = match self.client.get_folder_info(folder_id).await {
                Ok(folder) => folder,
                Err(e) if classify_delete_error(&e) == DeleteFailure::NotFound => return Ok(false),
                Err(e) => return Err(e),
            };
            if folder.item_status.as_deref() == Some("trashed") {
                return Ok(false);
            }
            let path = match &folder.path_collection {
                None => Err(anyhow::anyhow!(
                    "Box did not tell where folder {folder_id} is"
                )),
                Some(above) => match path_below_root(above, root_folder, &folder.name) {
                    Ok(None)
                        if !upload_only && above.entries.first().is_none_or(|f| f.id != "0") =>
                    {
                        Err(anyhow::anyhow!(
                            "Box gave only a part of the path of folder {folder_id}"
                        ))
                    }
                    path => path,
                },
            };
            let path = match path {
                Err(e) if !upload_only => {
                    tracing::debug!(
                        path = %relative_path,
                        error = format!("{e:#}"),
                        "place of the receiving folder not checked"
                    );
                    continue;
                }
                path => path?,
            };
            if path.as_deref() != Some(*tracked_path) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Sync one local path that passed the filter and the vanished-root gate.
    async fn sync_local_entry_guarded(
        &self,
        root_index: i64,
        relative_path: &str,
    ) -> Result<SyncOutcome> {
        let base_path = &self.config.sync[root_index as usize].local_path;
        tracing::info!(path = %relative_path, "targeted local sync");

        // 1. DB baseline
        let db_entry = state::get_by_path(&self.pool, root_index, relative_path).await?;

        // 2. Local state
        let local = self.stat_local_entry(root_index, relative_path).await?;

        // 3. Remote state
        let remote = if let Some(ref db) = db_entry
            && let Some(ref box_id) = db.box_id
        {
            if db.entry_type == "folder" {
                self.fetch_remote_folder_entry(box_id, relative_path)
                    .await?
            } else {
                self.fetch_remote_entry(box_id, relative_path).await?
            }
        } else {
            // New local file — check if it already exists on Box
            self.find_remote_entry(root_index, relative_path).await?
        };

        // 4. Reconcile
        let action = reconciler::reconcile_entry(
            relative_path,
            local.as_ref(),
            remote.as_ref(),
            db_entry.as_ref(),
            self.config.sync[root_index as usize].direction(),
        );

        let Some(action) = action else {
            tracing::debug!(path = %relative_path, "already in sync");
            return Ok(SyncOutcome::default());
        };

        tracing::debug!(path = %relative_path, action = ?action, "targeted action");
        if !self
            .event_action_allowed(root_index, &action, remote.as_ref())
            .await?
        {
            return Ok(SyncOutcome::default());
        }

        // 5. Execute
        self.execute_single_action(
            root_index,
            &action,
            base_path,
            remote.as_ref(),
            local.as_ref(),
        )
        .await
    }

    /// Sync a single remotely-changed file without walking the tree.
    pub async fn sync_remote_change(
        &self,
        root_index: i64,
        event: &RemoteEvent,
    ) -> Result<SyncOutcome> {
        let root = &self.config.sync[root_index as usize];
        let base_path = &root.local_path;

        // Vanished-root gate before any Box call or local write: with the
        // root unmounted every tracked entry reads as deleted locally.
        if !self.targeted_guard(root_index).await? {
            return Ok(SyncOutcome::default());
        }

        // 1. Determine relative_path
        let relative_path = if let Some(ref box_id) = event.box_id
            && let Some(db) = state::get_by_box_id(&self.pool, root_index, box_id).await?
        {
            db.relative_path.clone()
        } else {
            // Item not in DB — resolve from event metadata
            match self.resolve_relative_path(root_index, event).await {
                Some(p) => p,
                None => {
                    tracing::debug!(
                        event_type = %event.event_type,
                        box_id = ?event.box_id,
                        "cannot resolve path for remote event, skipping"
                    );
                    return Ok(SyncOutcome::default());
                }
            }
        };

        if !self
            .targeted_path_allowed(root_index, Side::Remote, &relative_path)
            .await?
        {
            return Ok(SyncOutcome::default());
        }

        tracing::info!(path = %relative_path, event_type = %event.event_type, "targeted remote sync");

        // 2. DB baseline (needed before remote lookup to pick the right API)
        let db_entry = state::get_by_path(&self.pool, root_index, &relative_path).await?;
        if is_stale_trash_event(root, event, db_entry.as_ref()) {
            tracing::debug!(
                path = %relative_path,
                box_id = ?event.box_id,
                "trash event of an older Box item, skipping"
            );
            return Ok(SyncOutcome::default());
        }

        // 3. Remote state
        let remote = if event.event_type == "ITEM_TRASH" {
            // We know it's gone — skip the API call
            None
        } else if let Some(ref box_id) = event.box_id {
            let is_folder = db_entry
                .as_ref()
                .is_some_and(|db| db.entry_type == "folder");
            if is_folder {
                self.fetch_remote_folder_entry(box_id, &relative_path)
                    .await?
            } else {
                self.fetch_remote_entry(box_id, &relative_path).await?
            }
        } else {
            None
        };

        // 4. Local state
        let local = self.stat_local_entry(root_index, &relative_path).await?;

        // 5. Reconcile
        let action = reconciler::reconcile_entry(
            &relative_path,
            local.as_ref(),
            remote.as_ref(),
            db_entry.as_ref(),
            self.config.sync[root_index as usize].direction(),
        );

        let Some(action) = action else {
            tracing::debug!(path = %relative_path, "already in sync");
            return Ok(SyncOutcome::default());
        };

        tracing::debug!(path = %relative_path, action = ?action, "targeted action");
        if !self
            .event_action_allowed(root_index, &action, remote.as_ref())
            .await?
        {
            return Ok(SyncOutcome::default());
        }

        // 6. Execute
        self.execute_single_action(
            root_index,
            &action,
            base_path,
            remote.as_ref(),
            local.as_ref(),
        )
        .await
    }

    /// Stat a single local file and build a `LocalEntry` (None if it doesn't exist).
    /// Returns Err when the path cannot be read (a SHA1 I/O error, or a stat
    /// error that does not say the path is absent), so the caller skips this
    /// sync attempt instead of treating it as a deletion.
    async fn stat_local_entry(
        &self,
        root_index: i64,
        relative_path: &str,
    ) -> Result<Option<LocalEntry>> {
        let root = &self.config.sync[root_index as usize];
        let full_path = sync_path::local_path(&root.local_path, relative_path, self.charset());
        let meta = match tokio::fs::symlink_metadata(&full_path).await {
            Ok(m) => m,
            Err(e) if means_absent(&e) => return Ok(None),
            Err(e) => {
                return Err(e).with_context(|| format!("Cannot stat {}", full_path.display()));
            }
        };

        if meta.is_symlink() {
            return Ok(None);
        }

        if meta.is_dir() {
            return Ok(Some(LocalEntry {
                relative_path: relative_path.to_string(),
                is_dir: true,
                sha1: None,
                size: 0,
                modified_at: String::new(),
                seen: None,
            }));
        }

        if meta.is_file() {
            // A change between the look above and this time is in the checksum.
            let seen = observed::Seen {
                ctime: observed::ctime(&meta),
                known_at: observed::known_since(chrono::Utc::now()),
                read: true,
            };
            let sha1 = Some(hash::compute_sha1(&full_path).await?);
            return Ok(Some(LocalEntry {
                relative_path: relative_path.to_string(),
                is_dir: false,
                sha1,
                size: meta.len(),
                modified_at: observed::mtime(&meta).to_rfc3339(),
                seen: Some(seen),
            }));
        }

        Ok(None)
    }

    /// Fetch remote file metadata from Box and wrap as RemoteEntry.
    /// Returns None on 404 / trashed items.
    async fn fetch_remote_entry(
        &self,
        box_id: &str,
        relative_path: &str,
    ) -> Result<Option<RemoteEntry>> {
        match self.client.get_file(box_id).await {
            Ok(f) => {
                if f.item_status.as_deref() == Some("trashed") {
                    return Ok(None);
                }
                Ok(Some(RemoteEntry {
                    relative_path: relative_path.to_string(),
                    is_dir: false,
                    box_id: f.id,
                    parent_id: f.parent.map(|p| p.id).unwrap_or_default(),
                    sha1: f.sha1,
                    etag: f.etag,
                    size: f.size,
                    modified_at: f.content_modified_at.or(f.modified_at),
                }))
            }
            Err(e) => {
                let msg = format!("{e:#}");
                if msg.contains("404") || msg.contains("not_found") {
                    Ok(None)
                } else {
                    Err(e)
                }
            }
        }
    }

    /// Fetch remote folder metadata from Box and wrap as RemoteEntry.
    /// Returns None on 404 / trashed items.
    async fn fetch_remote_folder_entry(
        &self,
        box_id: &str,
        relative_path: &str,
    ) -> Result<Option<RemoteEntry>> {
        match self.client.get_folder_info(box_id).await {
            Ok(f) => {
                if f.item_status.as_deref() == Some("trashed") {
                    return Ok(None);
                }
                Ok(Some(RemoteEntry {
                    relative_path: relative_path.to_string(),
                    is_dir: true,
                    box_id: f.id,
                    parent_id: f.parent.map(|p| p.id).unwrap_or_default(),
                    sha1: None,
                    etag: f.etag,
                    size: 0,
                    modified_at: None,
                }))
            }
            Err(e) => {
                let msg = format!("{e:#}");
                if msg.contains("404") || msg.contains("not_found") {
                    Ok(None)
                } else {
                    Err(e)
                }
            }
        }
    }

    /// For new local files not yet in DB: resolve parent folder's box_id,
    /// list its items, and search by name.
    async fn find_remote_entry(
        &self,
        root_index: i64,
        relative_path: &str,
    ) -> Result<Option<RemoteEntry>> {
        let file_name = relative_path.rsplit('/').next().unwrap_or(relative_path);
        let parent_box_id = self
            .resolve_parent_id_from_db(relative_path, root_index)
            .await?;

        let Some(parent_box_id) = parent_box_id else {
            return Ok(None);
        };

        let items = self.client.list_folder_items(&parent_box_id).await?;
        for item in &items {
            // A web link can have the name of a file, but has no content.
            if item.name == file_name && (item.is_file() || item.is_folder()) {
                return Ok(Some(RemoteEntry {
                    relative_path: relative_path.to_string(),
                    is_dir: item.is_folder(),
                    box_id: item.id.clone(),
                    parent_id: parent_box_id.clone(),
                    sha1: item.sha1.clone(),
                    etag: item.etag.clone(),
                    size: item.size.unwrap_or(0),
                    modified_at: item
                        .content_modified_at
                        .clone()
                        .or(item.modified_at.clone()),
                }));
            }
        }

        Ok(None)
    }

    /// Resolve parent box_id from DB or config (for targeted sync, no remote_by_path map).
    async fn resolve_parent_id_from_db(
        &self,
        relative_path: &str,
        root_index: i64,
    ) -> Result<Option<String>> {
        let parent_rel = match relative_path.rsplit_once('/') {
            Some((parent, _)) => parent,
            None => {
                return Ok(Some(
                    self.config.sync[root_index as usize].box_folder_id.clone(),
                ));
            }
        };

        if let Some(entry) = state::get_by_path(&self.pool, root_index, parent_rel).await?
            && let Some(box_id) = entry.box_id
        {
            return Ok(Some(box_id));
        }

        Ok(None)
    }

    /// Resolve a relative_path for a remote event whose item isn't in DB.
    async fn resolve_relative_path(&self, root_index: i64, event: &RemoteEvent) -> Option<String> {
        let name = event.name.as_deref()?;
        let parent_id = event.parent_id.as_deref()?;

        // Check if parent_id is the root folder
        let root_folder_id = &self.config.sync[root_index as usize].box_folder_id;
        if parent_id == root_folder_id {
            return Some(name.to_string());
        }

        // Look up parent in DB to get its relative_path
        if let Ok(Some(parent_entry)) = state::get_by_box_id_any_root(&self.pool, parent_id).await {
            return Some(format!("{}/{name}", parent_entry.relative_path));
        }

        None
    }

    /// Delete a local folder that was deleted on Box, without ever deleting
    /// anything boxyncd does not track.
    ///
    /// Walks the tracked entries below `rel`, deepest first: a file goes
    /// (to the trash when `remote_trash_path` is set) only if its content
    /// still equals the last synced state; a folder goes only if it is empty.
    /// Last, `rel` itself is removed if it is empty. A kept file keeps its DB
    /// entry; a kept folder loses it, as it no longer exists on Box, unless a
    /// synced file below it could not be deleted: then the folder stays
    /// tracked so the next sync retries the delete instead of creating the
    /// folder on Box again.
    async fn delete_local_dir(
        &self,
        root_index: i64,
        probe: &RootProbe<'_>,
        rel: &str,
    ) -> Result<()> {
        let trash_base = self.config.sync[root_index as usize].resolved_remote_trash_path();
        let entries = state::get_all_for_root(&self.pool, root_index).await?;
        let mut failed: Vec<String> = Vec::new();
        for entry in tracked_below(entries, rel) {
            // The row of the folder stays with it, as in a full pass: new files
            // in the folder wait until the link is gone.
            if let Ok(Some(item)) = self.replaced_item(root_index, &entry.relative_path).await {
                tracing::warn!(
                    path = %entry.relative_path,
                    "kept: {item} is a symbolic link or special file"
                );
                failed.push(entry.relative_path.clone());
                continue;
            }
            let result = if entry.entry_type == "folder" {
                let retry = failed_below(&failed, &entry.relative_path);
                self.remove_local_folder(
                    root_index,
                    probe,
                    &entry.relative_path,
                    Some(&entry),
                    retry,
                )
                .await
            } else {
                self.remove_local_file(probe, &entry, trash_base.as_deref())
                    .await
            };
            if let Err(e) = result {
                if e.is::<RootVanished>() {
                    return Err(e);
                }
                tracing::warn!(path = %entry.relative_path, error = format!("{e:#}"), "kept: could not delete locally");
                failed.push(entry.relative_path.clone());
            }
        }
        let folder = state::get_by_path(&self.pool, root_index, rel).await?;
        let retry = failed_below(&failed, rel);
        self.remove_local_folder(root_index, probe, rel, folder.as_ref(), retry)
            .await
    }

    /// Remove one local folder if it is empty. A missing or non-empty folder
    /// only loses its DB entry; with `retry` (a synced file below it could
    /// not be deleted) a non-empty folder keeps it.
    async fn remove_local_folder(
        &self,
        root_index: i64,
        probe: &RootProbe<'_>,
        rel: &str,
        entry: Option<&SyncEntry>,
        retry: bool,
    ) -> Result<()> {
        if let Some(link) = symlink_on_path(probe.base_path, folder_of(rel), self.charset()).await?
        {
            tracing::warn!(path = %rel, "folder kept: the folder {link} is a symbolic link");
            return Ok(());
        }
        let full_path = sync_path::local_path(probe.base_path, rel, self.charset());
        match tokio::fs::symlink_metadata(&full_path).await {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                probe.check_absent(&self.pool, root_index).await?;
                tracing::debug!(path = %rel, "already gone locally");
            }
            Err(e) => {
                return Err(e)
                    .with_context(|| format!("Failed to stat dir: {}", full_path.display()));
            }
            Ok(m) if !m.is_dir() => {
                tracing::info!(path = %rel, "folder kept: the path is no longer a folder");
                return Ok(());
            }
            Ok(_) => match tokio::fs::remove_dir(&full_path).await {
                Ok(()) => tracing::info!(path = %rel, "deleted local folder"),
                Err(e) if e.kind() == std::io::ErrorKind::DirectoryNotEmpty && retry => {
                    tracing::info!(path = %rel, "folder kept: a synced file in it could not be deleted");
                    return Ok(());
                }
                Err(e) if e.kind() == std::io::ErrorKind::DirectoryNotEmpty => {
                    // The folder is gone on Box, so it is no longer tracked:
                    // the next sync neither retries the delete nor uses its
                    // old Box ID. A changed file inside is uploaded into a
                    // new folder on Box; unsynced files alone do not bring it
                    // back there.
                    tracing::info!(path = %rel, "folder kept: it still holds files");
                }
                Err(e) => {
                    return Err(e)
                        .with_context(|| format!("Failed to remove dir: {}", full_path.display()));
                }
            },
        }
        if let Some(entry) = entry {
            state::delete_entry(&self.pool, entry.id).await?;
        }
        Ok(())
    }

    /// Delete (or move to the trash) one tracked local file, but only if its
    /// content still equals the last synced state.
    async fn remove_local_file(
        &self,
        probe: &RootProbe<'_>,
        entry: &SyncEntry,
        trash_base: Option<&Path>,
    ) -> Result<()> {
        let rel = &entry.relative_path;
        if let Some(link) = symlink_on_path(probe.base_path, folder_of(rel), self.charset()).await?
        {
            tracing::warn!(path = %rel, "file kept: the folder {link} is a symbolic link");
            return Ok(());
        }
        let full_path = sync_path::local_path(probe.base_path, rel, self.charset());
        let meta = match tokio::fs::symlink_metadata(&full_path).await {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                probe
                    .check_absent(&self.pool, entry.sync_root_index)
                    .await?;
                tracing::debug!(path = %rel, "already gone locally");
                return state::delete_entry(&self.pool, entry.id).await;
            }
            Err(e) => {
                return Err(e)
                    .with_context(|| format!("Failed to stat file: {}", full_path.display()));
            }
        };
        if !meta.is_file() {
            tracing::info!(path = %rel, "file kept: the path is no longer a regular file");
            return Ok(());
        }
        let sha1 = hash::compute_sha1(&full_path).await?;
        if entry.local_sha1.as_deref() != Some(sha1.as_str()) {
            tracing::info!(path = %rel, "file kept: it changed since the last sync");
            return Ok(());
        }
        match trash_base {
            Some(trash_base) => {
                let dest = trash::move_to_trash(trash_base, rel, &full_path).await?;
                state::mark_trashed(&self.pool, entry.id, &dest.to_string_lossy()).await
            }
            None => {
                tracing::info!(path = %rel, "deleting locally");
                tokio::fs::remove_file(&full_path)
                    .await
                    .with_context(|| format!("Failed to remove file: {}", full_path.display()))?;
                state::delete_entry(&self.pool, entry.id).await
            }
        }
    }

    /// Remove the DB entries of `relative_path` and of everything below it.
    /// Entries of files in the local trash stay: they time its cleanup.
    async fn forget_at_and_below(&self, root_index: i64, relative_path: &str) -> Result<()> {
        let at = state::get_by_path(&self.pool, root_index, relative_path).await?;
        let below = state::get_below(&self.pool, root_index, relative_path).await?;
        let ids: Vec<i64> = at.iter().chain(&below).map(|e| e.id).collect();
        state::delete_entries_by_id(&self.pool, &ids).await?;
        Ok(())
    }

    /// Delete the Box folder `path` that was deleted locally, without ever
    /// deleting anything boxyncd does not track.
    ///
    /// Walks the tracked entries below the folder, deepest first, and deletes
    /// each on its own: a file with its last synced etag, a folder only when
    /// empty. Entries that are back on the local disk are left alone. Last,
    /// the folder itself goes if it is empty. A file Box refuses to delete
    /// keeps its DB entry; an item already gone on Box loses it, and so does
    /// a folder kept because it still holds files.
    pub(crate) async fn delete_remote_dir(
        &self,
        root_index: i64,
        box_id: &str,
        path: &str,
    ) -> Result<SyncOutcome> {
        let mut outcome = SyncOutcome::default();
        let mut failed: Vec<String> = Vec::new();
        let folder = state::get_by_box_id(&self.pool, root_index, box_id).await?;
        if let Some(folder) = &folder {
            let base_path = &self.config.sync[root_index as usize].local_path;
            let entries = state::get_all_for_root(&self.pool, root_index).await?;
            for entry in tracked_below(entries, &folder.relative_path) {
                let retry = failed_below(&failed, &entry.relative_path);
                match self.delete_remote_entry(base_path, &entry, retry).await {
                    Ok(deleted) => outcome.modified_remote |= deleted,
                    Err(e) => {
                        tracing::warn!(path = %entry.relative_path, error = format!("{e:#}"), "kept: could not delete on Box");
                        failed.push(entry.relative_path.clone());
                    }
                }
            }
        }
        let retry = folder
            .as_ref()
            .is_some_and(|f| failed_below(&failed, &f.relative_path));

        tracing::info!(path = %path, box_id = %box_id, "deleting folder on Box");
        match self.client.delete_folder(box_id).await {
            Ok(()) => outcome.modified_remote = true,
            Err(e) => match classify_delete_error(&e) {
                DeleteFailure::NotFound => tracing::debug!(path = %path, "already gone on Box"),
                DeleteFailure::NotEmpty if retry => {
                    tracing::info!(path = %path, "folder kept on Box: a synced file in it could not be deleted");
                    return Ok(outcome);
                }
                DeleteFailure::NotEmpty => {
                    // No longer tracked: the next sync does not retry, and
                    // unsynced files alone do not bring the folder back locally.
                    tracing::info!(path = %path, "folder kept on Box: it still holds files");
                }
                // A folder delete carries no If-Match, so Box never answers
                // it with an etag mismatch.
                DeleteFailure::Modified | DeleteFailure::Other => return Err(e),
            },
        }
        if let Some(folder) = &folder {
            state::delete_entry(&self.pool, folder.id).await?;
        }
        Ok(outcome)
    }

    /// Delete one tracked item below a locally deleted folder on Box.
    /// Returns whether Box was changed. With `retry` (a synced file below a
    /// folder could not be deleted) a non-empty folder keeps its DB entry.
    /// In an upload-only root an item that was moved on Box stays there, and
    /// so does its DB entry, which the next full pass drops.
    async fn delete_remote_entry(
        &self,
        base_path: &Path,
        entry: &SyncEntry,
        retry: bool,
    ) -> Result<bool> {
        let rel = &entry.relative_path;
        if let Some(item) = self.replaced_item(entry.sync_root_index, rel).await? {
            tracing::warn!(
                path = %rel,
                "kept on Box: {item} is a symbolic link or special file locally"
            );
            return Ok(false);
        }
        let full_path = sync_path::local_path(base_path, rel, self.charset());
        match tokio::fs::symlink_metadata(&full_path).await {
            Ok(_) => {
                tracing::info!(path = %rel, "kept on Box: it exists locally");
                return Ok(false);
            }
            Err(e) if means_absent(&e) => {}
            Err(e) => {
                return Err(e).with_context(|| format!("Cannot stat {}", full_path.display()));
            }
        }
        let Some(box_id) = entry.box_id.as_deref() else {
            state::delete_entry(&self.pool, entry.id).await?;
            return Ok(false);
        };
        // The Box ID comes from the DB, so the item may have been moved to a
        // place outside the root since. A full pass gets here with such an
        // entry too, when an earlier Box call for it failed in that pass.
        if self.config.sync[entry.sync_root_index as usize].is_upload_only() {
            let is_dir = entry.entry_type == "folder";
            match self
                .box_item_place(entry.sync_root_index, rel, box_id, is_dir)
                .await?
            {
                BoxItemPlace::AsTracked => {}
                BoxItemPlace::Elsewhere => {
                    tracing::info!(path = %rel, "kept on Box: it was moved or renamed there");
                    return Ok(false);
                }
                BoxItemPlace::Gone => {
                    state::delete_entry(&self.pool, entry.id).await?;
                    return Ok(false);
                }
            }
        }
        let result = if entry.entry_type == "folder" {
            // No etag: Box only ever deletes an empty folder here, and a
            // folder's stored etag may be stale.
            self.client.delete_folder(box_id).await
        } else {
            tracing::info!(path = %rel, "deleting on Box");
            self.client
                .delete_file(box_id, entry.remote_etag.as_deref())
                .await
        };
        let deleted = match result {
            Ok(()) => true,
            Err(e) => match classify_delete_error(&e) {
                DeleteFailure::NotFound => false,
                DeleteFailure::NotEmpty if retry => {
                    tracing::info!(path = %rel, "folder kept on Box: a synced file in it could not be deleted");
                    return Ok(false);
                }
                DeleteFailure::NotEmpty => {
                    tracing::info!(path = %rel, "folder kept on Box: it still holds files");
                    false
                }
                DeleteFailure::Modified => {
                    tracing::info!(path = %rel, "kept on Box: it changed since the last sync");
                    return Ok(false);
                }
                DeleteFailure::Other => return Err(e),
            },
        };
        state::delete_entry(&self.pool, entry.id).await?;
        Ok(deleted)
    }

    /// Execute a single action for targeted sync (no full remote/local trees).
    async fn execute_single_action(
        &self,
        root_index: i64,
        action: &SyncAction,
        base_path: &Path,
        remote: Option<&RemoteEntry>,
        local: Option<&LocalEntry>,
    ) -> Result<SyncOutcome> {
        let RootFilter::Ready(filter) = self.root_filter(root_index, Side::Local).await? else {
            return Ok(SyncOutcome::default());
        };
        let mut leaving = HashSet::new();
        if let SyncAction::DeleteLocal { relative_path } = action {
            // The action deletes what is tracked below a folder as well.
            let below = state::get_below(&self.pool, root_index, relative_path).await?;
            leaving.extend(below.into_iter().map(|e| e.relative_path));
            leaving.insert(relative_path.clone());
        }
        let has_content = root_has_content_at(base_path, &filter, self.charset()).await;
        let filter_folders = filter_folders_on_disk(base_path, &filter, self.charset()).await;
        let tracked = count_expecting_content(&self.pool, root_index, &filter_folders).await?;
        let probe = RootProbe {
            base_path,
            filter: &filter,
            charset: self.charset(),
            expects_content: AtomicBool::new(has_content || tracked > 0),
            filter_folders,
            leaving,
        };
        if matches!(action, SyncAction::RemoveDbEntry { .. }) {
            // The item is gone on Box. Without its row the file would be
            // uploaded again once an unmounted share is back.
            probe.check_absent(&self.pool, root_index).await?;
        }
        let _permit = self.semaphore.acquire().await?;
        let mut outcome = SyncOutcome::default();

        // Build a minimal remote_by_path map for execute_action
        let remote_vec: Vec<RemoteEntry> = remote.cloned().into_iter().collect();
        let remote_by_path: std::collections::HashMap<&str, &RemoteEntry> = remote_vec
            .iter()
            .map(|e| (e.relative_path.as_str(), e))
            .collect();
        let local_vec: Vec<LocalEntry> = local.cloned().into_iter().collect();

        match self
            .execute_action(
                action,
                root_index,
                &probe,
                &remote_by_path,
                &local_vec,
                None,
            )
            .await
        {
            Ok(action_outcome) => outcome.merge(action_outcome),
            // Not an error of this item: its row stays as it is.
            Err(e) if e.is::<RootVanished>() => return Err(e),
            Err(e) => {
                tracing::error!(error = format!("{e:#}"), action = ?action, "targeted action failed");
                if let Some(path) = action_path(action)
                    && let Ok(Some(entry)) = state::get_by_path(&self.pool, root_index, path).await
                {
                    let _ = state::set_error(&self.pool, entry.id, &format!("{e:#}")).await;
                }
                return Err(e);
            }
        }

        Ok(outcome)
    }

    /// Best-effort: write the `00-BOXYNCD-ALERT.txt` breadcrumb into the local
    /// root (only if the root folder exists) and upload a copy to the Box
    /// folder root, so a user sees the alert whether they look at the
    /// filesystem or the Box UI.
    /// Returns true once the Box copy is in place; the caller then sets the
    /// `alert_written` flag so this runs once per trip.
    async fn write_alert_files(
        &self,
        root_index: i64,
        tracked_count: u64,
        reason: &str,
        local_filter: &PathFilter,
    ) -> bool {
        let root = &self.config.sync[root_index as usize];
        let base_path = &root.local_path;
        let now = chrono::Utc::now().to_rfc3339();
        let cli = self.config.cli_prefix();
        // An upload-only root never takes anything from Box. The option that
        // deletes the missing files on Box is left to the refusal of `resume`,
        // which names them: Box users read this file too.
        let how_to_fix = if root.is_upload_only() {
            format!(
                "\x20 Restore the folder so it contains ALL its files, then:\n\
                 \x20     {cli} resume\n\
                 \x20 (refused unless every file boxyncd tracks is present.)\n\n"
            )
        } else {
            format!(
                "\x20 A) Restore the folder so it contains ALL its files, then:\n\
                 \x20        {cli} resume\n\
                 \x20    (refused unless every file boxyncd tracks is present;\n\
                 \x20     a symbolic link in its place does not count.)\n\n\
                 \x20 B) If the local copy is gone or incomplete and you want Box\n\
                 \x20    to restore what's missing:\n\
                 \x20        {cli} resume --from-box\n\
                 \x20    (re-downloads missing files from Box, keeps any extra\n\
                 \x20     local files; refused if a present file has local edits.\n\
                 \x20     Remove a symbolic link in the place of a file or folder, or\n\
                 \x20     a folder in the place of a file, first.)\n\n\
                 Neither option deletes anything on Box.\n"
            )
        };
        let body = format!(
            "============================================================\n\
             \x20 BOXYNCD SAFETY ALERT — SYNC PAUSED FOR THIS FOLDER\n\
             ============================================================\n\
             boxyncd found the local sync folder\n\n\
             \x20   {path}\n\n\
             missing or empty, though it should hold {count} entries tracked\n\
             on Box.com. To protect your data, syncing for THIS folder is\n\
             PAUSED, so no further deletions will be sent to Box.\n\n\
             LIKELY CAUSE\n\
             \x20 * the folder was deleted / moved / renamed, or\n\
             \x20 * a disk or network mount is not mounted.\n\n\
             HOW TO FIX\n\
             {how_to_fix}\
             Reason: {reason}\n\
             Paused at {now}.\n\
             ============================================================\n",
            path = base_path.display(),
            count = tracked_count,
            reason = reason,
            now = now,
        );

        write_local_alert(base_path, &body, local_filter, self.charset()).await;

        // Box copy (best-effort), uploaded from memory so it does not depend
        // on the local copy.
        match self
            .client
            .upload_bytes(
                body.into_bytes(),
                &root.box_folder_id,
                reconciler::ALERT_FILENAME,
                None,
            )
            .await
        {
            Ok(_) => {
                tracing::info!("uploaded alert breadcrumb to Box");
                true
            }
            Err(e) => {
                // A copy left by an earlier attempt counts as written.
                let on_box = self
                    .client
                    .list_folder_items(&root.box_folder_id)
                    .await
                    .is_ok_and(|items| {
                        items.iter().any(|it| it.name == reconciler::ALERT_FILENAME)
                    });
                if !on_box {
                    tracing::warn!(error = %e, "could not upload alert file to Box, will retry");
                }
                on_box
            }
        }
    }

    /// Best-effort removal of the alert breadcrumb from the Box folder root.
    async fn delete_box_alert(&self, root_index: i64) {
        let root = &self.config.sync[root_index as usize];
        match self.client.list_folder_items(&root.box_folder_id).await {
            Ok(items) => {
                for it in items {
                    if it.name == reconciler::ALERT_FILENAME
                        && let Err(e) = self.client.delete_file(&it.id, None).await
                    {
                        tracing::warn!(error = %e, "could not delete Box alert file");
                    }
                }
            }
            Err(e) => tracing::warn!(error = %e, "could not list Box folder to remove alert"),
        }
    }

    /// Mode A resume: require the local folder to contain every tracked entry.
    /// On success, delete both alert files and clear suspension.
    pub async fn resume_root(&self, root_index: i64) -> Result<ResumeOutcome> {
        let root = &self.config.sync[root_index as usize];
        let base_path = &root.local_path;
        let entries = state::get_all_for_root(&self.pool, root_index).await?;
        let missing = paths_without_local_item(base_path, &entries, self.charset())
            .await
            .map_err(|(path, e)| anyhow::anyhow!("cannot tell whether {path} is missing: {e}"))?;
        if !missing.is_empty() {
            return Ok(ResumeOutcome::RefusedMissing(missing));
        }
        self.release_root(root_index).await?;
        Ok(ResumeOutcome::Resumed)
    }

    /// Delete both alert files of a root and clear its suspension. The next
    /// full pass runs with all its checks.
    pub async fn release_root(&self, root_index: i64) -> Result<()> {
        let root = &self.config.sync[root_index as usize];
        let local_alert = root.local_path.join(reconciler::ALERT_FILENAME);
        let _ = tokio::fs::remove_file(&local_alert).await;
        self.delete_box_alert(root_index).await;
        state::clear_suspension(&self.pool, root_index).await
    }

    /// Check whether the tracked paths that are missing from a suspended
    /// upload-only root can be accepted as deleted. Changes nothing: once the
    /// caller releases the root, the next full pass deletes them on Box.
    pub async fn check_missing(&self, root_index: i64) -> Result<MissingCheck> {
        let root = &self.config.sync[root_index as usize];
        let entries = state::get_all_for_root(&self.pool, root_index).await?;
        if !root.is_upload_only() {
            return Ok(MissingCheck::TwoWay);
        }
        if !state::is_suspended(&self.pool, root_index).await? {
            return Ok(MissingCheck::NotSuspended);
        }
        let RootFilter::Ready(filter) = self.root_filter(root_index, Side::Local).await? else {
            return Ok(MissingCheck::FilterWaiting);
        };

        let missing =
            match paths_without_local_item(&root.local_path, &entries, self.charset()).await {
                Ok(missing) => missing,
                Err((path, e)) => return Ok(MissingCheck::Unreadable(path, e.to_string())),
            };

        // After the look at the files: a share unmounted meanwhile shows here.
        let has_content = root_has_content_at(&root.local_path, &filter, self.charset()).await;
        let filter_folders =
            filter_folders_on_disk(&root.local_path, &filter, self.charset()).await;
        let tracked = entries
            .iter()
            .filter(|e| row_expects_content(e, &filter_folders))
            .count() as u64;
        Ok(
            match reconciler::evaluate_root_guard(tracked, false, has_content, root.direction()) {
                reconciler::RootGuard::Ok => MissingCheck::Acceptable(missing),
                reconciler::RootGuard::Wait(reason) | reconciler::RootGuard::Suspend(reason) => {
                    MissingCheck::NoContent(reason)
                }
            },
        )
    }

    /// Mode B resume: re-download from Box. Refuses an upload-only root, which
    /// never takes anything from Box, and refuses if any present tracked file
    /// has local edits. Otherwise deletes alert files, resets the baseline
    /// (sync_entries + stream_position), clears suspension, and re-syncs — which
    /// (with an empty baseline) can only Download/Upload, never DeleteRemote.
    pub async fn resume_root_from_box(&self, root_index: i64) -> Result<ResumeReport> {
        let root = &self.config.sync[root_index as usize];
        let base_path = &root.local_path;
        if root.is_upload_only() {
            return Ok(ResumeReport::RefusedUploadOnly);
        }
        let entries = state::get_all_for_root(&self.pool, root_index).await?;

        let modified = locally_modified_files(base_path, &entries, self.charset()).await;
        if !modified.is_empty() {
            return Ok(ResumeReport::RefusedModified(modified));
        }

        // Delete the Box alert first so it is not pulled back down as content.
        self.delete_box_alert(root_index).await;
        let local_alert = base_path.join(reconciler::ALERT_FILENAME);
        let _ = tokio::fs::remove_file(&local_alert).await;

        // Reset the baseline: drop tracked entries + stream position for this root.
        sqlx::query("DELETE FROM sync_entries WHERE sync_root_index = ?")
            .bind(root_index)
            .execute(&self.pool)
            .await
            .context("Failed to reset sync_entries for --from-box")?;
        sqlx::query("DELETE FROM stream_positions WHERE sync_root_index = ?")
            .bind(root_index)
            .execute(&self.pool)
            .await
            .context("Failed to reset stream_position for --from-box")?;

        // Clear suspension; the next sync sees db_count == 0 (initial pull).
        state::clear_suspension(&self.pool, root_index).await?;
        Ok(ResumeReport::Resumed)
    }

    /// A full pass of a single root by index (used after a resume and after
    /// a filter confirmation).
    pub async fn sync_one_root(&self, root_index: i64) -> Result<SyncOutcome> {
        self.forget_overlaps();
        self.sync_root(root_index).await
    }
}

/// The checksum in the DB row of a file that did not change since the last sync
/// ([`unchanged_since_sync`]). It avoids reading the file, and with it the
/// inotify noise from the atime update. `look` is a time before `meta` was read.
fn cached_sha1(
    meta: &std::fs::Metadata,
    look: chrono::DateTime<chrono::Utc>,
    relative: &str,
    db_by_path: &std::collections::HashMap<&str, &SyncEntry>,
) -> Option<(Option<String>, observed::Seen)> {
    let entry = db_by_path
        .get(relative)
        .filter(|entry| unchanged_since_sync(meta, entry))?;
    tracing::trace!(path = %relative, "ctime unchanged, reusing cached SHA1");
    let ctime = observed::ctime(meta);
    let seen = observed::Seen {
        ctime,
        // The row held the content at `look`, and the content with this ctime.
        known_at: observed::known_since(look).max(ctime),
        read: false,
    };
    Some((entry.local_sha1.clone(), seen))
}

/// Box folders created in a full pass: their IDs by relative path.
type CreatedFolders = std::collections::HashMap<String, String>;

/// Where a Box item is now, compared with where it is tracked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BoxItemPlace {
    /// In the Box folder of the root, in the folder tracked for its path,
    /// with the name it has there.
    AsTracked,
    Elsewhere,
    /// Deleted or in the Box trash.
    Gone,
}

/// Why Box refused a delete, read from the error text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeleteFailure {
    /// The folder still holds items (`folder_not_empty`).
    NotEmpty,
    /// The item is already gone on Box.
    NotFound,
    /// The item changed on Box since the last sync (etag mismatch).
    Modified,
    Other,
}

pub(crate) fn classify_delete_error(e: &anyhow::Error) -> DeleteFailure {
    let msg = format!("{e:#}");
    if msg.contains("folder_not_empty") {
        DeleteFailure::NotEmpty
    } else if msg.contains("error 404") || msg.contains("error (404") || msg.contains("not_found") {
        // Match the status in Box's error text, not any "404" (an item ID in
        // the context message may contain those digits).
        DeleteFailure::NotFound
    } else if msg.contains("etag mismatch") {
        DeleteFailure::Modified
    } else {
        DeleteFailure::Other
    }
}

/// Whether one of the `failed` paths lies below folder `rel`.
fn failed_below(failed: &[String], rel: &str) -> bool {
    failed.iter().any(|p| {
        p.strip_prefix(rel)
            .is_some_and(|rest| rest.starts_with('/'))
    })
}

/// Whether, in an upload-only root, a trash event is about another Box item
/// than the one tracked at its path. Such an event is often the echo of
/// boxyncd's own delete; taking the tracked item for gone would upload the
/// file over it.
fn is_stale_trash_event(root: &SyncRoot, event: &RemoteEvent, tracked: Option<&SyncEntry>) -> bool {
    root.is_upload_only()
        && event.event_type == "ITEM_TRASH"
        && matches!(
            (event.box_id.as_deref(), tracked.and_then(|t| t.box_id.as_deref())),
            (Some(trashed), Some(current)) if trashed != current
        )
}

/// The path below the Box folder `root_folder` of an item with this name in the
/// folders `above`, or `None` when the item is not in that folder. It is built
/// from the Box names as they are, like the paths of the tree walk, so it
/// differs from the tracked path once the item or a folder above it was renamed
/// or moved. Fails when Box left out the name of a folder.
fn path_below_root(
    above: &crate::box_api::types::PathCollection,
    root_folder: &str,
    name: &str,
) -> Result<Option<String>> {
    let Some(root_at) = above.entries.iter().position(|f| f.id == root_folder) else {
        return Ok(None);
    };
    let mut path = String::new();
    for folder in &above.entries[root_at + 1..] {
        let Some(folder_name) = &folder.name else {
            anyhow::bail!("Box did not tell the name of folder {}", folder.id);
        };
        path.push_str(folder_name);
        path.push('/');
    }
    path.push_str(name);
    Ok(Some(path))
}

/// A time in the form every Box call gets it: RFC 3339, UTC, whole seconds. The
/// Box API reference allows milliseconds in some fields only and does not say
/// that `content_modified_at` is one of them.
fn whole_seconds(time: &chrono::DateTime<chrono::FixedOffset>) -> String {
    time.to_utc()
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// The entries strictly below folder `rel`, deepest first.
fn tracked_below(entries: Vec<SyncEntry>, rel: &str) -> Vec<SyncEntry> {
    let prefix = format!("{rel}/");
    let mut below: Vec<SyncEntry> = entries
        .into_iter()
        .filter(|e| e.relative_path.starts_with(&prefix))
        .collect();
    let depth = |e: &SyncEntry| e.relative_path.matches('/').count();
    below.sort_by(|a, b| {
        depth(b)
            .cmp(&depth(a))
            .then_with(|| a.relative_path.cmp(&b.relative_path))
    });
    below
}

/// Drop the actions that would delete or overwrite something at an unreadable
/// local path, on either side, and log each such path.
fn leave_unreadable_alone(
    root: &SyncRoot,
    actions: Vec<SyncAction>,
    unreadable: &HashSet<String>,
    db_entries: &[SyncEntry],
) -> Vec<SyncAction> {
    for path in unreadable {
        tracing::warn!(
            root = %root.local_path.display(),
            path = %path,
            "cannot read the local path, it and its copy on Box are left as they are"
        );
    }
    reconciler::keep_unreadable(actions, unreadable, db_entries)
}

/// Drop the actions that would write behind a symbolic link in the place of a
/// folder, and log each such link once. Returns the links as well. A path that
/// cannot be checked keeps its action: the check before the write reports it.
async fn leave_links_alone(
    root: &SyncRoot,
    actions: Vec<SyncAction>,
    charset: sync_path::LegacyCharset,
) -> (Vec<SyncAction>, Vec<String>) {
    let mut left = Vec::new();
    let mut links = std::collections::BTreeSet::new();
    let mut checked: std::collections::HashMap<String, Option<String>> = Default::default();
    for action in actions {
        // No catch-all arm: a new action must be decided here.
        let folder = match &action {
            SyncAction::CreateLocalDir { relative_path } => relative_path,
            SyncAction::Download { relative_path, .. }
            | SyncAction::Conflict { relative_path, .. } => folder_of(relative_path),
            // The walk found the local item, so no link was above it.
            SyncAction::DeleteLocal { .. }
            | SyncAction::Upload { .. }
            | SyncAction::UploadVersion { .. }
            | SyncAction::CreateRemoteDir { .. }
            | SyncAction::RecordSynced { .. }
            // These write nothing locally.
            | SyncAction::DeleteRemote { .. }
            | SyncAction::TrashRemote { .. }
            | SyncAction::RemoveDbEntry { .. } => {
                left.push(action);
                continue;
            }
        };
        let link = match checked.get(folder) {
            Some(link) => link.clone(),
            None => {
                let link = symlink_on_path(&root.local_path, folder, charset)
                    .await
                    .unwrap_or_default();
                checked.insert(folder.to_string(), link.clone());
                link
            }
        };
        match link {
            Some(link) => {
                links.insert(link);
            }
            None => left.push(action),
        }
    }
    for link in &links {
        tracing::warn!(
            root = %root.local_path.display(),
            path = %link,
            "nothing is downloaded into this folder: it is a symbolic link"
        );
    }
    (left, links.into_iter().collect())
}

/// Extract the relative path from a SyncAction, if applicable.
fn action_path(action: &SyncAction) -> Option<&str> {
    match action {
        SyncAction::Upload { relative_path, .. }
        | SyncAction::UploadVersion { relative_path, .. }
        | SyncAction::Download { relative_path, .. }
        | SyncAction::DeleteLocal { relative_path }
        | SyncAction::CreateLocalDir { relative_path }
        | SyncAction::CreateRemoteDir { relative_path, .. }
        | SyncAction::Conflict { relative_path, .. }
        | SyncAction::DeleteRemote { relative_path, .. }
        | SyncAction::TrashRemote { relative_path, .. }
        | SyncAction::RecordSynced { relative_path } => Some(relative_path),
        SyncAction::RemoveDbEntry { .. } => None,
    }
}

/// Write the alert breadcrumb into `base_path` only if that folder exists and
/// holds content other than boxyncd's own control files. Never creates it:
/// on an illumos host (2026-12-05) the ZFS dataset holding the root was not mounted,
/// and creating the root on the bare mount point made it non-empty, so
/// `zfs mount` of the real dataset failed. An existing but empty mount
/// point is just as unmounted, so the same holds for it. Returns true if
/// written.
async fn write_local_alert(
    base_path: &Path,
    body: &str,
    filter: &PathFilter,
    charset: sync_path::LegacyCharset,
) -> bool {
    let is_dir = tokio::fs::metadata(base_path)
        .await
        .is_ok_and(|m| m.is_dir());
    if !is_dir {
        tracing::warn!(
            root = %base_path.display(),
            "sync root folder is missing; not creating it, alert goes to the log and Box only"
        );
        return false;
    }
    if !root_has_content_at(base_path, filter, charset).await {
        tracing::warn!(
            root = %base_path.display(),
            "sync root folder holds no content; not writing the alert into it, alert goes to the log and Box only"
        );
        return false;
    }
    let local_alert = base_path.join(reconciler::ALERT_FILENAME);
    match tokio::fs::write(&local_alert, body.as_bytes()).await {
        Ok(()) => true,
        Err(e) => {
            tracing::warn!(error = %e, path = %local_alert.display(), "could not write local alert file");
            false
        }
    }
}

/// Whether the local walk takes an entry of this type: true for a folder,
/// false for a regular file. `None` for anything else, which never syncs, and
/// for a type that cannot be read. Such an entry is no sign of a mounted file
/// system: without other content the root is suspended and nothing is deleted.
/// Taken as content, it would let every path that is absent next to it be
/// deleted on Box.
fn walked_kind(kind: std::io::Result<std::fs::FileType>) -> Option<bool> {
    let kind = kind.ok()?;
    (kind.is_dir() || kind.is_file()).then_some(kind.is_dir())
}

/// Whether `rel` and all folders above it, up to `base_path`, are folders on
/// the disk and no links to one. False also when that cannot be told.
async fn is_real_folder(base_path: &Path, rel: &str, charset: sync_path::LegacyCharset) -> bool {
    let above = rel.match_indices('/').map(|(end, _)| &rel[..end]);
    for folder in above.chain([rel]) {
        let full = sync_path::local_path(base_path, folder, charset);
        if !tokio::fs::symlink_metadata(&full)
            .await
            .is_ok_and(|m| m.is_dir())
        {
            return false;
        }
    }
    true
}

/// The folder that holds `rel`, "" for the root.
fn folder_of(rel: &str) -> &str {
    rel.rsplit_once('/').map_or("", |(folder, _)| folder)
}

/// The first symbolic link among `folder` and the folders above it, up to
/// `base_path`, which may be a link itself. What is behind one is not part of
/// the root: the walk does not see it. Fails when that cannot be told.
async fn symlink_on_path(
    base_path: &Path,
    folder: &str,
    charset: sync_path::LegacyCharset,
) -> Result<Option<String>> {
    if folder.is_empty() {
        return Ok(None);
    }
    let above = folder.match_indices('/').map(|(end, _)| &folder[..end]);
    for path in above.chain([folder]) {
        let full = sync_path::local_path(base_path, path, charset);
        match tokio::fs::symlink_metadata(&full).await {
            Ok(meta) if meta.is_symlink() => return Ok(Some(path.to_string())),
            Ok(_) => {}
            Err(e) if means_absent(&e) => return Ok(None),
            Err(e) => {
                return Err(e).with_context(|| format!("Cannot stat {}", full.display()));
            }
        }
    }
    Ok(None)
}

/// The first path among `rel` and the folders above it where neither a folder
/// nor a regular file is, but something that never syncs: a symbolic link or a
/// special file. Fails when that cannot be told.
async fn unsynced_on_path(
    base_path: &Path,
    rel: &str,
    charset: sync_path::LegacyCharset,
) -> Result<Option<String>> {
    let above = rel.match_indices('/').map(|(end, _)| &rel[..end]);
    for path in above.chain([rel]) {
        let full = sync_path::local_path(base_path, path, charset);
        match tokio::fs::symlink_metadata(&full).await {
            Ok(meta) if meta.is_dir() => {}
            Ok(meta) if meta.is_file() => return Ok(None),
            Ok(_) => return Ok(Some(path.to_string())),
            Err(e) if means_absent(&e) => return Ok(None),
            Err(e) => {
                return Err(e).with_context(|| format!("Cannot stat {}", full.display()));
            }
        }
    }
    Ok(None)
}

/// To be called directly before a local write in `folder`: an error when it is
/// or lies behind a symbolic link. The file would land outside the root, and
/// its row would make the next pass delete it on Box.
async fn refuse_symlink(
    base_path: &Path,
    folder: &str,
    charset: sync_path::LegacyCharset,
) -> Result<()> {
    if let Some(link) = symlink_on_path(base_path, folder, charset).await? {
        anyhow::bail!("nothing changed locally: the folder {link} is a symbolic link");
    }
    Ok(())
}

/// Shallow check: does one of the filter's probe folders under `base_path`
/// hold at least one folder or regular file the filter allows? Links and
/// special files do not count, as the local walk skips them. A pass-through
/// folder counts: the probe asks whether the shared folder is there, not whether a file is. A
/// folder on the way to the filter file that holds only control files does
/// not count; only such folders are walked. Missing/unreadable dirs count as
/// empty. Otherwise non-recursive so it is cheap to call on every watcher event.
async fn root_has_content_at(
    base_path: &Path,
    filter: &PathFilter,
    charset: sync_path::LegacyCharset,
) -> bool {
    let mut probes = filter.probe_dirs();
    if probes.is_empty() {
        probes.push(String::new());
    }
    for dir in probes {
        if !dir.is_empty() && !is_real_folder(base_path, &dir, charset).await {
            continue;
        }
        let full = sync_path::local_path(base_path, &dir, charset);
        let Ok(mut rd) = tokio::fs::read_dir(&full).await else {
            continue; // missing or unreadable
        };
        while let Ok(Some(entry)) = rd.next_entry().await {
            let (name, _) = sync_path::name_to_key(&entry.file_name(), charset);
            let rel = if dir.is_empty() {
                name
            } else {
                format!("{dir}/{name}")
            };
            let Some(is_dir) = walked_kind(entry.file_type().await) else {
                continue;
            };
            if !filter.allows(&rel, is_dir) {
                continue;
            }
            // A folder boxyncd made for its filter file is no sign of a
            // mounted file system.
            if is_dir
                && filter.leads_to_control_file(&rel)
                && control_only_folder(base_path, &rel, filter, charset).await
            {
                continue;
            }
            return true;
        }
    }
    false
}

/// Whether local folder `rel` holds nothing boxyncd syncs, only control
/// files (the filter file, its report, an alert file) and folders on the way
/// to them, and holds a control file or is on the way to the filter file.
/// Stops at the first entry the filter syncs. An unreadable folder does not
/// count as control-only.
pub(crate) async fn control_only_folder(
    base_path: &Path,
    rel: &str,
    filter: &PathFilter,
    charset: sync_path::LegacyCharset,
) -> bool {
    let mut has_control = filter.leads_to_control_file(rel);
    let mut stack = vec![sync_path::local_path(base_path, rel, charset)];
    while let Some(dir) = stack.pop() {
        let Ok(mut rd) = tokio::fs::read_dir(&dir).await else {
            return false;
        };
        loop {
            let entry = match rd.next_entry().await {
                Ok(Some(entry)) => entry,
                Ok(None) => break,
                Err(_) => return false,
            };
            let path = entry.path();
            let kind = tokio::fs::symlink_metadata(&path).await;
            let Some(is_dir) = walked_kind(kind.map(|m| m.file_type())) else {
                continue;
            };
            let Ok(child) = sync_path::relative_path(base_path, &path, charset) else {
                return false;
            };
            if filter.is_control_file(&child) {
                has_control = true;
                continue;
            }
            match filter.verdict(&child, is_dir) {
                // A folder on the way to the filter file is judged by its content.
                Verdict::Sync if is_dir && filter.leads_to_control_file(&child) => stack.push(path),
                Verdict::Sync => return false,
                Verdict::PassThrough => stack.push(path),
                Verdict::Skip => {}
            }
        }
    }
    has_control
}

/// Tracked paths whose item the local walk would not find. The next full pass
/// deletes them on Box, except for a link in a two-way root, where they do not
/// sync until it is gone. The walk does not follow symbolic links: when
/// folder "d" was replaced by a link, "d/a.txt" can still be opened, but counts
/// as missing here. So does a path that holds a folder instead of the tracked
/// file, or the other way round.
///
/// Fails with the path and the error when that cannot be told for one of them.
async fn paths_without_local_item(
    base_path: &Path,
    entries: &[SyncEntry],
    charset: sync_path::LegacyCharset,
) -> std::result::Result<Vec<String>, (String, std::io::Error)> {
    let mut missing = Vec::new();
    for entry in entries {
        let rel = &entry.relative_path;
        let folders = rel.match_indices('/').map(|(end, _)| (&rel[..end], true));
        let item = (rel.as_str(), entry.entry_type == "folder");
        for (path, is_dir) in folders.chain([item]) {
            let full = sync_path::local_path(base_path, path, charset);
            let found = match tokio::fs::symlink_metadata(&full).await {
                Ok(meta) if is_dir => meta.is_dir(),
                Ok(meta) => meta.is_file(),
                Err(e) if means_absent(&e) => false,
                Err(e) => return Err((rel.clone(), e)),
            };
            if !found {
                missing.push(rel.clone());
                break;
            }
        }
    }
    missing.sort();
    Ok(missing)
}

/// Tracked FILES that exist locally but whose content differs from the baseline
/// `local_sha1`. Missing files and folders are ignored.
async fn locally_modified_files(
    base_path: &Path,
    entries: &[SyncEntry],
    charset: sync_path::LegacyCharset,
) -> Vec<String> {
    let mut modified = Vec::new();
    for e in entries {
        if e.entry_type != "file" {
            continue;
        }
        let Some(baseline) = e.local_sha1.as_deref() else {
            continue;
        };
        let p = sync_path::local_path(base_path, &e.relative_path, charset);
        if tokio::fs::symlink_metadata(&p).await.is_err() {
            continue; // missing => not a modification (will be re-pulled)
        }
        match crate::util::hash::compute_sha1(&p).await {
            Ok(sha) if sha != baseline => modified.push(e.relative_path.clone()),
            Ok(_) => {}
            // Present but unreadable: treat as modified so `--from-box` refuses
            // rather than silently overwriting a file we couldn't verify.
            Err(_) => modified.push(e.relative_path.clone()),
        }
    }
    modified.sort();
    modified
}

/// Folders (relative paths, "" for the root) in which a tree walk skipped
/// something boxyncd does not sync.
pub(crate) type UnsyncedDirs = std::collections::HashSet<String>;

/// What a walk of the local tree found.
#[derive(Default)]
pub(crate) struct LocalWalk {
    pub(crate) entries: Vec<LocalEntry>,
    unsynced: UnsyncedDirs,
    /// Paths that exist but could not be read.
    unreadable: HashSet<String>,
    /// Paths of symbolic links and special files.
    not_followed: HashSet<String>,
}

impl LocalWalk {
    /// The paths of a two-way root where a symbolic link or a special file is
    /// in the place of something tracked. The item is not there, but nobody
    /// deleted it either, so nothing may change at and below such a path. A
    /// path that `filter` leaves out no longer syncs and is not among them. An
    /// upload-only root has none: Box follows the disk there.
    fn replaced_items(
        &self,
        root: &SyncRoot,
        filter: &PathFilter,
        db_entries: &[SyncEntry],
    ) -> HashSet<String> {
        if root.is_upload_only() || self.not_followed.is_empty() {
            return HashSet::new();
        }
        // Whether it is a folder, by path. A kept file can have a row while
        // its folder has none.
        let mut tracked: std::collections::HashMap<&str, bool> = Default::default();
        for entry in db_entries {
            let rel = entry.relative_path.as_str();
            tracked.insert(rel, entry.entry_type == "folder");
            for (end, _) in rel.match_indices('/') {
                tracked.entry(&rel[..end]).or_insert(true);
            }
        }
        self.not_followed
            .iter()
            .filter(|path| {
                tracked
                    .get(path.as_str())
                    .is_some_and(|is_dir| filter.allows(path, *is_dir))
            })
            .cloned()
            .collect()
    }
}

/// The folders on the way to the filter file that are on the disk now, as real
/// folders. One that cannot be checked is left out, so that its row keeps an
/// empty root suspended.
///
/// To be asked after [`root_has_content_at`]: with the folder unmounted before
/// that, both answers then agree that nothing is there.
pub(crate) async fn filter_folders_on_disk(
    base_path: &Path,
    filter: &PathFilter,
    charset: sync_path::LegacyCharset,
) -> HashSet<String> {
    let mut found = HashSet::new();
    for folder in filter.control_folders() {
        if is_real_folder(base_path, folder, charset).await {
            found.insert(folder.to_string());
        }
    }
    found
}

/// Whether a row shows that its root had content, which must still be there.
/// Not so the row of a folder in `filter_folders`
/// ([`filter_folders_on_disk`]): with control files only it is no content on
/// the disk either ([`root_has_content_at`]). While that folder is missing, its
/// row counts, as the file system of the root may not be mounted.
fn row_expects_content(row: &SyncEntry, filter_folders: &HashSet<String>) -> bool {
    row.entry_type != "folder" || !filter_folders.contains(&row.relative_path)
}

/// How many rows of a root expect content. Every check for a vanished root
/// takes the number from here or asks [`row_expects_content`].
async fn count_expecting_content(
    pool: &SqlitePool,
    root_index: i64,
    filter_folders: &HashSet<String>,
) -> Result<u64> {
    let mut count = state::count_for_root(pool, root_index).await?;
    for folder in filter_folders {
        if let Some(row) = state::get_by_path(pool, root_index, folder).await?
            && !row_expects_content(&row, filter_folders)
        {
            count = count.saturating_sub(1);
        }
    }
    Ok(count)
}

/// Whether the walk of a root may lead to Box deletes: it found something, and
/// the folder still has content (`has_content`, probed after the walk). The
/// first catches an unmount before the walk, the second one during it.
fn walk_is_trusted(walk: &LocalWalk, has_content: bool) -> bool {
    has_content && !(walk.entries.is_empty() && walk.unreadable.is_empty())
}

/// The look at the folder of a root directly before something new is written
/// into it, or before the row of a path missing there is dropped. A file in
/// the empty mount point of an unmounted share would make the root look
/// mounted, and the next pass would delete on Box all the others it tracks.
struct RootProbe<'a> {
    base_path: &'a Path,
    filter: &'a PathFilter,
    charset: sync_path::LegacyCharset,
    /// Whether the folder must have content, so that an empty one went away.
    /// Not so while the first sync of a root has not put anything into an
    /// empty folder yet.
    expects_content: AtomicBool,
    /// The folders on the way to the filter file that were on the disk at the
    /// start. When one is gone, so is the file system, also in a root that
    /// holds nothing else.
    filter_folders: HashSet<String>,
    /// Tracked paths that the pass or event deletes locally.
    leaving: HashSet<String>,
}

impl RootProbe<'_> {
    async fn check(&self) -> std::result::Result<(), RootVanished> {
        if self.has_content().await {
            return Ok(());
        }
        let left = filter_folders_on_disk(self.base_path, self.filter, self.charset).await;
        if self.expects_content.load(Ordering::Relaxed) || !self.filter_folders.is_subset(&left) {
            return Err(RootVanished);
        }
        Ok(())
    }

    /// To be called when a path to delete locally is not there, before its row
    /// goes. An empty root folder may just not be mounted: the file would come
    /// back untracked and be uploaded again.
    ///
    /// The folder may be empty when this pass or event deletes locally all that
    /// the root tracks. Rows whose Box item the pass is still to delete count
    /// as remaining: that delete must not run while the folder may be
    /// unmounted. When the user empties the folder during such a pass, the pass
    /// ends here and the next one suspends the root.
    async fn check_absent(&self, pool: &SqlitePool, root_index: i64) -> Result<()> {
        if self.has_content().await {
            return Ok(());
        }
        let filter_folders =
            filter_folders_on_disk(self.base_path, self.filter, self.charset).await;
        let rows = state::get_all_for_root(pool, root_index).await?;
        if rows.iter().any(|e| {
            row_expects_content(e, &filter_folders) && !self.leaving.contains(&e.relative_path)
        }) {
            return Err(RootVanished.into());
        }
        Ok(())
    }

    /// To be called directly after a write, before any slow step. It looks at
    /// the folder instead of trusting the write: a new folder that holds only
    /// the filter file is no content.
    async fn written(&self) {
        if !self.expects_content.load(Ordering::Relaxed) && self.has_content().await {
            self.expects_content.store(true, Ordering::Relaxed);
        }
    }

    async fn has_content(&self) -> bool {
        root_has_content_at(self.base_path, self.filter, self.charset).await
    }
}

/// The paths a pass deletes locally.
fn local_deletes(actions: &[SyncAction]) -> HashSet<String> {
    actions
        .iter()
        .filter_map(|a| match a {
            SyncAction::DeleteLocal { relative_path } => Some(relative_path.clone()),
            _ => None,
        })
        .collect()
}

/// The local folder of a root went away during a pass or an event. Nothing is
/// recorded for the change that was to be made there, so the next full pass
/// finds it again: it compares Box with the unchanged DB rows.
#[derive(Debug)]
struct RootVanished;

impl std::fmt::Display for RootVanished {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "local folder became empty or went away during the sync (file system not \
             mounted?), nothing more was changed there, a later full sync handles the rest",
        )
    }
}

impl std::error::Error for RootVanished {}

/// What a pass over a root has to do, with the trees it was worked out from.
struct RootPlan {
    actions: Vec<SyncAction>,
    /// The symbolic links for which [`leave_links_alone`] dropped actions.
    linked: Vec<String>,
    /// See [`DryRunPlan::Actions`].
    replaced: Vec<String>,
    local_tree: Vec<LocalEntry>,
    remote_tree: Vec<RemoteEntry>,
}

/// Whether boxyncd moves Box items outside the rules to the Box trash. Only
/// with a filter file: its report shows them before the rules are confirmed.
fn trashes_outside_rules(root: &SyncRoot) -> bool {
    root.is_upload_only() && root.filter_file.is_some()
}

/// A Box folder the tree walk lists.
struct RemoteFolder {
    box_id: String,
    /// Relative path, "" for the root.
    path: String,
    /// The rules skip this folder or one above it: nothing in it syncs.
    outside_rules: bool,
}

/// One listed remote folder.
struct RemoteListing {
    prefix: String,
    entries: Vec<RemoteEntry>,
    /// Items that do not sync and may go to the Box trash.
    skipped: Vec<SkippedRemote>,
    subfolders: Vec<RemoteFolder>,
    /// Whether the folder syncs and holds an item boxyncd does not sync.
    holds_unsynced: bool,
}

/// List a single remote folder, returning its entries and subfolders to recurse into.
async fn list_remote_folder(
    client: &BoxClient,
    folder: RemoteFolder,
    filter: &PathFilter,
    collect_skipped: bool,
) -> Result<RemoteListing> {
    let items = client.list_folder_items(&folder.box_id).await?;

    let prefix_display = if folder.path.is_empty() {
        "/"
    } else {
        &folder.path
    };
    tracing::debug!(folder = %prefix_display, items = items.len(), "listed remote folder");

    Ok(sort_folder_items(&items, folder, filter, collect_skipped))
}

/// The kind of a Box item; None for a type boxyncd does not know, which it
/// neither syncs nor trashes.
fn remote_kind(item: &BoxItem) -> Option<RemoteKind> {
    if item.is_file() {
        Some(RemoteKind::File)
    } else if item.is_folder() {
        Some(RemoteKind::Folder)
    } else if item.is_web_link() {
        Some(RemoteKind::WebLink)
    } else {
        None
    }
}

/// Sort the items of a Box folder into those that sync and those that do not.
fn sort_folder_items(
    items: &[BoxItem],
    folder: RemoteFolder,
    filter: &PathFilter,
    collect_skipped: bool,
) -> RemoteListing {
    let mut listing = RemoteListing {
        prefix: folder.path,
        entries: Vec::new(),
        skipped: Vec::new(),
        subfolders: Vec::new(),
        holds_unsynced: false,
    };

    for item in items {
        let relative_path = if listing.prefix.is_empty() {
            item.name.clone()
        } else {
            format!("{}/{}", listing.prefix, item.name)
        };
        let kind = remote_kind(item);

        // Check include/exclude rules
        let outside_rules =
            folder.outside_rules || !filter.allows(&relative_path, item.is_folder());
        if outside_rules {
            tracing::debug!(path = %relative_path, "filtered out (remote)");
        }

        match kind {
            Some(RemoteKind::Folder) if !outside_rules => {
                listing.entries.push(RemoteEntry {
                    relative_path: relative_path.clone(),
                    is_dir: true,
                    box_id: item.id.clone(),
                    parent_id: folder.box_id.clone(),
                    sha1: None,
                    etag: item.etag.clone(),
                    size: 0,
                    modified_at: item.modified_at.clone(),
                });
                listing.subfolders.push(RemoteFolder {
                    box_id: item.id.clone(),
                    path: relative_path,
                    outside_rules: false,
                });
            }
            Some(RemoteKind::File) if !outside_rules => {
                listing.entries.push(RemoteEntry {
                    relative_path,
                    is_dir: false,
                    box_id: item.id.clone(),
                    parent_id: folder.box_id.clone(),
                    sha1: item.sha1.clone(),
                    etag: item.etag.clone(),
                    size: item.size.unwrap_or(0),
                    modified_at: item
                        .content_modified_at
                        .clone()
                        .or(item.modified_at.clone()),
                });
            }
            // Left out by the rules, a web link, or of an unknown type.
            _ => {
                listing.holds_unsynced |= !folder.outside_rules;
                let Some(kind) = kind.filter(|_| collect_skipped || !outside_rules) else {
                    continue;
                };
                if kind == RemoteKind::Folder {
                    listing.subfolders.push(RemoteFolder {
                        box_id: item.id.clone(),
                        path: relative_path.clone(),
                        outside_rules: true,
                    });
                }
                listing.skipped.push(SkippedRemote {
                    relative_path,
                    box_id: item.id.clone(),
                    kind,
                    size: item.size.unwrap_or(0),
                    outside_rules,
                });
            }
        }
    }

    listing
}

#[cfg(test)]
mod guard_tests {
    use super::reconciler::ALERT_FILENAME;
    use super::root_has_content_at;

    fn root_cfg(include: &[&str], exclude: &[&str]) -> crate::config::SyncRoot {
        let mut r: crate::config::SyncRoot =
            toml::from_str("local_path='/s'\nbox_folder_id='1'").unwrap();
        if !include.is_empty() {
            r.include = Some(include.iter().map(|s| s.to_string()).collect());
        }
        r.exclude = exclude.iter().map(|s| s.to_string()).collect();
        r
    }

    fn local_filter(include: &[&str], exclude: &[&str]) -> super::PathFilter {
        super::PathFilter::new(&root_cfg(include, exclude), super::Side::Local)
    }

    #[tokio::test]
    async fn missing_dir_has_no_content() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("nope");
        assert!(!root_has_content_at(&missing, &local_filter(&[], &[]), Default::default()).await);
    }

    #[tokio::test]
    async fn empty_dir_has_no_content() {
        let dir = tempfile::tempdir().unwrap();
        assert!(
            !root_has_content_at(dir.path(), &local_filter(&[], &[]), Default::default()).await
        );
    }

    #[tokio::test]
    async fn alert_only_dir_has_no_content() {
        let dir = tempfile::tempdir().unwrap();
        tokio::fs::write(dir.path().join(ALERT_FILENAME), b"x")
            .await
            .unwrap();
        assert!(
            !root_has_content_at(dir.path(), &local_filter(&[], &[]), Default::default()).await
        );
    }

    #[tokio::test]
    async fn excluded_only_dir_has_no_content() {
        let dir = tempfile::tempdir().unwrap();
        tokio::fs::create_dir(dir.path().join(".git"))
            .await
            .unwrap();
        assert!(
            !root_has_content_at(
                dir.path(),
                &local_filter(&[], &[".git"]),
                Default::default()
            )
            .await
        );
    }

    #[tokio::test]
    async fn real_file_has_content() {
        let dir = tempfile::tempdir().unwrap();
        tokio::fs::write(dir.path().join("hello.txt"), b"hi")
            .await
            .unwrap();
        assert!(root_has_content_at(dir.path(), &local_filter(&[], &[]), Default::default()).await);
    }

    /// The local walk enters no folder through a link.
    #[tokio::test]
    async fn include_folder_behind_a_link_is_no_content() {
        let dir = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        std::fs::create_dir(other.path().join("b")).unwrap();
        std::fs::write(other.path().join("b/x.txt"), b"x").unwrap();
        std::os::unix::fs::symlink(other.path(), dir.path().join("a")).unwrap();
        let filter = local_filter(&["a/b/**"], &[]);
        assert!(!root_has_content_at(dir.path(), &filter, Default::default()).await);
    }

    /// Nor do links and special files next to the filter file count.
    #[tokio::test]
    async fn filter_folder_with_only_unsynced_items_is_no_content() {
        for link in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::create_dir(dir.path().join("share")).unwrap();
            make_unsynced(&dir.path().join("share/left"), link);
            let mut root = root_cfg(&[], &[]);
            root.filter_file = Some("share/f.txt".into());
            let filter = super::PathFilter::new(&root, super::Side::Local);
            assert!(
                !root_has_content_at(dir.path(), &filter, Default::default()).await,
                "link {link}"
            );
        }
    }

    #[tokio::test]
    async fn only_real_filter_folders_are_on_disk() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path();
        let mut root = root_cfg(&[], &[]);
        root.filter_file = Some("a/b/f.txt".into());
        let filter = super::PathFilter::new(&root, super::Side::Local);
        let found = async || {
            let found = super::filter_folders_on_disk(p, &filter, Default::default()).await;
            let mut found: Vec<String> = found.into_iter().collect();
            found.sort();
            found
        };
        assert_eq!(found().await, Vec::<String>::new());
        std::fs::create_dir_all(p.join("a/b")).unwrap();
        assert_eq!(found().await, ["a", "a/b"]);

        // Whether it is there cannot be told.
        let set_mode = |mode| {
            std::fs::set_permissions(p.join("a"), std::fs::Permissions::from_mode(mode)).unwrap();
        };
        set_mode(0o000);
        if std::fs::read_dir(p.join("a")).is_err() {
            assert_eq!(found().await, ["a"]);
        }
        set_mode(0o755);

        std::fs::rename(p.join("a"), p.join("other")).unwrap();
        std::os::unix::fs::symlink("other", p.join("a")).unwrap();
        assert_eq!(found().await, Vec::<String>::new());
    }

    #[test]
    fn unknown_type_is_not_walked() {
        use super::walked_kind;
        let dir = tempfile::tempdir().unwrap();
        let kind = |p: &std::path::Path| std::fs::symlink_metadata(p).map(|m| m.file_type());
        let file = dir.path().join("f");
        std::fs::write(&file, b"f").unwrap();
        assert_eq!(walked_kind(kind(dir.path())), Some(true));
        assert_eq!(walked_kind(kind(&file)), Some(false));
        let denied = std::io::ErrorKind::PermissionDenied;
        assert_eq!(walked_kind(Err(denied.into())), None);
    }

    /// A name that is not valid UTF-8 is matched like in the local walk.
    #[tokio::test]
    async fn excluded_legacy_name_is_no_content() {
        use std::os::unix::ffi::OsStrExt;
        let dir = tempfile::tempdir().unwrap();
        let name = std::ffi::OsStr::from_bytes(b"M\xfcll");
        std::fs::create_dir(dir.path().join(name)).unwrap();
        let has_content =
            async |filter| root_has_content_at(dir.path(), &filter, Default::default()).await;
        assert!(!has_content(local_filter(&[], &["Müll"])).await);
        assert!(has_content(local_filter(&[], &[])).await);
    }

    use super::reconciler::{RootGuard, evaluate_root_guard};
    use crate::config::Direction;

    #[tokio::test]
    async fn synced_then_emptied_root_suspends() {
        let dir = tempfile::tempdir().unwrap();
        // Simulate: DB has 5 entries, root now empty.
        let has_content =
            root_has_content_at(dir.path(), &local_filter(&[], &[]), Default::default()).await;
        let guard = evaluate_root_guard(5, false, has_content, Direction::Both);
        assert!(matches!(guard, RootGuard::Suspend(_)));
    }

    #[tokio::test]
    async fn synced_root_with_file_is_ok() {
        let dir = tempfile::tempdir().unwrap();
        tokio::fs::write(dir.path().join("a.txt"), b"a")
            .await
            .unwrap();
        let has_content =
            root_has_content_at(dir.path(), &local_filter(&[], &[]), Default::default()).await;
        let guard = evaluate_root_guard(5, false, has_content, Direction::Both);
        assert!(matches!(guard, RootGuard::Ok));
    }

    use super::paths_without_local_item;
    use super::state::SyncEntry;

    pub(crate) fn entry(path: &str) -> SyncEntry {
        SyncEntry {
            id: 0,
            sync_root_index: 0,
            box_id: Some("b".into()),
            box_parent_id: None,
            entry_type: "file".into(),
            relative_path: path.into(),
            local_sha1: Some("x".into()),
            remote_sha1: Some("x".into()),
            remote_etag: None,
            remote_version_id: None,
            remote_modified_at: None,
            local_modified_at: None,
            local_size: Some(1),
            sync_status: "synced".into(),
            last_sync_at: None,
            last_error: None,
            retry_count: 0,
            trashed_at: None,
            trash_path: None,
        }
    }

    #[tokio::test]
    async fn missing_paths_detected() {
        let dir = tempfile::tempdir().unwrap();
        tokio::fs::write(dir.path().join("a.txt"), b"a")
            .await
            .unwrap();
        let entries = vec![entry("a.txt"), entry("b.txt")];
        let missing = paths_without_local_item(
            dir.path(),
            &entries,
            crate::util::path::LegacyCharset::Latin1,
        )
        .await
        .unwrap();
        assert_eq!(missing, vec!["b.txt".to_string()]);
    }

    #[tokio::test]
    async fn no_missing_when_all_present() {
        let dir = tempfile::tempdir().unwrap();
        tokio::fs::write(dir.path().join("a.txt"), b"a")
            .await
            .unwrap();
        let entries = vec![entry("a.txt")];
        assert!(
            paths_without_local_item(
                dir.path(),
                &entries,
                crate::util::path::LegacyCharset::Latin1
            )
            .await
            .unwrap()
            .is_empty()
        );
    }

    use super::locally_modified_files;

    #[tokio::test]
    async fn modified_present_file_detected() {
        let dir = tempfile::tempdir().unwrap();
        // File exists locally with content whose sha1 differs from baseline.
        tokio::fs::write(dir.path().join("a.txt"), b"CHANGED")
            .await
            .unwrap();
        let mut e = entry("a.txt");
        e.local_sha1 = Some("0000000000000000000000000000000000000000".into());
        let modified =
            locally_modified_files(dir.path(), &[e], crate::util::path::LegacyCharset::Latin1)
                .await;
        assert_eq!(modified, vec!["a.txt".to_string()]);
    }

    #[tokio::test]
    async fn missing_file_is_not_modified() {
        let dir = tempfile::tempdir().unwrap();
        let e = entry("gone.txt"); // not on disk
        assert!(
            locally_modified_files(dir.path(), &[e], crate::util::path::LegacyCharset::Latin1)
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn unreadable_present_file_is_reported_modified() {
        let dir = tempfile::tempdir().unwrap();
        // Tracked path exists on disk but as a directory, so `compute_sha1`
        // fails to read it (EISDIR on Linux). This must be treated as
        // MODIFIED, not silently skipped, so `resume --from-box` refuses
        // rather than overwriting a file we couldn't verify.
        tokio::fs::create_dir(dir.path().join("a.txt"))
            .await
            .unwrap();
        let e = entry("a.txt");
        let modified =
            locally_modified_files(dir.path(), &[e], crate::util::path::LegacyCharset::Latin1)
                .await;
        assert_eq!(modified, vec!["a.txt".to_string()]);
    }

    use super::state;

    pub(crate) async fn mem_pool() -> sqlx::SqlitePool {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./migrations").run(&pool).await.unwrap();
        pool
    }

    use super::{BoxClient, SyncEngine};
    use std::path::Path;
    use std::sync::Arc;

    /// Engine with no Box tokens: fine for code paths that never hit the API.
    fn offline_engine(pool: sqlx::SqlitePool, token_dir: &Path) -> SyncEngine {
        offline_engine_with(pool, token_dir, crate::config::auth_only_config())
    }

    pub(crate) fn offline_engine_with(
        pool: sqlx::SqlitePool,
        token_dir: &Path,
        mut cfg: crate::config::Config,
    ) -> SyncEngine {
        // reqwest needs a process-wide rustls provider (main installs it).
        let _ = rustls_graviola::default_provider().install_default();
        cfg.auth.token_path = Some(token_dir.join("tokens.json"));
        let tm = Arc::new(crate::auth::TokenManager::new(&cfg).unwrap());
        SyncEngine::new(pool, Arc::new(BoxClient::new(tm)), cfg)
    }

    #[tokio::test]
    async fn walk_decodes_latin1_names_and_skips_utf8_twin() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let p = root.path();
        tokio::fs::write(p.join(OsStr::from_bytes(b"T\xdcV.pdf")), b"a")
            .await
            .unwrap();
        tokio::fs::write(p.join("Grüße.txt"), b"utf8")
            .await
            .unwrap();
        tokio::fs::write(p.join(OsStr::from_bytes(b"Gr\xfc\xdfe.txt")), b"legacy")
            .await
            .unwrap();
        let legacy_dir = p.join(OsStr::from_bytes(b"M\xfcller"));
        tokio::fs::create_dir(&legacy_dir).await.unwrap();
        tokio::fs::write(legacy_dir.join("x.txt"), b"x")
            .await
            .unwrap();

        let engine = offline_engine(mem_pool().await, tokens.path());
        let db = std::collections::HashMap::new();
        let mut keys: Vec<String> = engine
            .walk_local_tree(p, &default_filter(), &db, true)
            .await
            .unwrap()
            .entries
            .into_iter()
            .map(|e| e.relative_path)
            .collect();
        keys.sort();
        assert_eq!(keys, ["Grüße.txt", "Müller", "Müller/x.txt", "TÜV.pdf"]);
    }

    fn default_filter() -> super::PathFilter {
        let root: crate::config::SyncRoot =
            toml::from_str("local_path='/s'\nbox_folder_id='1'").unwrap();
        super::PathFilter::new(&root, super::Side::Local)
    }

    #[tokio::test]
    async fn walk_skips_paths_outside_include() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let p = root.path();
        tokio::fs::create_dir(p.join("keep")).await.unwrap();
        tokio::fs::create_dir(p.join("drop")).await.unwrap();
        tokio::fs::write(p.join("keep/a.txt"), b"a").await.unwrap();
        tokio::fs::write(p.join("drop/b.txt"), b"b").await.unwrap();
        tokio::fs::write(p.join("top.txt"), b"t").await.unwrap();

        let mut sr: crate::config::SyncRoot =
            toml::from_str("local_path='/s'\nbox_folder_id='1'").unwrap();
        sr.include = Some(vec!["keep/**".into()]);
        let filter = super::PathFilter::new(&sr, super::Side::Local);

        let engine = offline_engine(mem_pool().await, tokens.path());
        let mut got: Vec<(String, bool)> = engine
            .walk_local_tree(p, &filter, &std::collections::HashMap::new(), true)
            .await
            .unwrap()
            .entries
            .into_iter()
            .map(|e| (e.relative_path, e.is_dir))
            .collect();
        got.sort();
        assert_eq!(
            got,
            [
                ("keep".to_string(), true),
                ("keep/a.txt".to_string(), false)
            ]
        );
    }

    #[tokio::test]
    async fn walk_reports_folders_holding_unsynced_files() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let p = root.path();
        tokio::fs::create_dir_all(p.join("k/sub")).await.unwrap();
        tokio::fs::write(p.join("k/sub/x.tmp"), b"x").await.unwrap();
        tokio::fs::create_dir(p.join("empty")).await.unwrap();
        tokio::fs::create_dir(p.join("full")).await.unwrap();
        tokio::fs::write(p.join("full/a.txt"), b"a").await.unwrap();

        let mut sr: crate::config::SyncRoot =
            toml::from_str("local_path='/s'\nbox_folder_id='1'").unwrap();
        sr.exclude = vec!["*.tmp".into()];
        let filter = super::PathFilter::new(&sr, super::Side::Local);

        let engine = offline_engine(mem_pool().await, tokens.path());
        let unsynced = engine
            .walk_local_tree(p, &filter, &std::collections::HashMap::new(), true)
            .await
            .unwrap()
            .unsynced;
        let mut got: Vec<&str> = unsynced.iter().map(String::as_str).collect();
        got.sort();
        assert_eq!(got, ["k/sub"]);
    }

    #[tokio::test]
    async fn alert_flag_stays_unset_until_box_copy_lands() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let mut cfg = crate::config::auth_only_config();
        cfg.config_path = Some("/opt/boxyncd/config.toml".into());
        cfg.sync.push(crate::config::SyncRoot {
            local_path: root.path().to_path_buf(),
            box_folder_id: "123".into(),
            exclude: Vec::new(),
            remote_trash_path: None,
            remote_trash_days: None,
            include: None,
            rules: None,
            filter_file: None,
            direction_raw: None,
        });
        let pool = mem_pool().await;
        state::suspend(&pool, 0, "local sync root is empty")
            .await
            .unwrap();
        let engine = offline_engine_with(pool.clone(), tokens.path(), cfg);

        // No Box tokens: the upload fails, so the flag must stay unset and
        // the next pass must try again.
        tokio::fs::write(root.path().join("keep.txt"), b"x")
            .await
            .unwrap();
        engine.sync_root(0).await.unwrap();
        assert!(!state::alert_written(&pool, 0).await.unwrap());

        let text = tokio::fs::read_to_string(root.path().join(ALERT_FILENAME))
            .await
            .unwrap();
        assert!(
            text.contains("boxyncd -c /opt/boxyncd/config.toml resume\n"),
            "{text}"
        );
        assert!(text.contains("boxyncd -c /opt/boxyncd/config.toml resume --from-box"));
    }

    #[tokio::test]
    async fn local_alert_never_creates_missing_root() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("projects");
        assert!(
            !super::write_local_alert(&root, "alert", &local_filter(&[], &[]), Default::default())
                .await
        );
        assert!(!root.exists(), "missing root must not be created");
    }

    #[tokio::test]
    async fn local_alert_never_written_into_empty_root() {
        let root = tempfile::tempdir().unwrap();
        assert!(
            !super::write_local_alert(
                root.path(),
                "alert",
                &local_filter(&[], &[]),
                Default::default()
            )
            .await
        );
        assert!(!root.path().join(ALERT_FILENAME).exists());
        // A root holding only an earlier alert file counts as empty too.
        tokio::fs::write(root.path().join(ALERT_FILENAME), b"old")
            .await
            .unwrap();
        assert!(
            !super::write_local_alert(
                root.path(),
                "alert",
                &local_filter(&[], &[]),
                Default::default()
            )
            .await
        );
    }

    #[tokio::test]
    async fn local_alert_written_into_existing_root() {
        let root = tempfile::tempdir().unwrap();
        tokio::fs::write(root.path().join("keep.txt"), b"x")
            .await
            .unwrap();
        assert!(
            super::write_local_alert(
                root.path(),
                "alert",
                &local_filter(&[], &[]),
                Default::default()
            )
            .await
        );
        let got = tokio::fs::read_to_string(root.path().join(ALERT_FILENAME))
            .await
            .unwrap();
        assert_eq!(got, "alert");
    }

    /// Engine over a real temp root; Box calls fail with "Not authenticated".
    fn targeted_engine(
        root: &Path,
        tokens: &Path,
        include: &[&str],
        exclude: &[&str],
        pool: sqlx::SqlitePool,
    ) -> SyncEngine {
        let mut cfg = crate::config::auth_only_config();
        cfg.sync.push(crate::config::SyncRoot {
            local_path: root.to_path_buf(),
            box_folder_id: "123".into(),
            exclude: exclude.iter().map(|s| s.to_string()).collect(),
            remote_trash_path: None,
            remote_trash_days: None,
            include: (!include.is_empty()).then(|| include.iter().map(|s| s.to_string()).collect()),
            rules: None,
            filter_file: None,
            direction_raw: None,
        });
        offline_engine_with(pool, tokens, cfg)
    }

    #[tokio::test]
    async fn targeted_local_change_skips_excluded_file() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        tokio::fs::write(root.path().join("keep.txt"), b"k")
            .await
            .unwrap();
        tokio::fs::write(root.path().join("x.tmp"), b"x")
            .await
            .unwrap();
        let pool = mem_pool().await;
        let engine = targeted_engine(root.path(), tokens.path(), &["*"], &["*.tmp"], pool);
        let out = engine.sync_local_change(0, "x.tmp").await;
        assert!(out.is_ok(), "excluded file must not reach Box: {out:?}");
    }

    #[tokio::test]
    async fn targeted_local_change_skips_file_in_excluded_folder() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        tokio::fs::write(root.path().join("keep.txt"), b"k")
            .await
            .unwrap();
        tokio::fs::create_dir_all(root.path().join("build/deep"))
            .await
            .unwrap();
        tokio::fs::write(root.path().join("build/deep/x.o"), b"x")
            .await
            .unwrap();
        let engine = targeted_engine(
            root.path(),
            tokens.path(),
            &["*"],
            &["build"],
            mem_pool().await,
        );
        assert!(engine.sync_local_change(0, "build/deep/x.o").await.is_ok());
    }

    #[tokio::test]
    async fn targeted_remote_change_skips_excluded_file() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let engine = targeted_engine(
            root.path(),
            tokens.path(),
            &["*"],
            &["*.tmp"],
            mem_pool().await,
        );
        let ev = super::RemoteEvent {
            event_type: "ITEM_UPLOAD".into(),
            box_id: Some("99".into()),
            name: Some("x.tmp".into()),
            parent_id: Some("123".into()),
        };
        assert!(engine.sync_remote_change(0, &ev).await.is_ok());
    }

    #[tokio::test]
    async fn remote_event_on_suspended_root_does_nothing() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let pool = mem_pool().await;
        tokio::fs::write(root.path().join("f.txt"), b"f")
            .await
            .unwrap();
        let mut e = entry("f.txt");
        e.sync_root_index = 0;
        e.box_id = Some("b1".into());
        state::upsert(&pool, &e).await.unwrap();
        state::suspend(&pool, 0, "test").await.unwrap();
        let engine = targeted_engine(root.path(), tokens.path(), &["*"], &[], pool.clone());
        for event_type in ["ITEM_UPLOAD", "ITEM_TRASH"] {
            let ev = super::RemoteEvent {
                event_type: event_type.into(),
                box_id: Some("b1".into()),
                name: Some("f.txt".into()),
                parent_id: Some("123".into()),
            };
            let out = engine.sync_remote_change(0, &ev).await;
            assert!(
                out.is_ok(),
                "{event_type}: a suspended root must not act: {out:?}"
            );
        }
        assert!(root.path().join("f.txt").is_file());
        assert_eq!(state::get_all_for_root(&pool, 0).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn remote_event_on_unmounted_root_suspends_it() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let pool = mem_pool().await;
        for i in 0..3 {
            let mut e = entry(&format!("d{i}/f.txt"));
            e.sync_root_index = 0;
            e.box_id = Some(format!("b{i}"));
            state::upsert(&pool, &e).await.unwrap();
        }
        let engine = targeted_engine(root.path(), tokens.path(), &["*"], &[], pool.clone());
        let ev = super::RemoteEvent {
            event_type: "ITEM_UPLOAD".into(),
            box_id: Some("b0".into()),
            name: Some("f.txt".into()),
            parent_id: Some("123".into()),
        };
        let out = engine.sync_remote_change(0, &ev).await;
        assert!(out.is_ok(), "an unmounted root must not reach Box: {out:?}");
        assert!(state::is_suspended(&pool, 0).await.unwrap());
        let left: Vec<_> = std::fs::read_dir(root.path()).unwrap().collect();
        assert!(left.is_empty(), "the empty mount point got {left:?}");
    }

    /// Like `targeted_engine`, for an upload-only root without rules.
    fn upload_engine(root: &Path, tokens: &Path, pool: sqlx::SqlitePool) -> SyncEngine {
        let mut cfg = crate::config::auth_only_config();
        let mut r = root_cfg(&[], &[]);
        r.local_path = root.to_path_buf();
        r.box_folder_id = "123".into();
        r.direction_raw = Some("upload".into());
        cfg.sync.push(r);
        offline_engine_with(pool, tokens, cfg)
    }

    fn names_in(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    fn remote_entry(path: &str, box_id: &str, modified_at: &str) -> super::RemoteEntry {
        super::RemoteEntry {
            relative_path: path.into(),
            is_dir: false,
            box_id: box_id.into(),
            parent_id: "123".into(),
            sha1: Some("x".into()),
            etag: None,
            size: 1,
            modified_at: Some(modified_at.into()),
        }
    }

    #[tokio::test]
    async fn upload_root_execute_actions_refuses_download() {
        use super::SyncAction;
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("a.txt"), b"a").unwrap();
        let engine = upload_engine(root.path(), tokens.path(), mem_pool().await);
        // Without the guard the download fails too, for want of a Box login,
        // but only after it has made the folder "d".
        let actions = [
            SyncAction::Download {
                relative_path: "d/x.txt".into(),
                box_id: "1".into(),
            },
            SyncAction::CreateLocalDir {
                relative_path: "e".into(),
            },
            SyncAction::DeleteLocal {
                relative_path: "a.txt".into(),
            },
            SyncAction::Conflict {
                relative_path: "f/x.txt".into(),
                box_id: "2".into(),
            },
        ];
        let filter = default_filter();
        let probe = super::RootProbe {
            base_path: root.path(),
            filter: &filter,
            charset: engine.charset(),
            expects_content: true.into(),
            filter_folders: Default::default(),
            leaving: Default::default(),
        };
        let out = engine
            .execute_actions(0, &actions, &probe, &[], &[])
            .await
            .unwrap();
        assert!(!out.modified_remote);
        assert_eq!(names_in(root.path()), ["a.txt"]);
    }

    #[tokio::test]
    async fn upload_root_single_action_refuses_download() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let engine = upload_engine(root.path(), tokens.path(), mem_pool().await);
        let action = super::SyncAction::Download {
            relative_path: "d/x.txt".into(),
            box_id: "1".into(),
        };
        let out = engine
            .execute_single_action(0, &action, root.path(), None, None)
            .await;
        assert!(out.is_ok(), "a refused action is no failure: {out:?}");
        assert!(names_in(root.path()).is_empty());
    }

    #[tokio::test]
    async fn upload_root_targeted_guard_waits_when_empty() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let pool = mem_pool().await;
        let engine = upload_engine(root.path(), tokens.path(), pool.clone());
        assert!(!engine.targeted_guard(0).await.unwrap());
        assert!(!state::is_suspended(&pool, 0).await.unwrap());
        assert!(names_in(root.path()).is_empty());
    }

    #[tokio::test]
    async fn upload_root_sync_root_does_not_create_local_path() {
        let parent = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let root = parent.path().join("share");
        let pool = mem_pool().await;
        let engine = upload_engine(&root, tokens.path(), pool.clone());
        let out = engine.sync_root(0).await;
        assert!(!root.exists());
        assert!(out.is_ok(), "waiting must not reach Box: {out:?}");
        assert!(!state::is_suspended(&pool, 0).await.unwrap());
    }

    #[tokio::test]
    async fn box_event_on_empty_upload_root_does_nothing() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let pool = mem_pool().await;
        let engine = upload_engine(root.path(), tokens.path(), pool.clone());
        for event_type in ["ITEM_UPLOAD", "ITEM_TRASH"] {
            let ev = super::RemoteEvent {
                event_type: event_type.into(),
                box_id: Some("b1".into()),
                name: Some("f.txt".into()),
                parent_id: Some("123".into()),
            };
            let out = engine.sync_remote_change(0, &ev).await;
            assert!(out.is_ok(), "{event_type} must not reach Box: {out:?}");
        }
        assert!(!state::is_suspended(&pool, 0).await.unwrap());
        assert_eq!(state::count_for_root(&pool, 0).await.unwrap(), 0);
        assert!(names_in(root.path()).is_empty());
    }

    /// Root 0 is upload-only on Box folder 5 and root 1 two-way on folder
    /// `other_id`. Root 0 holds "a.txt" and tracks "gone.txt", which is
    /// deleted locally: a pass that runs tries to delete it on Box, which
    /// fails for want of a Box login and marks the DB row.
    struct OverlapFixture {
        roots: [tempfile::TempDir; 2],
        _tokens: tempfile::TempDir,
        engine: SyncEngine,
    }

    impl OverlapFixture {
        async fn new(other_id: &str) -> Self {
            let roots = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
            let tokens = tempfile::tempdir().unwrap();
            let mut engine = upload_engine(roots[0].path(), tokens.path(), mem_pool().await);
            engine.config.sync[0].box_folder_id = "5".into();
            let mut other = root_cfg(&[], &[]);
            other.local_path = roots[1].path().to_path_buf();
            other.box_folder_id = other_id.into();
            engine.config.sync.push(other);

            std::fs::write(roots[0].path().join("a.txt"), b"a").unwrap();
            let mut gone = entry("gone.txt");
            gone.sync_root_index = 0;
            gone.box_id = Some("b1".into());
            state::upsert(&engine.pool, &gone).await.unwrap();
            let on_box = serde_json::from_value(serde_json::json!({
                "type": "file", "id": "b1", "name": "gone.txt", "size": 1, "sha1": "x"
            }))
            .unwrap();
            *engine.client.test_folders.lock().unwrap() =
                Some([(other_id.into(), vec![]), ("5".into(), vec![on_box])].into());
            Self {
                roots,
                _tokens: tokens,
                engine,
            }
        }

        /// Let Box know these folders: `(id, ids of the folders above it)`,
        /// `None` for an answer without a path.
        fn box_paths(&self, folders: &[(&str, Option<&[&str]>)]) {
            let infos = folders
                .iter()
                .map(|(id, above)| {
                    let mut info = serde_json::json!({"id": id, "name": "n"});
                    if let Some(above) = above {
                        let entries: Vec<_> = above
                            .iter()
                            .map(|a| serde_json::json!({"id": a, "name": "n"}))
                            .collect();
                        info["path_collection"] = serde_json::json!({ "entries": entries });
                    }
                    (id.to_string(), serde_json::from_value(info).unwrap())
                })
                .collect();
            *self.engine.client.test_folder_info.lock().unwrap() = Some(infos);
        }

        /// Whether a full pass of root 0 came as far as acting on Box.
        async fn pass_acts(&self) -> bool {
            sqlx::query("UPDATE sync_entries SET sync_status = 'synced'")
                .execute(&self.engine.pool)
                .await
                .unwrap();
            self.engine.run_full_sync().await.unwrap();
            let row = state::get_by_path(&self.engine.pool, 0, "gone.txt")
                .await
                .unwrap()
                .unwrap();
            row.sync_status == "error"
        }

        /// Whether events reach Box. Each of them needs a Box call, which
        /// fails for want of a login.
        async fn events_act(&self) -> bool {
            let ev = super::RemoteEvent {
                event_type: "ITEM_UPLOAD".into(),
                box_id: Some("b1".into()),
                name: Some("gone.txt".into()),
                parent_id: Some("5".into()),
            };
            let acts = [
                self.engine.sync_local_change(0, "gone.txt").await.is_err(),
                self.engine.sync_local_entry(0, "gone.txt").await.is_err(),
                self.engine.sync_remote_change(0, &ev).await.is_err(),
                self.engine.targeted_guard(0).await.unwrap(),
            ];
            assert!(acts.iter().all(|a| *a == acts[0]), "{acts:?}");
            acts[0]
        }
    }

    #[tokio::test]
    async fn upload_root_next_to_other_root_syncs() {
        let f = OverlapFixture::new("6").await;
        f.box_paths(&[("5", Some(&["0"])), ("6", Some(&["0"]))]);
        assert!(f.events_act().await);
        assert!(f.pass_acts().await);
        // Events between passes do not ask Box again.
        f.box_paths(&[]);
        assert!(f.events_act().await);
    }

    #[tokio::test]
    async fn each_full_pass_checks_overlap_again() {
        let f = OverlapFixture::new("7").await;
        let apart: &[(&str, Option<&[&str]>)] = &[("5", Some(&["0"])), ("7", Some(&["0"]))];
        let nested: &[(&str, Option<&[&str]>)] = &[("5", Some(&["0"])), ("7", Some(&["0", "5"]))];
        f.box_paths(apart);
        assert!(f.pass_acts().await);
        // Moved into the folder of the upload-only root.
        f.box_paths(nested);
        assert!(!f.pass_acts().await);
        assert!(!f.events_act().await);
        // Moved out again: the next pass notices, not an event.
        f.box_paths(apart);
        assert!(!f.events_act().await);
        assert!(f.pass_acts().await);
        assert!(f.events_act().await);
    }

    #[tokio::test]
    async fn failed_overlap_recheck_drops_the_earlier_ok() {
        let f = OverlapFixture::new("6").await;
        f.box_paths(&[("5", Some(&["0"])), ("6", Some(&["0"]))]);
        assert!(f.pass_acts().await);
        f.box_paths(&[]);
        assert!(!f.pass_acts().await);
        assert!(!f.events_act().await);
    }

    /// The sync after a filter confirmation or a resume is a full pass too.
    #[tokio::test]
    async fn sync_of_one_root_checks_overlap_again() {
        let f = OverlapFixture::new("7").await;
        f.box_paths(&[("5", Some(&["0"])), ("7", Some(&["0"]))]);
        assert!(f.events_act().await);
        f.box_paths(&[("5", Some(&["0"])), ("7", Some(&["0", "5"]))]);
        f.engine.sync_one_root(0).await.unwrap();
        assert!(!f.events_act().await);
    }

    /// The log lines at level WARN and above that `run` writes.
    async fn warnings_of(run: impl Future<Output = bool>) -> String {
        log_of(tracing::Level::WARN, run).await
    }

    /// What `run` logs on this thread, down to `level`.
    ///
    /// Whether a log line is enabled is cached for all threads when the first
    /// one reaches it. While this function has the only subscriber, tracing
    /// asks just the one of that thread, and without any it caches "never",
    /// here too. The global subscriber enables everything and writes nothing.
    async fn log_of<T>(level: tracing::Level, run: impl Future<Output = T>) -> String {
        static ENABLE_ALL: std::sync::Once = std::sync::Once::new();
        ENABLE_ALL.call_once(|| {
            tracing::subscriber::set_global_default(tracing_subscriber::registry()).unwrap();
        });
        #[derive(Clone, Default)]
        struct Buffer(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Buffer {
            fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(data);
                Ok(data.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let buffer = Buffer::default();
        let writer = buffer.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(level)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        run.await;
        drop(guard);
        let bytes = buffer.0.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    /// Another test thread can be the first to reach a log line, and it has no
    /// subscriber: the line must still get into the log of this thread.
    #[tokio::test]
    async fn log_of_sees_a_line_that_another_thread_reached_first() {
        fn line() {
            tracing::warn!("reached by two threads");
        }
        let log = warnings_of(async {
            std::thread::spawn(line).join().unwrap();
            line();
            true
        })
        .await;
        assert_eq!(log.matches("reached by two threads").count(), 1, "{log}");
    }

    #[tokio::test]
    async fn only_full_passes_warn_about_overlap() {
        let nested: &[(&str, Option<&[&str]>)] = &[("5", Some(&["0"])), ("7", Some(&["0", "5"]))];
        for (folders, level) in [(nested, "ERROR"), (&[][..], "WARN")] {
            let f = OverlapFixture::new("7").await;
            f.box_paths(folders);
            assert_eq!(warnings_of(f.events_act()).await, "");
            let log = warnings_of(f.pass_acts()).await;
            assert!(log.contains(level) && log.contains("not syncing"), "{log}");
        }
    }

    #[tokio::test]
    async fn upload_root_overlapping_other_root_never_syncs() {
        for (above_5, above_7) in [(&["0"][..], &["0", "5"][..]), (&["0", "7"][..], &["0"][..])] {
            let f = OverlapFixture::new("7").await;
            f.box_paths(&[("5", Some(above_5)), ("7", Some(above_7))]);
            assert!(!f.pass_acts().await);
            assert!(!f.events_act().await);
            assert!(!f.pass_acts().await);
            assert!(!state::is_suspended(&f.engine.pool, 0).await.unwrap());

            // An event can be the first to need the check, too.
            let f = OverlapFixture::new("7").await;
            f.box_paths(&[("5", Some(above_5)), ("7", Some(above_7))]);
            assert!(!f.events_act().await);
        }
    }

    #[tokio::test]
    async fn upload_roots_overlapping_each_other_both_wait() {
        let mut f = OverlapFixture::new("7").await;
        f.engine.config.sync[1].direction_raw = Some("upload".into());
        std::fs::write(f.roots[1].path().join("b.txt"), b"b").unwrap();
        f.box_paths(&[("5", Some(&["0"])), ("7", Some(&["0", "5"]))]);
        assert!(!f.engine.targeted_guard(0).await.unwrap());
        assert!(!f.engine.targeted_guard(1).await.unwrap());
    }

    #[tokio::test]
    async fn same_box_folder_is_refused_without_box() {
        let f = OverlapFixture::new("5").await;
        // No folder info at all: Box cannot be asked.
        assert!(!f.pass_acts().await);
        assert!(!f.events_act().await);
        assert_eq!(f.engine.overlapping_roots(0).await.unwrap(), [1]);
    }

    #[tokio::test]
    async fn upload_root_waits_while_overlap_cannot_be_checked() {
        let known: Option<&[&str]> = Some(&["0"]);
        for folders in [
            // Box does not answer for one of the two folders.
            &[("5", known)][..],
            &[("6", known)],
            // It answers without the path, or with one that has no top.
            &[("5", None), ("6", known)],
            &[("5", known), ("6", None)],
            &[("5", known), ("6", Some(&[]))],
            &[("5", Some(&["3"])), ("6", known)],
        ] {
            let f = OverlapFixture::new("6").await;
            f.box_paths(folders);
            assert!(!f.pass_acts().await, "{folders:?}");
            assert!(!f.events_act().await, "{folders:?}");
            assert!(f.engine.dry_run().await.remove(0).1.is_err());

            // Nothing was recorded: the check runs again and passes.
            f.box_paths(&[("5", known), ("6", known)]);
            assert!(f.pass_acts().await, "{folders:?}");
        }
    }

    #[tokio::test]
    async fn dry_run_reports_overlap() {
        let f = OverlapFixture::new("7").await;
        f.box_paths(&[("5", Some(&["0"])), ("7", Some(&["0", "5"]))]);
        let mut results = f.engine.dry_run().await;
        assert!(results.remove(1).1.is_ok(), "the two-way root still syncs");
        let err = format!("{:#}", results.remove(0).1.unwrap_err());
        for part in [
            f.roots[0].path().to_str().unwrap(),
            f.roots[1].path().to_str().unwrap(),
            "Box folder 5",
            "Box folder 7",
        ] {
            assert!(err.contains(part), "no {part}: {err}");
        }
    }

    #[tokio::test]
    async fn two_way_roots_are_not_checked_for_overlap() {
        let mut f = OverlapFixture::new("5").await;
        f.engine.config.sync[0].direction_raw = None;
        // Would be an error if Box were asked.
        f.box_paths(&[]);
        assert!(f.engine.overlapping_roots(0).await.unwrap().is_empty());
        assert!(f.engine.targeted_guard(0).await.unwrap());
        assert!(f.engine.overlaps.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn two_way_root_refuses_box_trash() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let mut engine = upload_engine(root.path(), tokens.path(), mem_pool().await);
        let action = super::SyncAction::TrashRemote {
            relative_path: "d".into(),
            box_id: "1".into(),
            kind: super::RemoteKind::Folder,
        };
        let run = async |engine: &SyncEngine| {
            engine
                .execute_single_action(0, &action, root.path(), None, None)
                .await
        };
        assert!(run(&engine).await.is_err(), "tries, without a Box login");
        engine.config.sync[0].direction_raw = None;
        let out = run(&engine).await.unwrap();
        assert!(!out.modified_remote);
    }

    #[tokio::test]
    async fn upload_root_keeps_local_mtime() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let file = root.path().join("a.txt");
        std::fs::write(&file, b"a").unwrap();
        let before = std::fs::metadata(&file).unwrap().modified().unwrap();
        let pool = mem_pool().await;
        let engine = upload_engine(root.path(), tokens.path(), pool.clone());

        let local = [super::LocalEntry {
            relative_path: "a.txt".into(),
            is_dir: false,
            sha1: Some("x".into()),
            size: 1,
            modified_at: chrono::DateTime::<chrono::Utc>::from(before).to_rfc3339(),
            seen: None,
        }];
        let remote = [remote_entry("a.txt", "b1", "2020-01-01T00:00:00Z")];

        // Recording sends the local time to Box; offline that call fails.
        let action = super::SyncAction::RecordSynced {
            relative_path: "a.txt".into(),
        };
        let out = engine
            .execute_single_action(0, &action, root.path(), Some(&remote[0]), Some(&local[0]))
            .await;
        assert!(out.is_err(), "the local time must go to Box");
        assert_eq!(
            std::fs::metadata(&file).unwrap().modified().unwrap(),
            before
        );

        state::upsert(&pool, &entry("a.txt")).await.unwrap();
        let db = state::get_all_for_root(&pool, 0).await.unwrap();
        let out = engine
            .fixup_timestamps(0, root.path(), &db, &remote, &local)
            .await
            .unwrap();
        assert!(!out.modified_remote);
        assert_eq!(
            std::fs::metadata(&file).unwrap().modified().unwrap(),
            before
        );
    }

    #[tokio::test]
    async fn upload_root_records_equal_seconds_without_a_box_call() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("a.txt"), b"a").unwrap();
        let pool = mem_pool().await;
        let engine = upload_engine(root.path(), tokens.path(), pool.clone());
        let local = super::LocalEntry {
            relative_path: "a.txt".into(),
            is_dir: false,
            sha1: Some("x".into()),
            size: 1,
            modified_at: "2025-01-01T00:00:00.123456789+00:00".into(),
            seen: None,
        };
        let remote = remote_entry("a.txt", "b1", "2024-12-31T16:00:00-08:00");
        let action = super::SyncAction::RecordSynced {
            relative_path: "a.txt".into(),
        };
        engine
            .execute_single_action(0, &action, root.path(), Some(&remote), Some(&local))
            .await
            .unwrap();
        assert!(
            state::get_by_path(&pool, 0, "a.txt")
                .await
                .unwrap()
                .is_some()
        );
    }

    /// Set mode 000 on `path`; false when it can be read anyway (as root).
    fn make_unreadable(path: &Path) -> bool {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o000)).unwrap();
        std::fs::File::open(path).is_err()
    }

    #[tokio::test]
    async fn unreadable_file_is_kept_on_box() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let p = root.path();
        std::fs::create_dir(p.join("d")).unwrap();
        std::fs::write(p.join("d/a.txt"), b"a").unwrap();
        std::fs::write(p.join("b.txt"), b"b").unwrap();
        if !make_unreadable(&p.join("d/a.txt")) {
            return;
        }
        let upload = upload_engine(p, tokens.path(), mem_pool().await);
        let both = targeted_engine(p, tokens.path(), &[], &[], mem_pool().await);
        let tracked = ["d/a.txt", "gone.txt"];
        for engine in [&upload, &both] {
            assert_eq!(
                planned_box_deletes(engine, &tracked).await.unwrap(),
                ["gone.txt"]
            );
        }
    }

    /// Box changed, added or deleted items at local paths that cannot be
    /// read: a two-way root touches none of them on either side.
    #[tokio::test]
    async fn two_way_pass_leaves_unreadable_paths_alone() {
        use super::SyncAction;
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let p = root.path();
        for dir in ["d", "listed"] {
            std::fs::create_dir(p.join(dir)).unwrap();
        }
        std::fs::write(p.join("listed/x"), b"x").unwrap();
        for file in ["d/new.txt", "d/edited.txt", "d/gone-on-box.txt"] {
            std::fs::write(p.join(file), b"local").unwrap();
            if !make_unreadable(&p.join(file)) {
                return;
            }
        }
        // The names in it can be listed, but not what they are.
        let set_mode = |mode| {
            std::fs::set_permissions(p.join("listed"), std::fs::Permissions::from_mode(mode))
                .unwrap();
        };
        set_mode(0o444);

        let mut db = vec![
            folder_entry("d"),
            entry("d/edited.txt"),
            entry("d/gone-on-box.txt"),
            entry("listed/x/below.txt"),
            entry("deleted.txt"),
        ];
        for (id, row) in db.iter_mut().enumerate() {
            row.id = id as i64;
        }
        let on_box = |path: &str| remote_entry(path, "b", "2025-01-01T00:00:00Z");
        let mut edited = on_box("d/edited.txt");
        edited.sha1 = Some("changed".into());
        let remote = vec![
            on_box("d/new.txt"),
            edited,
            on_box("listed/x/below.txt"),
            on_box("deleted.txt"),
            on_box("d/other.txt"),
        ];
        let engine = targeted_engine(p, tokens.path(), &[], &[], mem_pool().await);
        let none = super::UnsyncedDirs::new();
        let plan = engine
            .plan_root(0, &default_filter(), &db, remote, &none, &[])
            .await;
        set_mode(0o755);
        assert_eq!(
            plan.unwrap().actions,
            [
                // The folder itself can be read; it is new here.
                SyncAction::CreateRemoteDir {
                    relative_path: "listed".into(),
                    parent_id: String::new(),
                },
                SyncAction::Download {
                    relative_path: "d/other.txt".into(),
                    box_id: "b".into(),
                },
                SyncAction::DeleteRemote {
                    relative_path: "deleted.txt".into(),
                    box_id: "b".into(),
                    etag: None,
                    is_dir: false,
                },
            ]
        );
    }

    /// Events on a path whose folder cannot be entered, in a two-way root.
    #[tokio::test]
    async fn two_way_events_leave_unreadable_paths_alone() {
        use std::os::unix::fs::PermissionsExt;
        let f = MovedFixture::new(false, "123").await;
        f.place("ft", Some(&["0", "123", "fd"]));
        f.place("fd", IN_ROOT);
        let folder = f.root.path().join("d");
        if !make_unreadable(&folder) {
            return;
        }
        let local = f.engine.sync_local_change(0, "d/t.txt").await;
        let ev = super::RemoteEvent {
            event_type: "ITEM_TRASH".into(),
            box_id: Some("ft".into()),
            name: Some("t.txt".into()),
            parent_id: Some("fd".into()),
        };
        let remote = f.engine.sync_remote_change(0, &ev).await;
        // A file below a folder that is deleted on Box child by child.
        let row = state::get_by_path(&f.engine.pool, 0, "d/t.txt")
            .await
            .unwrap()
            .expect("the row must stay");
        let child = f
            .engine
            .delete_remote_entry(f.root.path(), &row, false)
            .await;
        std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(0o755)).unwrap();

        assert!(local.is_err(), "{local:?}");
        assert!(remote.is_err(), "{remote:?}");
        assert!(child.is_err(), "{child:?}");
        assert_eq!(f.writes(), Vec::<String>::new());
        assert_eq!(f.tracked().await, ["d", "d/t.txt"]);
    }

    /// The Box deletes a pass over root 0 plans when `tracked` files are in
    /// the DB and on Box.
    async fn planned_box_deletes(
        engine: &SyncEngine,
        tracked: &[&str],
    ) -> anyhow::Result<Vec<String>> {
        let db: Vec<SyncEntry> = tracked.iter().map(|p| entry(p)).collect();
        let remote = tracked
            .iter()
            .map(|p| remote_entry(p, "b", "2025-01-01T00:00:00Z"))
            .collect();
        let none = super::UnsyncedDirs::new();
        let plan = engine
            .plan_root(0, &default_filter(), &db, remote, &none, &[])
            .await?;
        Ok(plan
            .actions
            .into_iter()
            .filter_map(|a| match a {
                super::SyncAction::DeleteRemote { relative_path, .. } => Some(relative_path),
                _ => None,
            })
            .collect())
    }

    fn box_item(item_type: &str, name: &str) -> crate::box_api::types::BoxItem {
        serde_json::from_value(serde_json::json!({
            "type": item_type, "id": format!("id-{name}"), "name": name, "size": 7,
        }))
        .unwrap()
    }

    /// One listed Box folder: synced paths, skipped paths with kind and
    /// `outside_rules`, subfolders to enter with `outside_rules`, and
    /// whether it holds unsynced items.
    type Sorted = (
        Vec<String>,
        Vec<(String, super::RemoteKind, bool)>,
        Vec<(String, bool)>,
        bool,
    );

    fn sorted_items(
        path: &str,
        outside_rules: bool,
        exclude: &[&str],
        collect_skipped: bool,
        items: &[crate::box_api::types::BoxItem],
    ) -> Sorted {
        let folder = super::RemoteFolder {
            box_id: "9".into(),
            path: path.into(),
            outside_rules,
        };
        let filter = super::PathFilter::new(&root_cfg(&[], exclude), super::Side::Remote);
        let l = super::sort_folder_items(items, folder, &filter, collect_skipped);
        (
            l.entries.into_iter().map(|e| e.relative_path).collect(),
            l.skipped
                .into_iter()
                .map(|s| (s.relative_path, s.kind, s.outside_rules))
                .collect(),
            l.subfolders
                .into_iter()
                .map(|f| (f.path, f.outside_rules))
                .collect(),
            l.holds_unsynced,
        )
    }

    #[test]
    fn box_items_outside_the_rules_are_collected_on_request() {
        use super::RemoteKind::{File, Folder, WebLink};
        let items = [
            box_item("folder", "in"),
            box_item("file", "in.txt"),
            box_item("web_link", "link"),
            box_item("folder", "old"),
            box_item("file", "x.lnk"),
            box_item("web_link", "y.lnk"),
            box_item("hologram", "h"),
            box_item("hologram", "h.lnk"),
        ];
        let exclude = ["old", "*.lnk"];
        let entries = vec!["in".to_string(), "in.txt".to_string()];
        assert_eq!(
            sorted_items("", false, &exclude, false, &items),
            (
                entries.clone(),
                vec![("link".into(), WebLink, false)],
                vec![("in".into(), false)],
                true
            )
        );
        assert_eq!(
            sorted_items("", false, &exclude, true, &items),
            (
                entries,
                vec![
                    ("link".into(), WebLink, false),
                    ("old".into(), Folder, true),
                    ("x.lnk".into(), File, true),
                    ("y.lnk".into(), WebLink, true),
                ],
                vec![("in".into(), false), ("old".into(), true)],
                true
            )
        );
    }

    #[test]
    fn content_of_a_skipped_box_folder_never_syncs() {
        use super::RemoteKind::{File, Folder, WebLink};
        // The rules would select every one of these paths.
        let items = [
            box_item("folder", "d"),
            box_item("file", "f"),
            box_item("web_link", "l"),
            box_item("hologram", "h"),
        ];
        assert_eq!(
            sorted_items("old", true, &[], true, &items),
            (
                vec![],
                vec![
                    ("old/d".into(), Folder, true),
                    ("old/f".into(), File, true),
                    ("old/l".into(), WebLink, true),
                ],
                vec![("old/d".into(), true)],
                false
            )
        );
    }

    fn skipped_item(path: &str, outside_rules: bool) -> super::SkippedRemote {
        super::SkippedRemote {
            relative_path: path.into(),
            box_id: "s".into(),
            kind: super::RemoteKind::WebLink,
            size: 0,
            outside_rules,
        }
    }

    /// The paths of the `TrashRemote` actions a pass over root 0 plans, after
    /// checking that they come before all others.
    async fn planned_trash(engine: &SyncEngine) -> Vec<String> {
        let remote = vec![remote_entry("gone.txt", "b", "2025-01-01T00:00:00Z")];
        let skipped = [skipped_item("in", false), skipped_item("out", true)];
        let actions = engine
            .plan_root(
                0,
                &default_filter(),
                &[entry("gone.txt")],
                remote,
                &super::UnsyncedDirs::new(),
                &skipped,
            )
            .await
            .unwrap()
            .actions;
        let trash: Vec<String> = actions
            .iter()
            .map_while(|a| match a {
                super::SyncAction::TrashRemote { relative_path, .. } => Some(relative_path.clone()),
                _ => None,
            })
            .collect();
        let rest = &actions[trash.len()..];
        // The new local file and the Box delete.
        assert_eq!(rest.len(), 2, "{actions:?}");
        assert!(
            !rest
                .iter()
                .any(|a| matches!(a, super::SyncAction::TrashRemote { .. })),
            "{actions:?}"
        );
        trash
    }

    #[tokio::test]
    async fn trash_actions_come_first_and_only_in_upload_roots() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let p = root.path();
        std::fs::write(p.join("new.txt"), b"n").unwrap();
        let both = targeted_engine(p, tokens.path(), &[], &[], mem_pool().await);
        assert!(planned_trash(&both).await.is_empty());

        // Without a filter file only the web link inside the rules goes.
        let mut upload = upload_engine(p, tokens.path(), mem_pool().await);
        assert_eq!(planned_trash(&upload).await, ["in"]);
        upload.config.sync[0].filter_file = Some("filter.txt".into());
        assert_eq!(planned_trash(&upload).await, ["in", "out"]);
    }

    #[tokio::test]
    async fn trashed_box_item_is_forgotten_with_everything_below() {
        let tokens = tempfile::tempdir().unwrap();
        let pool = mem_pool().await;
        for path in ["old", "old/a", "old/b/c", "old-too", "x"] {
            state::upsert(&pool, &entry(path)).await.unwrap();
        }
        let engine = offline_engine(pool.clone(), tokens.path());
        engine.forget_at_and_below(0, "old").await.unwrap();
        let mut left: Vec<String> = state::get_all_for_root(&pool, 0)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.relative_path)
            .collect();
        left.sort();
        assert_eq!(left, ["old-too", "x"]);
    }

    /// The share was unmounted after the first check of an event.
    #[tokio::test]
    async fn event_delete_checks_the_folder_again() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let p = root.path();
        let pool = mem_pool().await;
        state::upsert(&pool, &entry("a.txt")).await.unwrap();
        let upload = upload_engine(p, tokens.path(), pool.clone());
        let both_pool = mem_pool().await;
        state::upsert(&both_pool, &entry("a.txt")).await.unwrap();
        let both = targeted_engine(p, tokens.path(), &[], &[], both_pool.clone());
        let delete = super::SyncAction::DeleteRemote {
            relative_path: "a.txt".into(),
            box_id: "b".into(),
            etag: None,
            is_dir: false,
        };
        let record = super::SyncAction::RecordSynced {
            relative_path: "a.txt".into(),
        };

        let in_root = serde_json::json!({
            "id": "b", "name": "a.txt", "size": 1, "parent": {"id": "123"},
            "path_collection": {"entries": [{"id": "0"}, {"id": "123"}]}
        });
        *upload.client.test_files.lock().unwrap() =
            Some([("b".into(), serde_json::from_value(in_root).unwrap())].into());

        std::fs::write(p.join("b.txt"), b"b").unwrap();
        for engine in [&upload, &both] {
            assert!(engine.event_action_allowed(0, &delete, None).await.unwrap());
        }

        std::fs::remove_file(p.join("b.txt")).unwrap();
        assert!(upload.event_action_allowed(0, &record, None).await.unwrap());
        for (engine, pool) in [(&upload, &pool), (&both, &both_pool)] {
            assert!(!state::is_suspended(pool, 0).await.unwrap());
            assert!(!engine.event_action_allowed(0, &delete, None).await.unwrap());
            assert!(state::is_suspended(pool, 0).await.unwrap());
        }
    }

    /// Root on Box folder `box_root` that tracks the folder "d" (Box ID
    /// "fd") with the file "d/t.txt" ("ft"). Both exist locally, next to
    /// "keep.txt". Box answers come from `place`, changes are only listed.
    struct MovedFixture {
        root: tempfile::TempDir,
        _tokens: tempfile::TempDir,
        engine: SyncEngine,
    }

    impl MovedFixture {
        async fn new(upload_only: bool, box_root: &str) -> Self {
            let root = tempfile::tempdir().unwrap();
            let tokens = tempfile::tempdir().unwrap();
            let pool = tracked_folder(root.path(), b"t", None).await;
            std::fs::write(root.path().join("keep.txt"), b"k").unwrap();
            let mut engine = upload_engine(root.path(), tokens.path(), pool);
            engine.config.sync[0].box_folder_id = box_root.into();
            if !upload_only {
                engine.config.sync[0].direction_raw = None;
            }
            *engine.client.test_files.lock().unwrap() = Some(Default::default());
            *engine.client.test_folder_info.lock().unwrap() = Some(Default::default());
            *engine.client.test_writes.lock().unwrap() = Some(Vec::new());
            Self {
                root,
                _tokens: tokens,
                engine,
            }
        }

        /// Put a Box item ("fd" is the folder, any other ID a file) into the
        /// folders `above`, outermost first; `None` for an answer without a
        /// path. A file has the content of the last sync.
        fn place(&self, id: &str, above: Option<&[&str]>) {
            let name = match id {
                "fd" => "d",
                "ft" => "t.txt",
                other => &format!("{other}.txt"),
            };
            self.place_as(id, name, above);
        }

        /// Like `place`, for an item with this name on Box. The folders above
        /// have the names given to them before ("fd": "d", others: their ID).
        fn place_as(&self, id: &str, name: &str, above: Option<&[&str]>) {
            let mut info = serde_json::json!({
                "id": id, "name": name, "size": 1, "sha1": "x", "item_status": "active"
            });
            if let Some(above) = above {
                let folders = self.engine.client.test_folder_info.lock().unwrap();
                let name_of = |id: &str| match folders.as_ref().unwrap().get(id) {
                    Some(folder) => folder.name.clone(),
                    None if id == "fd" => "d".to_string(),
                    None => id.to_string(),
                };
                let entries: Vec<_> = above
                    .iter()
                    .map(|a| serde_json::json!({"id": a, "name": name_of(a)}))
                    .collect();
                info["parent"] = serde_json::json!({"id": above.last().unwrap()});
                info["path_collection"] = serde_json::json!({ "entries": entries });
            }
            let client = &self.engine.client;
            if id == "fd" {
                let mut folders = client.test_folder_info.lock().unwrap();
                let folder = serde_json::from_value(info).unwrap();
                folders.as_mut().unwrap().insert(id.into(), folder);
            } else {
                let mut files = client.test_files.lock().unwrap();
                let file = serde_json::from_value(info).unwrap();
                files.as_mut().unwrap().insert(id.into(), file);
            }
        }

        /// These placed files have the content "from box".
        fn place_from_box(&self, ids: &[&str]) {
            let mut files = self.engine.client.test_files.lock().unwrap();
            for id in ids {
                files.as_mut().unwrap().get_mut(*id).unwrap().sha1 = Some(FROM_BOX.into());
            }
        }

        fn delete_locally(&self, path: &str) {
            let path = self.root.path().join(path);
            if path.is_dir() {
                std::fs::remove_dir_all(path).unwrap();
            } else {
                std::fs::remove_file(path).unwrap();
            }
        }

        async fn local_change(&self, path: &str) {
            self.engine.sync_local_change(0, path).await.unwrap();
        }

        /// Box reports a change of the file `id` named `name` in "fd".
        async fn box_change(&self, id: &str, name: &str) {
            let ev = super::RemoteEvent {
                event_type: "ITEM_UPLOAD".into(),
                box_id: Some(id.into()),
                name: Some(name.into()),
                parent_id: Some("fd".into()),
            };
            self.engine.sync_remote_change(0, &ev).await.unwrap();
        }

        /// A full pass that finds `folders` on Box.
        async fn full_pass(&self, folders: &[(&str, Vec<crate::box_api::types::BoxItem>)]) {
            *self.engine.client.test_folders.lock().unwrap() = Some(
                folders
                    .iter()
                    .map(|(id, items)| (id.to_string(), items.clone()))
                    .collect(),
            );
            self.engine.sync_root(0).await.unwrap();
        }

        /// The changes made on Box since the last call.
        fn writes(&self) -> Vec<String> {
            let mut writes = self.engine.client.test_writes.lock().unwrap();
            std::mem::take(writes.as_mut().unwrap())
        }

        async fn tracked(&self) -> Vec<String> {
            let rows = state::get_all_for_root(&self.engine.pool, 0).await.unwrap();
            let mut paths: Vec<String> = rows.into_iter().map(|e| e.relative_path).collect();
            paths.sort();
            paths
        }
    }

    /// Moves the content of a folder away and back, like an unmount and a
    /// mount of the file system behind it.
    #[derive(Clone)]
    struct Share {
        root: std::path::PathBuf,
        aside: std::path::PathBuf,
    }

    impl Share {
        fn move_all(from: &Path, to: &Path) {
            for name in names_in(from) {
                std::fs::rename(from.join(&name), to.join(&name)).unwrap();
            }
        }

        fn unmount(&self) {
            Self::move_all(&self.root, &self.aside);
        }

        fn mount(&self) {
            assert!(names_in(&self.root).is_empty(), "written while unmounted");
            Self::move_all(&self.aside, &self.root);
        }
    }

    /// A two-way root that tracks "d/t.txt". On Box "d/t.txt" was changed, and
    /// "a.txt" and "n/b.txt" are new. The first download ends after the share
    /// was unmounted; its ID goes to the returned list, like every later one.
    async fn unmount_during_download() -> (
        MovedFixture,
        Share,
        tempfile::TempDir,
        std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    ) {
        let f = MovedFixture::new(false, "123").await;
        f.delete_locally("keep.txt");
        f.place("ft", Some(&["0", "123", "fd"]));
        f.place_as("a", "a.txt", IN_ROOT);
        f.place_as("b", "b.txt", Some(&["0", "123", "fn"]));
        for file in ["ft", "a", "b"] {
            let mut files = f.engine.client.test_files.lock().unwrap();
            files.as_mut().unwrap().get_mut(file).unwrap().sha1 = Some(FROM_BOX.into());
        }
        let aside = tempfile::tempdir().unwrap();
        let share = Share {
            root: f.root.path().to_path_buf(),
            aside: aside.path().to_path_buf(),
        };
        let fetched = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (share_in_hook, list) = (share.clone(), fetched.clone());
        *f.engine.client.test_content.lock().unwrap() = Some(Box::new(move |id| {
            let mut list = list.lock().unwrap();
            if list.is_empty() {
                share_in_hook.unmount();
            }
            list.push(id.to_string());
            b"from box".to_vec()
        }));
        (f, share, aside, fetched)
    }

    fn changed_box_folders() -> Vec<(&'static str, Vec<crate::box_api::types::BoxItem>)> {
        let item = |kind: &str, id: &str, name: &str| {
            serde_json::from_value(serde_json::json!({
                "type": kind, "id": id, "name": name, "size": 8, "sha1": FROM_BOX
            }))
            .unwrap()
        };
        vec![
            (
                "123",
                vec![
                    item("file", "a", "a.txt"),
                    item("folder", "fd", "d"),
                    item("folder", "fn", "n"),
                ],
            ),
            ("fd", vec![item("file", "ft", "t.txt")]),
            ("fn", vec![item("file", "b", "b.txt")]),
        ]
    }

    impl MovedFixture {
        fn box_lists(&self, folders: Vec<(&str, Vec<crate::box_api::types::BoxItem>)>) {
            *self.engine.client.test_folders.lock().unwrap() = Some(
                folders
                    .into_iter()
                    .map(|(id, items)| (id.to_string(), items))
                    .collect(),
            );
        }

        /// The rows with what a wrong record or a failure would change.
        async fn rows(&self) -> Vec<(String, String, Option<String>, Option<String>)> {
            let rows = state::get_all_for_root(&self.engine.pool, 0).await.unwrap();
            rows.into_iter()
                .map(|e| (e.relative_path, e.sync_status, e.remote_sha1, e.last_error))
                .collect()
        }

        /// The state after the changes of `changed_box_folders` arrived.
        async fn assert_has_the_box_changes(&self) {
            let p = self.root.path();
            for path in ["a.txt", "d/t.txt", "n/b.txt"] {
                assert_eq!(std::fs::read(p.join(path)).unwrap(), b"from box", "{path}");
            }
            let all = ["a.txt", "d", "d/t.txt", "n", "n/b.txt"];
            assert_eq!(self.tracked().await, all);
        }
    }

    /// The share is unmounted while a full pass downloads. A file written
    /// into the empty mount point would make the root look mounted, and the
    /// next pass would delete every other file on Box.
    #[tokio::test]
    async fn pass_writes_nothing_into_a_root_unmounted_during_a_download() {
        let (f, share, _aside, fetched) = unmount_during_download().await;
        f.box_lists(changed_box_folders());
        let before = f.rows().await;

        let out = f.engine.sync_root(0).await;
        assert!(out.is_err(), "{out:?}");
        assert_eq!(names_in(f.root.path()), Vec::<String>::new());
        assert_eq!(fetched.lock().unwrap().len(), 1, "the pass must stop");
        assert_eq!(f.rows().await, before);

        // The share is back before the next pass: that one does it all.
        share.mount();
        f.engine.sync_root(0).await.unwrap();
        f.assert_has_the_box_changes().await;
        assert_eq!(f.writes(), Vec::<String>::new());
    }

    /// The same for an event. Box does not send it again, so a full pass has
    /// to find the change once the share is back.
    #[tokio::test]
    async fn event_writes_nothing_into_a_root_unmounted_during_a_download() {
        for (id, name, parent) in [("a", "a.txt", "123"), ("ft", "t.txt", "fd")] {
            let (f, share, _aside, _) = unmount_during_download().await;
            f.box_lists(changed_box_folders());
            let before = f.rows().await;
            let ev = super::RemoteEvent {
                event_type: "ITEM_UPLOAD".into(),
                box_id: Some(id.into()),
                name: Some(name.into()),
                parent_id: Some(parent.into()),
            };
            let out = f.engine.sync_remote_change(0, &ev).await;
            assert!(out.is_err(), "{name}: {out:?}");
            assert_eq!(names_in(f.root.path()), Vec::<String>::new(), "{name}");
            assert_eq!(f.rows().await, before, "{name}");

            // Still unmounted: the next pass suspends the root.
            f.engine.sync_root(0).await.unwrap();
            assert!(state::is_suspended(&f.engine.pool, 0).await.unwrap());
            assert_eq!(f.rows().await, before, "{name}");
            let deletes = |w: &String| w.starts_with("delete");
            assert!(!f.writes().iter().any(deletes), "{name}");

            share.mount();
            let resumed = f.engine.resume_root(0).await.unwrap();
            assert!(matches!(resumed, super::ResumeOutcome::Resumed));
            f.engine.sync_root(0).await.unwrap();
            f.assert_has_the_box_changes().await;
        }
    }

    /// The folder of a file deleted on Box cannot be entered: whether the file
    /// is there is unknown, so its row stays and the next pass tries again.
    #[tokio::test]
    async fn local_delete_of_an_unreadable_path_keeps_the_row() {
        use std::os::unix::fs::PermissionsExt;
        for trash in [None, Some("trash")] {
            let mut f = MovedFixture::new(false, "123").await;
            let outside = tempfile::tempdir().unwrap();
            f.engine.config.sync[0].remote_trash_path = trash.map(|name| outside.path().join(name));
            let folder = f.root.path().join("d");
            if !make_unreadable(&folder) {
                return;
            }
            let delete = super::SyncAction::DeleteLocal {
                relative_path: "d/t.txt".into(),
            };
            let out = f
                .engine
                .execute_single_action(0, &delete, f.root.path(), None, None)
                .await;
            std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(0o755)).unwrap();
            assert!(out.is_err(), "{trash:?}: {out:?}");
            assert_eq!(f.tracked().await, ["d", "d/t.txt"], "{trash:?}");

            // A path that is really gone loses its row.
            f.delete_locally("d/t.txt");
            f.engine
                .execute_single_action(0, &delete, f.root.path(), None, None)
                .await
                .unwrap();
            assert_eq!(f.tracked().await, ["d"], "{trash:?}");
        }
    }

    /// A folder was trashed on Box while a file in it cannot be read locally.
    #[tokio::test]
    async fn box_folder_trash_event_keeps_an_unreadable_file() {
        let f = MovedFixture::new(false, "123").await;
        let file = f.root.path().join("d/t.txt");
        if !make_unreadable(&file) {
            return;
        }
        let ev = super::RemoteEvent {
            event_type: "ITEM_TRASH".into(),
            box_id: Some("fd".into()),
            name: Some("d".into()),
            parent_id: Some("123".into()),
        };
        f.engine.sync_remote_change(0, &ev).await.unwrap();
        assert!(file.is_file());
        assert_eq!(f.tracked().await, ["d", "d/t.txt"]);
        assert_eq!(f.writes(), Vec::<String>::new());
    }

    /// "d" was moved out of the root on Box while "d/t.txt" cannot be read.
    /// The row of "d" stays, so new files in it wait: sent to the tracked
    /// folder they would leave the root, and the next pass would delete them
    /// locally.
    #[tokio::test]
    async fn new_files_wait_while_their_folder_cannot_be_dropped() {
        use std::os::unix::fs::PermissionsExt;
        let f = MovedFixture::new(false, "123").await;
        f.delete_locally("keep.txt");
        let d = f.root.path().join("d");
        std::fs::create_dir(d.join("sub")).unwrap();
        for new in ["new.txt", "sub/new.txt"] {
            std::fs::write(d.join(new), b"new").unwrap();
        }
        if !make_unreadable(&d.join("t.txt")) {
            return;
        }
        f.place("fd", OUTSIDE);
        for pass in 1..=2 {
            f.full_pass(&[("123", vec![])]).await;
            assert_eq!(f.writes(), Vec::<String>::new(), "pass {pass}");
            assert_eq!(f.tracked().await, ["d", "d/t.txt"], "pass {pass}");
            for kept in ["t.txt", "new.txt", "sub/new.txt"] {
                assert!(d.join(kept).is_file(), "{kept}, pass {pass}");
            }
        }

        let readable = std::fs::Permissions::from_mode(0o644);
        std::fs::set_permissions(d.join("t.txt"), readable).unwrap();
        f.full_pass(&[("123", vec![])]).await;
        let mut uploads = f.writes();
        uploads.retain(|w| w.starts_with("upload"));
        assert_eq!(
            uploads,
            ["upload new.txt to new-d", "upload new.txt to new-sub"]
        );
        assert!(!d.join("t.txt").exists());
        assert!(d.join("new.txt").is_file() && d.join("sub/new.txt").is_file());
    }

    /// The same when all can be read, but a file in "d/sub" cannot be deleted
    /// locally: that shows only while the pass runs.
    #[tokio::test]
    async fn new_files_wait_after_a_failed_local_delete() {
        use std::os::unix::fs::PermissionsExt;
        let set_mode = |path: &Path, mode| {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        let f = MovedFixture::new(false, "123").await;
        f.delete_locally("keep.txt");
        let d = f.root.path().join("d");
        let sub = d.join("sub");
        std::fs::create_dir(&sub).unwrap();
        std::fs::write(sub.join("t2.txt"), b"t").unwrap();
        let mut folder = folder_entry("d/sub");
        folder.box_id = Some("fs".into());
        let mut t2 = entry("d/sub/t2.txt");
        t2.box_id = Some("f2".into());
        t2.local_sha1 = Some(
            crate::util::hash::compute_sha1(&sub.join("t2.txt"))
                .await
                .unwrap(),
        );
        for row in [folder, t2] {
            state::upsert(&f.engine.pool, &row).await.unwrap();
        }
        std::fs::create_dir_all(d.join("n/m")).unwrap();
        for new in ["new.txt", "n/new.txt"] {
            std::fs::write(d.join(new), b"new").unwrap();
        }
        set_mode(&sub, 0o555);
        if std::fs::write(sub.join("probe"), b"").is_ok() {
            return; // running as root
        }
        f.place("fd", OUTSIDE);
        for pass in 1..=2 {
            f.full_pass(&[("123", vec![])]).await;
            assert_eq!(f.writes(), Vec::<String>::new(), "pass {pass}");
            assert_eq!(f.tracked().await, ["d", "d/sub", "d/sub/t2.txt"]);
            for kept in ["new.txt", "n/new.txt", "sub/t2.txt"] {
                assert!(d.join(kept).is_file(), "{kept}, pass {pass}");
            }
        }

        set_mode(&sub, 0o755);
        f.full_pass(&[("123", vec![])]).await;
        assert_eq!(
            f.writes(),
            [
                "create folder d in 123",
                "create folder n in new-d",
                "upload new.txt to new-d",
                "create folder m in new-n",
                "upload new.txt to new-n",
            ]
        );
        assert!(!sub.exists());
        assert!(d.join("new.txt").is_file() && d.join("n/new.txt").is_file());
    }

    /// The same folder with a change reported by the local watcher. The full
    /// pass handles it, whatever the moved folder holds under that name.
    #[tokio::test]
    async fn new_file_event_leaves_a_folder_moved_out_of_a_two_way_root() {
        let new_file = |sha1: &str| {
            let item = serde_json::json!({
                "type": "file", "id": "n", "name": "new.txt", "size": 3, "sha1": sha1
            });
            serde_json::from_value(item).unwrap()
        };
        for moved in [true, false] {
            let f = MovedFixture::new(false, "123").await;
            let new = f.root.path().join("d/new.txt");
            std::fs::write(&new, b"new").unwrap();
            let same = crate::util::hash::compute_sha1(&new).await.unwrap();
            f.place("fd", if moved { OUTSIDE } else { IN_ROOT });
            if !moved {
                f.box_lists(vec![("fd", vec![])]);
                f.local_change("d/new.txt").await;
                assert_eq!(f.writes(), ["upload new.txt to fd"]);
                continue;
            }
            f.place_as("n", "new.txt", IN_MOVED_D);
            *f.engine.client.test_content.lock().unwrap() =
                Some(Box::new(|_| b"from box".to_vec()));
            for listed in [vec![], vec![new_file(&same)], vec![new_file("other")]] {
                f.box_lists(vec![("fd", listed.clone())]);
                f.local_change("d/new.txt").await;
                assert_eq!(f.writes(), Vec::<String>::new(), "{listed:?}");
                assert_eq!(f.tracked().await, ["d", "d/t.txt"], "{listed:?}");
                assert_eq!(names_in(&f.root.path().join("d")), ["new.txt", "t.txt"]);
            }
            std::fs::create_dir(f.root.path().join("d/sub")).unwrap();
            f.local_change("d/sub").await;
            assert_eq!(f.writes(), Vec::<String>::new());
        }
    }

    /// Box answers, but the path of the receiving folder does not reach the
    /// top or is missing. A two-way root sends the new file, as only a clear
    /// answer holds it back; an upload-only root needs the confirmation.
    #[tokio::test]
    async fn new_file_event_with_an_incomplete_box_path() {
        const NOT_FROM_TOP: Option<&[&str]> = Some(&["888"]);
        for upload_only in [false, true] {
            for above in [None, NOT_FROM_TOP] {
                let f = MovedFixture::new(upload_only, "123").await;
                std::fs::write(f.root.path().join("d/new.txt"), b"new").unwrap();
                f.box_lists(vec![("fd", vec![])]);
                f.place("fd", above);
                f.local_change("d/new.txt").await;
                let sent: &[&str] = if upload_only {
                    &[]
                } else {
                    &["upload new.txt to fd"]
                };
                assert_eq!(f.writes(), sent, "{upload_only}, {above:?}");
            }
        }
    }

    /// What still holds a new file of a two-way root back: a clear answer for
    /// one of two receiving folders, or no answer at all.
    #[tokio::test]
    async fn new_file_event_waits_for_a_clear_or_failed_answer() {
        let incomplete: Option<&[&str]> = None;
        // "d/sub" is not tracked, so "d" would receive it as well.
        for (d, deep) in [(incomplete, OUTSIDE), (OUTSIDE, incomplete)] {
            let f = MovedFixture::new(false, "123").await;
            std::fs::create_dir_all(f.root.path().join("d/sub/deep")).unwrap();
            std::fs::write(f.root.path().join("d/sub/deep/new.txt"), b"new").unwrap();
            let mut row = folder_entry("d/sub/deep");
            row.box_id = Some("fdeep".into());
            state::upsert(&f.engine.pool, &row).await.unwrap();
            f.box_lists(vec![("fdeep", vec![])]);
            f.place("fd", deep);
            {
                let mut folders = f.engine.client.test_folder_info.lock().unwrap();
                let folders = folders.as_mut().unwrap();
                let mut folder = folders.remove("fd").unwrap();
                (folder.id, folder.name) = ("fdeep".into(), "deep".into());
                folders.insert("fdeep".into(), folder);
            }
            f.place("fd", d);
            f.local_change("d/sub/deep/new.txt").await;
            assert_eq!(f.writes(), Vec::<String>::new(), "{d:?}, {deep:?}");
        }

        let f = MovedFixture::new(false, "123").await;
        std::fs::write(f.root.path().join("d/new.txt"), b"new").unwrap();
        f.box_lists(vec![("fd", vec![])]);
        *f.engine.client.test_folder_info.lock().unwrap() = None;
        f.local_change("d/new.txt").await;
        assert_eq!(f.writes(), Vec::<String>::new());
    }

    /// The folder is there, but holds nothing the walk takes.
    #[tokio::test]
    async fn plan_for_a_root_with_only_a_link_fails() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink("elsewhere", root.path().join("link")).unwrap();
        let engine = targeted_engine(root.path(), tokens.path(), &[], &[], mem_pool().await);
        let error = planned_box_deletes(&engine, &["a.txt"]).await.unwrap_err();
        assert!(error.to_string().contains("empty or missing"), "{error}");
    }

    /// Put a symbolic link, or else a FIFO, at `path`.
    fn make_unsynced(path: &Path, link: bool) {
        if link {
            std::os::unix::fs::symlink("elsewhere", path).unwrap();
        } else {
            let made = std::process::Command::new("mkfifo").arg(path).status();
            assert!(made.unwrap().success());
        }
    }

    /// An empty mount point that holds only what the local walk skips is as
    /// empty as any other: the root is suspended and nothing goes on Box.
    #[tokio::test]
    async fn root_with_only_unsynced_items_is_suspended() {
        use super::MissingCheck;
        for (upload_only, link, by_event) in [
            (true, true, true),
            (true, true, false),
            (true, false, true),
            (true, false, false),
            (false, true, true),
            (false, true, false),
            (false, false, true),
            (false, false, false),
        ] {
            let case = format!("upload-only {upload_only}, link {link}, event {by_event}");
            let f = MovedFixture::new(upload_only, "123").await;
            f.delete_locally("keep.txt");
            f.delete_locally("d");
            make_unsynced(&f.root.path().join("left"), link);
            f.place("fd", IN_ROOT);
            f.place("ft", IN_D);
            f.box_lists(vec![
                ("123", vec![box_folder("fd", "d")]),
                (
                    "fd",
                    vec![
                        serde_json::from_value(serde_json::json!({
                            "type": "file", "id": "ft", "name": "t.txt", "size": 1, "sha1": "x"
                        }))
                        .unwrap(),
                    ],
                ),
            ]);
            if by_event {
                f.box_change("ft", "t.txt").await;
            } else {
                let _ = f.engine.sync_root(0).await;
            }
            assert_eq!(f.writes(), Vec::<String>::new(), "{case}");
            assert!(
                state::is_suspended(&f.engine.pool, 0).await.unwrap(),
                "{case}"
            );
            if upload_only {
                let check = f.engine.check_missing(0).await.unwrap();
                assert!(
                    matches!(check, MissingCheck::NoContent(_)),
                    "{case}: {check:?}"
                );
            }
            assert_eq!(f.tracked().await, ["d", "d/t.txt"], "{case}");
        }
    }

    /// A new folder and a conflict copy, with the root folder empty or gone.
    #[tokio::test]
    async fn no_folder_or_conflict_copy_goes_into_an_unmounted_root() {
        use super::SyncAction;
        for gone in [false, true] {
            let (f, share, _aside, _) = unmount_during_download().await;
            let before = f.rows().await;
            let conflict = SyncAction::Conflict {
                relative_path: "d/t.txt".into(),
                box_id: "ft".into(),
            };
            let create = SyncAction::CreateLocalDir {
                relative_path: "n".into(),
            };
            let folder = super::RemoteEntry {
                is_dir: true,
                ..remote_entry("n", "fn", "2025-01-01T00:00:00Z")
            };
            let p = f.root.path();
            // The hook unmounts the share during this download.
            let out = f
                .engine
                .execute_single_action(0, &conflict, p, None, None)
                .await;
            assert!(out.is_err(), "{out:?}");
            assert_eq!(names_in(p), Vec::<String>::new());
            if gone {
                std::fs::remove_dir(p).unwrap();
            }
            for (action, remote) in [(&conflict, None), (&create, Some(&folder))] {
                let out = f
                    .engine
                    .execute_single_action(0, action, p, remote, None)
                    .await;
                assert!(out.is_err(), "{action:?}: {out:?}");
            }
            assert_eq!(p.exists(), !gone);
            assert_eq!(f.rows().await, before);
            if gone {
                std::fs::create_dir(p).unwrap();
            }
            share.mount();
        }
    }

    /// A two-way root that tracks nothing and has an empty folder. The folders
    /// of `changed_box_folders` are on Box; the download number `unmount_at`
    /// ends after the share was unmounted.
    async fn unmount_during_first_sync(
        unmount_at: usize,
    ) -> (MovedFixture, Share, tempfile::TempDir) {
        let (f, share, aside, _) = unmount_during_download().await;
        f.delete_locally("d");
        f.engine.forget_at_and_below(0, "d").await.unwrap();
        f.box_lists(changed_box_folders());
        let (share_in_hook, mut count) = (share.clone(), 0);
        *f.engine.client.test_content.lock().unwrap() = Some(Box::new(move |_| {
            count += 1;
            if count == unmount_at {
                share_in_hook.unmount();
            }
            b"from box".to_vec()
        }));
        (f, share, aside)
    }

    /// Order of the pass: "a.txt", the folders "d" and "n", "d/t.txt",
    /// "n/b.txt".
    #[tokio::test]
    async fn first_sync_stops_when_the_share_goes_away() {
        for (unmount_at, tracked) in [
            (2, vec!["a.txt", "d", "n"]),
            (3, vec!["a.txt", "d", "d/t.txt", "n"]),
        ] {
            let (f, share, _aside) = unmount_during_first_sync(unmount_at).await;
            let out = f.engine.sync_root(0).await;
            assert!(out.is_err(), "{unmount_at}: {out:?}");
            assert_eq!(names_in(f.root.path()), Vec::<String>::new());
            assert_eq!(f.tracked().await, tracked);

            share.mount();
            f.engine.sync_root(0).await.unwrap();
            f.assert_has_the_box_changes().await;
            assert_eq!(f.writes(), Vec::<String>::new());
        }
    }

    /// A folder made by the pass is content too.
    #[tokio::test]
    async fn first_sync_stops_after_a_folder_only() {
        let (f, share, _aside) = unmount_during_first_sync(1).await;
        let mut folders = changed_box_folders();
        folders[0].1.remove(0); // "a.txt"
        f.box_lists(folders);
        let out = f.engine.sync_root(0).await;
        assert!(out.is_err(), "{out:?}");
        assert_eq!(names_in(f.root.path()), Vec::<String>::new());
        assert_eq!(f.tracked().await, ["d", "n"]);

        share.mount();
        f.box_lists(changed_box_folders());
        f.engine.sync_root(0).await.unwrap();
        f.assert_has_the_box_changes().await;
        assert_eq!(f.writes(), Vec::<String>::new());
    }

    /// Nothing is tracked yet, but the folder held a file when the pass or
    /// the event began.
    #[tokio::test]
    async fn first_sync_of_a_folder_with_files_stops_when_it_goes_away() {
        for event in [false, true] {
            let (f, share, _aside) = unmount_during_first_sync(1).await;
            std::fs::write(f.root.path().join("keep.txt"), b"k").unwrap();
            let out = if event {
                f.engine
                    .sync_remote_change(0, &new_box_file("a", "a.txt"))
                    .await
            } else {
                f.engine.sync_root(0).await
            };
            assert!(out.is_err(), "event {event}: {out:?}");
            assert_eq!(names_in(f.root.path()), Vec::<String>::new());
            assert_eq!(f.tracked().await, Vec::<String>::new());
            share.mount();
            assert_eq!(names_in(f.root.path()), ["keep.txt"]);
        }
    }

    /// A two-way root that tracks the files `names`, each with its name as
    /// Box ID and content; the Box folder is empty.
    async fn deleted_on_box(names: &[&str], trash: Option<&Path>) -> MovedFixture {
        let mut f = MovedFixture::new(false, "123").await;
        f.delete_locally("keep.txt");
        f.delete_locally("d");
        f.engine.forget_at_and_below(0, "d").await.unwrap();
        f.engine.config.sync[0].remote_trash_path = trash.map(Path::to_path_buf);
        for name in names {
            let path = f.root.path().join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, name).unwrap();
            let mut row = entry(name);
            row.box_id = Some((*name).into());
            row.local_sha1 = Some(crate::util::hash::compute_sha1(&path).await.unwrap());
            state::upsert(&f.engine.pool, &row).await.unwrap();
        }
        if names.iter().any(|name| name.starts_with("d/")) {
            let mut d = folder_entry("d");
            d.box_id = Some("fd".into());
            state::upsert(&f.engine.pool, &d).await.unwrap();
        }
        f.box_lists(vec![("123", Vec::new())]);
        f
    }

    /// Run local deletes as one pass that planned them.
    async fn run_local_deletes(f: &MovedFixture, paths: &[&str]) -> anyhow::Result<()> {
        let actions: Vec<_> = paths
            .iter()
            .map(|p| super::SyncAction::DeleteLocal {
                relative_path: (*p).into(),
            })
            .collect();
        let filter = default_filter();
        let probe = super::RootProbe {
            base_path: f.root.path(),
            filter: &filter,
            charset: f.engine.charset(),
            expects_content: true.into(),
            filter_folders: Default::default(),
            leaving: super::local_deletes(&actions),
        };
        f.engine
            .execute_actions(0, &actions, &probe, &[], &[])
            .await
            .map(|_| ())
    }

    fn box_trash_event(id: &str) -> super::RemoteEvent {
        super::RemoteEvent {
            event_type: "ITEM_TRASH".into(),
            box_id: Some(id.into()),
            name: Some(id.into()),
            parent_id: Some("123".into()),
        }
    }

    /// The rows of the files in the local trash.
    async fn in_local_trash(f: &MovedFixture) -> Vec<super::SyncEntry> {
        let later = "9999-01-01T00:00:00Z";
        state::get_expired_trash(&f.engine.pool, 0, later)
            .await
            .unwrap()
    }

    /// "d/t.txt", or "d" with it, was deleted on Box, and a pass moved the
    /// local file to the trash.
    async fn trashed_on_box(whole_folder: bool) -> (MovedFixture, tempfile::TempDir) {
        let mut f = MovedFixture::new(false, "123").await;
        f.delete_locally("keep.txt");
        std::fs::write(f.root.path().join("other.txt"), b"o").unwrap();
        let trash = tempfile::tempdir().unwrap();
        f.engine.config.sync[0].remote_trash_path = Some(trash.path().to_path_buf());
        if whole_folder {
            f.full_pass(&[("123", vec![])]).await;
        } else {
            f.full_pass(&[("123", vec![box_folder("fd", "d")]), ("fd", vec![])])
                .await;
        }
        f.writes();
        assert!(!f.root.path().join("d/t.txt").exists());
        assert_eq!(in_local_trash(&f).await.len(), 1);
        *f.engine.client.test_content.lock().unwrap() = Some(Box::new(|_| b"from box".to_vec()));
        (f, trash)
    }

    /// A file restored from the Box trash comes back by its own event, as it
    /// does in a full pass. The row of the copy in the local trash says
    /// nothing about a local delete.
    #[tokio::test]
    async fn event_of_a_file_restored_on_box_downloads_it() {
        let (f, trash) = trashed_on_box(false).await;
        f.place("ft", Some(&["0", "123", "fd"]));
        f.place_from_box(&["ft"]);
        f.box_change("ft", "t.txt").await;
        assert_eq!(f.writes(), Vec::<String>::new());
        let file = f.root.path().join("d/t.txt");
        assert_eq!(std::fs::read(&file).unwrap(), b"from box");
        assert_eq!(f.tracked().await, ["d", "d/t.txt", "other.txt"]);

        // The cleanup of the local trash leaves the live file and its row.
        super::trash::cleanup_trash(&f.engine.pool, 0, trash.path(), 0)
            .await
            .unwrap();
        assert!(file.is_file());
        assert_eq!(f.tracked().await, ["d", "d/t.txt", "other.txt"]);
    }

    /// The file is restored into another folder: its Box ID then has a row in
    /// the trash and a live one, and a delete drops the live one.
    #[tokio::test]
    async fn file_restored_at_another_place_has_its_own_row() {
        let (f, _trash) = trashed_on_box(false).await;
        f.place_as("ft", "t.txt", IN_ROOT);
        f.place_from_box(&["ft"]);
        let mut ev = box_trash_event("ft");
        ev.event_type = "ITEM_UNDELETE_VIA_TRASH".into();
        ev.name = Some("t.txt".into());
        f.engine.sync_remote_change(0, &ev).await.unwrap();
        assert_eq!(f.tracked().await, ["d", "other.txt", "t.txt"]);
        assert_eq!(in_local_trash(&f).await.len(), 1);

        f.delete_locally("t.txt");
        f.local_change("t.txt").await;
        assert_eq!(f.writes(), ["delete file ft"]);
        assert_eq!(f.tracked().await, ["d", "other.txt"]);
        assert_eq!(in_local_trash(&f).await.len(), 1);
    }

    /// The late event of the delete itself changes nothing: the row in the
    /// trash still times the cleanup of the copy there.
    #[tokio::test]
    async fn late_trash_event_keeps_the_row_in_the_local_trash() {
        let (f, _trash) = trashed_on_box(false).await;
        let mut ev = box_trash_event("ft");
        (ev.name, ev.parent_id) = (Some("t.txt".into()), Some("fd".into()));
        f.engine.sync_remote_change(0, &ev).await.unwrap();
        f.local_change("d/t.txt").await;
        assert_eq!(f.writes(), Vec::<String>::new());
        assert_eq!(in_local_trash(&f).await.len(), 1);
    }

    /// The user puts the file back from the local trash: it is a new file.
    #[tokio::test]
    async fn file_put_back_from_the_local_trash_is_uploaded() {
        let (f, _trash) = trashed_on_box(false).await;
        f.place("fd", IN_ROOT);
        f.place("ft", IN_D);
        {
            let mut files = f.engine.client.test_files.lock().unwrap();
            let file = files.as_mut().unwrap().get_mut("ft").unwrap();
            file.item_status = Some("trashed".into());
        }
        f.box_lists(vec![("fd", vec![])]);
        std::fs::write(f.root.path().join("d/t.txt"), b"t").unwrap();
        f.local_change("d/t.txt").await;
        assert_eq!(f.writes(), ["upload t.txt to fd"]);
        assert!(f.root.path().join("d/t.txt").is_file());
        assert_eq!(f.tracked().await, ["d", "d/t.txt", "other.txt"]);
    }

    /// A whole folder is restored: an event of a file in it waits for the full
    /// pass, which brings both back.
    #[tokio::test]
    async fn folder_restored_on_box_comes_back_with_its_content() {
        let (f, _trash) = trashed_on_box(true).await;
        assert_eq!(f.tracked().await, ["other.txt"]);
        f.place("fd", IN_ROOT);
        f.place("ft", Some(&["0", "123", "fd"]));
        f.place_from_box(&["ft"]);
        f.box_change("ft", "t.txt").await;
        assert_eq!(f.writes(), Vec::<String>::new());

        let mut t = box_item("file", "t.txt");
        (t.id, t.sha1) = ("ft".into(), Some(FROM_BOX.into()));
        let mut other = box_item("file", "other.txt");
        other.id = "new-other.txt".into();
        other.sha1 = Some("sent".into());
        f.full_pass(&[("123", vec![box_folder("fd", "d"), other]), ("fd", vec![t])])
            .await;
        let content = std::fs::read(f.root.path().join("d/t.txt")).unwrap();
        assert_eq!(content, b"from box");
        assert!(!f.writes().iter().any(|w| w.starts_with("delete")));
        assert_eq!(f.tracked().await, ["d", "d/t.txt", "other.txt"]);
    }

    /// The share goes away before the local delete of what was deleted on
    /// Box: a file that cannot be found is not "already gone".
    #[tokio::test]
    async fn local_delete_in_an_unmounted_root_keeps_the_rows() {
        let aside = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        for trash in [None, Some(outside.path())] {
            for event in [false, true] {
                for path in ["a.txt", "d"] {
                    let f = deleted_on_box(&["a.txt", "d/b.txt", "stays.txt"], trash).await;
                    let before = f.rows().await;
                    let share = Share {
                        root: f.root.path().to_path_buf(),
                        aside: aside.path().to_path_buf(),
                    };
                    share.unmount();
                    let out = if event {
                        let delete = super::SyncAction::DeleteLocal {
                            relative_path: path.into(),
                        };
                        f.engine
                            .execute_single_action(0, &delete, f.root.path(), None, None)
                            .await
                            .map(|_| ())
                    } else {
                        run_local_deletes(&f, &[path]).await
                    };
                    share.mount();
                    assert!(out.is_err(), "{path}, event {event}, {trash:?}");
                    assert_eq!(f.rows().await, before, "{path}, event {event}, {trash:?}");
                }
            }
        }
    }

    /// Everything was deleted on Box. The deletes empty the folder, and that
    /// is no unmounted share.
    #[tokio::test]
    async fn deletes_may_empty_a_two_way_root() {
        let outside = tempfile::tempdir().unwrap();
        for trash in [None, Some(outside.path())] {
            for names in [vec!["a.txt"], vec!["a.txt", "b.txt", "c.txt"]] {
                let f = deleted_on_box(&names, trash).await;
                f.engine.sync_root(0).await.unwrap();
                assert_eq!(names_in(f.root.path()), Vec::<String>::new());
                assert_eq!(f.tracked().await, Vec::<String>::new());
                f.engine.sync_root(0).await.unwrap();
                assert!(!state::is_suspended(&f.engine.pool, 0).await.unwrap());

                let f = deleted_on_box(&names, trash).await;
                for name in &names {
                    let ev = box_trash_event(name);
                    f.engine.sync_remote_change(0, &ev).await.unwrap();
                }
                assert_eq!(f.tracked().await, Vec::<String>::new());
                assert!(!state::is_suspended(&f.engine.pool, 0).await.unwrap());
            }
        }
    }

    /// The same, but the user deleted files locally after the deletes were
    /// planned, so the folder is empty before its last delete.
    #[tokio::test]
    async fn deletes_of_files_already_gone_locally_end_the_pass() {
        let outside = tempfile::tempdir().unwrap();
        for trash in [None, Some(outside.path())] {
            for gone in [vec!["b.txt"], vec!["a.txt", "b.txt"]] {
                let f = deleted_on_box(&["a.txt", "b.txt"], trash).await;
                for name in &gone {
                    f.delete_locally(name);
                }
                run_local_deletes(&f, &["a.txt", "b.txt"]).await.unwrap();
                assert_eq!(f.tracked().await, Vec::<String>::new());
                f.engine.sync_root(0).await.unwrap();
                assert!(!state::is_suspended(&f.engine.pool, 0).await.unwrap());
            }
            // The same for the event of the only file and of a whole folder.
            for (name, path) in [("a.txt", "a.txt"), ("d/b.txt", "d")] {
                let f = deleted_on_box(&[name], trash).await;
                f.delete_locally(path);
                let delete = super::SyncAction::DeleteLocal {
                    relative_path: path.into(),
                };
                f.engine
                    .execute_single_action(0, &delete, f.root.path(), None, None)
                    .await
                    .unwrap();
                assert_eq!(f.tracked().await, Vec::<String>::new(), "{path}");
            }
        }
    }

    fn new_box_file(id: &str, name: &str) -> super::RemoteEvent {
        super::RemoteEvent {
            event_type: "ITEM_UPLOAD".into(),
            box_id: Some(id.into()),
            name: Some(name.into()),
            parent_id: Some("123".into()),
        }
    }

    /// Events reach a root that tracks nothing. The first one fills the empty
    /// folder, a later one finds the share gone.
    #[tokio::test]
    async fn first_sync_through_events() {
        let (f, share, _aside) = unmount_during_first_sync(2).await;
        f.place_as("c", "c.txt", IN_ROOT);
        let event = async |id, name| {
            f.engine
                .sync_remote_change(0, &new_box_file(id, name))
                .await
        };
        event("a", "a.txt").await.unwrap();
        assert_eq!(names_in(f.root.path()), ["a.txt"]);
        let out = event("c", "c.txt").await;
        assert!(out.is_err(), "{out:?}");
        assert_eq!(names_in(f.root.path()), Vec::<String>::new());
        assert_eq!(f.tracked().await, ["a.txt"]);
        share.mount();
    }

    /// The first folder a pass makes may hold only the filter file. That is
    /// no content, and no reason to take the root for unmounted.
    #[tokio::test]
    async fn first_sync_into_the_folder_of_the_filter_file() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let p = root.path();
        let pool = mem_pool().await;
        let engine = sub_filter_engine(p, tokens.path(), pool.clone());
        confirm_all(&pool, p).await;
        engine.prepare_filters().await.unwrap();
        assert!(p.join("share/boxyncd-filter.txt").is_file());
        let item = |kind: &str, id: &str, name: &str| {
            serde_json::from_value(serde_json::json!({
                "type": kind, "id": id, "name": name, "size": 8, "sha1": FROM_BOX
            }))
            .unwrap()
        };
        let top = engine.config.sync[0].box_folder_id.clone();
        *engine.client.test_folders.lock().unwrap() = Some(
            [
                (top, vec![item("folder", "fs", "share")]),
                ("fs".into(), vec![item("file", "x", "x.txt")]),
            ]
            .into(),
        );
        let info = serde_json::json!({"id": "x", "name": "x.txt", "size": 8, "sha1": FROM_BOX});
        *engine.client.test_files.lock().unwrap() =
            Some([("x".into(), serde_json::from_value(info).unwrap())].into());
        *engine.client.test_content.lock().unwrap() = Some(Box::new(|_| b"from box".to_vec()));
        engine.sync_root(0).await.unwrap();
        assert!(p.join("share/x.txt").is_file());
    }

    /// A two-way root with its filter file in "share", which is on Box ("fs")
    /// and tracked. Every download gives
    /// "from box".
    struct FilterInShare {
        root: tempfile::TempDir,
        _tokens: tempfile::TempDir,
        engine: SyncEngine,
    }

    impl FilterInShare {
        async fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let tokens = tempfile::tempdir().unwrap();
            let pool = mem_pool().await;
            let engine = sub_filter_engine(root.path(), tokens.path(), pool.clone());
            confirm_all(&pool, root.path()).await;
            engine.prepare_filters().await.unwrap();
            *engine.client.test_writes.lock().unwrap() = Some(Vec::new());
            let f = Self {
                root,
                _tokens: tokens,
                engine,
            };
            let mut share = folder_entry("share");
            share.box_id = Some("fs".into());
            state::upsert(&f.engine.pool, &share).await.unwrap();
            f.box_share_holds(&[]);
            f
        }

        fn box_share_holds(&self, names: &[&str]) {
            let item = |name: &&str| {
                let mut item = box_item("file", name);
                (item.id, item.sha1) = (name.to_string(), Some(FROM_BOX.into()));
                item
            };
            let client = &self.engine.client;
            let top = self.engine.config.sync[0].box_folder_id.clone();
            *client.test_folders.lock().unwrap() = Some(
                [
                    (top, vec![box_folder("fs", "share")]),
                    ("fs".into(), names.iter().map(item).collect()),
                ]
                .into(),
            );
            let info = |name: &&str| {
                let info = serde_json::json!({
                    "id": name, "name": name, "size": 8, "sha1": FROM_BOX, "parent": {"id": "fs"}
                });
                (name.to_string(), serde_json::from_value(info).unwrap())
            };
            *client.test_files.lock().unwrap() = Some(names.iter().map(info).collect());
            let share = serde_json::json!({"id": "fs", "name": "share"});
            *client.test_folder_info.lock().unwrap() =
                Some([("fs".into(), serde_json::from_value(share).unwrap())].into());
        }

        fn downloads_work(&self, work: bool) {
            *self.engine.client.test_content.lock().unwrap() =
                work.then(|| -> crate::box_api::client::TestContent {
                    Box::new(|_| b"from box".to_vec())
                });
        }

        /// Track "share/x.txt", which is on the disk.
        async fn track_x(&self) {
            let file = self.root.path().join("share/x.txt");
            std::fs::write(&file, b"x").unwrap();
            let mut x = entry("share/x.txt");
            x.box_id = Some("x.txt".into());
            x.remote_sha1 = Some(FROM_BOX.into());
            x.local_sha1 = Some(crate::util::hash::compute_sha1(&file).await.unwrap());
            state::upsert(&self.engine.pool, &x).await.unwrap();
        }

        async fn suspended(&self) -> bool {
            state::is_suspended(&self.engine.pool, 0).await.unwrap()
        }

        fn box_writes(&self) -> Vec<String> {
            let mut writes = self.engine.client.test_writes.lock().unwrap();
            std::mem::take(writes.as_mut().unwrap())
        }
    }

    /// Only the folder of the filter file is left of a root, on the disk and
    /// in the DB. That is a healthy root without files.
    #[tokio::test]
    async fn root_with_only_the_filter_folder_left_keeps_syncing() {
        for by_event in [false, true] {
            let f = FilterInShare::new().await;
            f.downloads_work(true);
            f.track_x().await;
            f.engine.sync_root(0).await.unwrap();
            assert!(!f.root.path().join("share/x.txt").exists());

            f.box_share_holds(&["y.txt"]);
            if by_event {
                let ev = super::RemoteEvent {
                    event_type: "ITEM_UPLOAD".into(),
                    box_id: Some("y.txt".into()),
                    name: Some("y.txt".into()),
                    parent_id: Some("fs".into()),
                };
                f.engine.sync_remote_change(0, &ev).await.unwrap();
            } else {
                f.engine.sync_root(0).await.unwrap();
            }
            assert!(!f.suspended().await, "by event: {by_event}");
            assert!(f.root.path().join("share/y.txt").is_file());
            assert!(f.box_writes().is_empty());
        }
    }

    #[tokio::test]
    async fn first_sync_goes_on_after_a_failed_download_next_to_the_filter_file() {
        let f = FilterInShare::new().await;
        f.box_share_holds(&["y.txt"]);
        f.downloads_work(false);
        f.engine.sync_root(0).await.unwrap();
        assert!(!f.root.path().join("share/y.txt").exists());

        f.downloads_work(true);
        f.engine.sync_root(0).await.unwrap();
        assert!(!f.suspended().await);
        assert!(f.root.path().join("share/y.txt").is_file());
    }

    /// An earlier version suspended such a root; a plain resume is enough.
    #[tokio::test]
    async fn resumed_root_with_only_the_filter_folder_stays_resumed() {
        let f = FilterInShare::new().await;
        state::suspend(&f.engine.pool, 0, "empty").await.unwrap();
        let out = f.engine.resume_root(0).await.unwrap();
        assert!(matches!(out, super::ResumeOutcome::Resumed));
        f.engine.sync_root(0).await.unwrap();
        assert!(!f.suspended().await);
    }

    /// The filter file comes back into a root that holds and tracks nothing
    /// but its folder.
    #[tokio::test]
    async fn filter_file_returns_when_only_its_folder_is_tracked() {
        let f = FilterInShare::new().await;
        let file = f.root.path().join("share/boxyncd-filter.txt");
        std::fs::remove_file(&file).unwrap();
        f.engine.prepare_filters().await.unwrap();
        assert!(file.is_file());
    }

    /// A file deleted on Box and, after the plan was made, by the user too.
    #[tokio::test]
    async fn last_file_gone_on_both_sides_leaves_the_filter_folder() {
        let f = FilterInShare::new().await;
        f.track_x().await;
        let x = "share/x.txt";
        std::fs::remove_file(f.root.path().join(x)).unwrap();
        let action = super::SyncAction::DeleteLocal {
            relative_path: x.into(),
        };
        f.engine
            .execute_single_action(0, &action, f.root.path(), None, None)
            .await
            .unwrap();
        let row = state::get_by_path(&f.engine.pool, 0, x).await.unwrap();
        assert!(row.is_none());
    }

    /// The share with the filter file is not mounted. Its folder stays on Box,
    /// although nothing else is tracked that would suspend the root.
    #[tokio::test]
    async fn unmounted_root_keeps_the_filter_folder_on_box() {
        for by_event in [false, true] {
            let f = FilterInShare::new().await;
            std::fs::remove_dir_all(f.root.path().join("share")).unwrap();
            if by_event {
                f.engine.sync_local_change(0, "share").await.unwrap();
            } else {
                f.engine.sync_root(0).await.unwrap();
            }
            assert_eq!(f.box_writes(), Vec::<String>::new(), "by event: {by_event}");
        }
    }

    impl FilterInShare {
        /// Box has the new file "share/y.txt"; a pass or an event finds it.
        async fn y_appears_on_box(&self, by_event: bool) -> anyhow::Result<()> {
            self.box_share_holds(&["y.txt"]);
            if by_event {
                let ev = super::RemoteEvent {
                    event_type: "ITEM_UPLOAD".into(),
                    box_id: Some("y.txt".into()),
                    name: Some("y.txt".into()),
                    parent_id: Some("fs".into()),
                };
                self.engine.sync_remote_change(0, &ev).await.map(|_| ())
            } else {
                self.engine.sync_root(0).await.map(|_| ())
            }
        }
    }

    /// The root tracks only the folder of its filter file, and its file system
    /// is not mounted: the mount point is empty, holds only what does not
    /// sync, or is missing. A file written there would later make the mounted
    /// share look as if the others were deleted.
    #[tokio::test]
    async fn unmounted_root_with_only_the_filter_folder_is_suspended() {
        for state_of_root in ["empty", "link", "excluded", "missing"] {
            for by_event in [false, true] {
                let case = format!("{state_of_root}, by event: {by_event}");
                let mut f = FilterInShare::new().await;
                f.engine.config.sync[0].exclude = vec!["*.tmp".into()];
                let p = f.root.path();
                let key = super::filter::root_rules_key(
                    &f.engine.config.sync[0],
                    &super::filter::FilterRules::from_normalized("INC *"),
                );
                state::confirm_filter(&f.engine.pool, 0, "INC *", &key, "2026-12-14T00:00:00Z")
                    .await
                    .unwrap();
                f.downloads_work(true);
                std::fs::remove_dir_all(p.join("share")).unwrap();
                match state_of_root {
                    "link" => make_unsynced(&p.join("left"), true),
                    "excluded" => std::fs::write(p.join("left.tmp"), b"x").unwrap(),
                    "missing" => std::fs::remove_dir(p).unwrap(),
                    _ => {}
                }
                let before = p.exists().then(|| names_in(p));

                f.engine.prepare_filters().await.unwrap();
                f.y_appears_on_box(by_event).await.unwrap();
                assert!(f.suspended().await, "{case}");
                assert_eq!(p.exists().then(|| names_in(p)), before, "{case}");
                assert_eq!(f.box_writes(), Vec::<String>::new(), "{case}");
                if !p.exists() {
                    std::fs::create_dir(p).unwrap();
                }
            }
        }
    }

    /// The same root loses its file system while a file is downloaded.
    #[tokio::test]
    async fn root_with_only_the_filter_folder_unmounted_during_a_download() {
        for by_event in [false, true] {
            let f = FilterInShare::new().await;
            let aside = tempfile::tempdir().unwrap();
            let share = Share {
                root: f.root.path().to_path_buf(),
                aside: aside.path().to_path_buf(),
            };
            let in_hook = share.clone();
            *f.engine.client.test_content.lock().unwrap() = Some(Box::new(move |_| {
                in_hook.unmount();
                b"from box".to_vec()
            }));
            let out = f.y_appears_on_box(by_event).await;
            assert!(out.is_err(), "by event: {by_event}");
            share.mount();
        }
    }

    /// All tracked files are in the local trash, and the folder is missing.
    #[tokio::test]
    async fn missing_root_with_only_trashed_rows_is_not_created() {
        for by_event in [false, true] {
            let f = MovedFixture::new(false, "123").await;
            for row in state::get_all_for_root(&f.engine.pool, 0).await.unwrap() {
                state::mark_trashed(&f.engine.pool, row.id, "/trash/x")
                    .await
                    .unwrap();
            }
            f.place_as("a", "a.txt", IN_ROOT);
            *f.engine.client.test_content.lock().unwrap() =
                Some(Box::new(|_| b"from box".to_vec()));
            std::fs::remove_dir_all(f.root.path()).unwrap();
            if by_event {
                let ev = super::RemoteEvent {
                    event_type: "ITEM_UPLOAD".into(),
                    box_id: Some("a".into()),
                    name: Some("a.txt".into()),
                    parent_id: Some("123".into()),
                };
                let _ = f.engine.sync_remote_change(0, &ev).await;
            } else {
                let mut a = box_item("file", "a.txt");
                a.id = "a".into();
                f.box_lists(vec![("123", vec![a])]);
                assert!(f.engine.sync_root(0).await.is_err());
            }
            let created = f.root.path().exists();
            std::fs::create_dir_all(f.root.path()).unwrap();
            assert!(!created, "by event: {by_event}");
        }
    }

    /// Any other row still makes an empty folder a vanished one.
    #[tokio::test]
    async fn other_rows_still_suspend_a_root_with_a_filter_folder() {
        for (path, is_folder) in [("share/x.txt", false), ("other", true), ("share/sub", true)] {
            for by_event in [false, true] {
                let f = FilterInShare::new().await;
                let mut row = if is_folder {
                    folder_entry(path)
                } else {
                    entry(path)
                };
                row.box_id = Some("o".into());
                state::upsert(&f.engine.pool, &row).await.unwrap();
                if by_event {
                    f.engine.sync_local_change(0, path).await.unwrap();
                } else {
                    f.engine.sync_root(0).await.unwrap();
                }
                assert!(f.suspended().await, "{path}, by event: {by_event}");
                assert!(f.box_writes().is_empty());
            }
        }
    }

    /// The first sync of a root starts with an empty or missing folder.
    #[tokio::test]
    async fn first_sync_downloads_into_an_empty_root() {
        for gone in [false, true] {
            let f = MovedFixture::new(false, "123").await;
            f.delete_locally("keep.txt");
            f.delete_locally("d");
            f.engine.forget_at_and_below(0, "d").await.unwrap();
            f.place("ft", Some(&["0", "123", "fd"]));
            f.place_as("a", "a.txt", IN_ROOT);
            f.place_as("b", "b.txt", Some(&["0", "123", "fn"]));
            f.place_from_box(&["ft", "a", "b"]);
            *f.engine.client.test_content.lock().unwrap() =
                Some(Box::new(|_| b"from box".to_vec()));
            f.box_lists(changed_box_folders());
            if gone {
                std::fs::remove_dir(f.root.path()).unwrap();
            }
            f.engine.sync_root(0).await.unwrap();
            f.assert_has_the_box_changes().await;
        }
    }

    const OUTSIDE: Option<&[&str]> = Some(&["0", "999"]);
    /// SHA-1 of "from box".
    const FROM_BOX: &str = "45383a7b50c308861c774c35ca490765d390e300";
    const IN_ROOT: Option<&[&str]> = Some(&["0", "123"]);
    const IN_D: Option<&[&str]> = Some(&["0", "123", "fd"]);
    const IN_MOVED_D: Option<&[&str]> = Some(&["0", "999", "fd"]);

    #[tokio::test]
    async fn new_box_file_in_a_folder_moved_out_of_the_root_stays() {
        let f = MovedFixture::new(true, "123").await;
        f.place("new", IN_MOVED_D);
        f.box_change("new", "new.txt").await;
        assert!(f.writes().is_empty());
        assert_eq!(f.tracked().await, ["d", "d/t.txt"]);
    }

    #[tokio::test]
    async fn local_delete_leaves_a_box_file_moved_out_of_the_root() {
        let f = MovedFixture::new(true, "123").await;
        f.place("ft", OUTSIDE);
        f.delete_locally("d/t.txt");
        f.local_change("d/t.txt").await;
        assert!(f.writes().is_empty());
        assert_eq!(f.tracked().await, ["d", "d/t.txt"]);

        // The full pass drops the row and touches no Box item outside.
        f.full_pass(&[("123", vec![box_folder("fd", "d")]), ("fd", vec![])])
            .await;
        assert_eq!(f.writes(), ["upload keep.txt to 123"]);
        assert_eq!(f.tracked().await, ["d", "keep.txt"]);
    }

    #[tokio::test]
    async fn edit_of_a_box_file_moved_out_of_the_root_is_not_undone() {
        let f = MovedFixture::new(true, "123").await;
        f.place("ft", OUTSIDE);
        f.box_change("ft", "t.txt").await;
        f.local_change("d/t.txt").await;
        assert!(f.writes().is_empty());

        // The full pass uploads the file to its place in the root again.
        f.full_pass(&[("123", vec![box_folder("fd", "d")]), ("fd", vec![])])
            .await;
        let mut writes = f.writes();
        writes.sort();
        assert_eq!(writes, ["upload keep.txt to 123", "upload t.txt to fd"]);
        let row = state::get_by_path(&f.engine.pool, 0, "d/t.txt")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.box_id.as_deref(), Some("new"));
    }

    #[tokio::test]
    async fn local_delete_leaves_a_box_folder_moved_out_of_the_root() {
        let f = MovedFixture::new(true, "123").await;
        f.place("fd", OUTSIDE);
        f.place("ft", IN_MOVED_D);
        f.delete_locally("d");
        f.local_change("d").await;
        assert!(f.writes().is_empty());
        assert_eq!(f.tracked().await, ["d", "d/t.txt"]);

        f.full_pass(&[("123", vec![])]).await;
        assert_eq!(f.writes(), ["upload keep.txt to 123"]);
        assert_eq!(f.tracked().await, ["keep.txt"]);
    }

    /// The folder was moved out and Box refuses to create it again: nothing
    /// may go into the moved one, whose ID is still in the DB.
    #[tokio::test]
    async fn full_pass_sends_nothing_into_a_box_folder_moved_out_of_the_root() {
        let f = MovedFixture::new(true, "123").await;
        std::fs::create_dir_all(f.root.path().join("d/p")).unwrap();
        std::fs::write(f.root.path().join("d/p/new.txt"), b"n").unwrap();
        let refused = &f.engine.client.test_refused_folders;
        refused.lock().unwrap().push("d".into());
        f.full_pass(&[("123", vec![])]).await;
        assert_eq!(f.writes(), ["upload keep.txt to 123"]);
        let row = async |path: &str| {
            state::get_by_path(&f.engine.pool, 0, path)
                .await
                .unwrap()
                .unwrap()
        };
        assert_eq!(row("d/t.txt").await.sync_status, "error");

        refused.lock().unwrap().clear();
        f.full_pass(&[("123", vec![])]).await;
        let writes = f.writes();
        for write in [
            "create folder d in 123",
            "create folder p in new-d",
            "upload t.txt to new-d",
            "upload new.txt to new-p",
        ] {
            assert!(writes.iter().any(|w| w == write), "no {write}: {writes:?}");
        }
        assert!(!writes.iter().any(|w| w.ends_with(" fd")), "{writes:?}");
        assert_eq!(row("d").await.box_id.as_deref(), Some("new-d"));
        assert_eq!(row("d/t.txt").await.sync_status, "synced");
    }

    /// Items renamed on Box in their folder and then deleted locally.
    #[tokio::test]
    async fn local_delete_leaves_a_box_item_renamed_in_place() {
        let f = MovedFixture::new(true, "123").await;
        f.place_as("ft", "other.txt", IN_D);
        f.delete_locally("d/t.txt");
        f.local_change("d/t.txt").await;
        assert!(f.writes().is_empty());
        assert_eq!(f.tracked().await, ["d", "d/t.txt"]);

        // A renamed child of a deleted folder.
        f.place("fd", IN_ROOT);
        f.delete_locally("d");
        f.local_change("d").await;
        assert_eq!(f.writes(), ["delete folder fd"]);
        assert_eq!(f.tracked().await, ["d/t.txt"]);

        // The folder itself.
        let f = MovedFixture::new(true, "123").await;
        f.place_as("fd", "e", IN_ROOT);
        f.place("ft", IN_D);
        f.delete_locally("d");
        f.local_change("d").await;
        assert!(f.writes().is_empty());
        assert_eq!(f.tracked().await, ["d", "d/t.txt"]);
    }

    /// Folder "d" was renamed on Box, or moved to another folder of the root:
    /// what is in it is not at the tracked paths any more.
    #[tokio::test]
    async fn events_leave_the_content_of_a_renamed_box_folder() {
        let file = |id: &str, name: &str| {
            let mut item = box_item("file", name);
            item.id = id.into();
            item
        };
        type Place = (
            &'static str,
            &'static [&'static str],
            &'static [&'static str],
        );
        let renamed: Place = ("e", &["0", "123"], &["0", "123", "fd"]);
        let moved: Place = ("d", &["0", "123", "o"], &["0", "123", "o", "fd"]);
        for (name, folder_above, file_above) in [renamed, moved] {
            for case in [
                "local delete",
                "box edit",
                "new on box",
                "new local",
                "new folder",
            ] {
                let f = MovedFixture::new(true, "123").await;
                let p = f.root.path();
                f.place_as("fd", name, Some(folder_above));
                f.place("ft", Some(file_above));
                f.place("new", Some(file_above));
                let on_box = vec![file("ft", "t.txt")];
                *f.engine.client.test_folders.lock().unwrap() =
                    Some([("fd".into(), on_box.clone())].into());
                match case {
                    "local delete" => {
                        f.delete_locally("d/t.txt");
                        f.local_change("d/t.txt").await;
                    }
                    "box edit" => f.box_change("ft", "t.txt").await,
                    "new on box" => f.box_change("new", "new.txt").await,
                    "new local" => {
                        std::fs::write(p.join("d/y.txt"), b"y").unwrap();
                        f.local_change("d/y.txt").await;
                    }
                    _ => {
                        std::fs::create_dir(p.join("d/p")).unwrap();
                        f.local_change("d/p").await;
                    }
                }
                assert!(f.writes().is_empty(), "{case} {name}");
                assert_eq!(f.tracked().await, ["d", "d/t.txt"], "{case} {name}");

                // The full pass sees the real tree and makes it match.
                let mut folders = vec![("fd", on_box)];
                if name == "e" {
                    folders.push(("123", vec![box_folder("fd", "e")]));
                } else {
                    folders.push(("123", vec![box_folder("o", "o")]));
                    folders.push(("o", vec![box_folder("fd", "d")]));
                }
                f.full_pass(&folders).await;
                let writes = f.writes();
                let mut expected = vec![
                    "create folder d in 123",
                    "delete file ft",
                    "delete folder fd",
                ];
                match case {
                    "local delete" => {}
                    "new local" => {
                        expected.extend(["upload t.txt to new-d", "upload y.txt to new-d"])
                    }
                    "new folder" => {
                        expected.extend(["upload t.txt to new-d", "create folder p in new-d"])
                    }
                    _ => expected.push("upload t.txt to new-d"),
                }
                for write in expected {
                    assert!(
                        writes.iter().any(|w| w == write),
                        "{case} {name}: {writes:?}"
                    );
                }
                assert!(!writes.iter().any(|w| w.ends_with("to fd")), "{writes:?}");
            }
        }
    }

    #[tokio::test]
    async fn events_wait_when_box_leaves_out_a_folder_name() {
        let f = MovedFixture::new(true, "123").await;
        f.place("ft", IN_D);
        let client = &f.engine.client;
        for file in client
            .test_files
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .values_mut()
        {
            file.path_collection.as_mut().unwrap().entries[2].name = None;
        }
        // The same for "d", which would receive the new file.
        f.place("fd", Some(&["0", "123", "o"]));
        for folder in client
            .test_folder_info
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .values_mut()
        {
            folder.path_collection.as_mut().unwrap().entries[2].name = None;
        }
        *client.test_folders.lock().unwrap() = Some([("fd".into(), Vec::new())].into());
        std::fs::write(f.root.path().join("d/y.txt"), b"y").unwrap();
        f.delete_locally("d/t.txt");
        for path in ["d/t.txt", "d/y.txt"] {
            let log = warnings_of(async {
                f.local_change(path).await;
                true
            })
            .await;
            assert!(log.contains("cannot check where the item is"), "{log}");
        }
        assert!(f.writes().is_empty());
    }

    /// The folder is in its place, a file in it is not, or Box gives no
    /// usable answer about the file.
    #[tokio::test]
    async fn local_folder_delete_checks_each_tracked_box_item() {
        for file_place in [Some(OUTSIDE), Some(IN_ROOT), Some(None), None] {
            let f = MovedFixture::new(true, "123").await;
            f.place("fd", IN_ROOT);
            if let Some(above) = file_place {
                f.place("ft", above);
            }
            f.delete_locally("d");
            f.local_change("d").await;
            assert_eq!(f.writes(), ["delete folder fd"], "{file_place:?}");
            assert_eq!(f.tracked().await, ["d/t.txt"], "{file_place:?}");
        }
    }

    #[tokio::test]
    async fn events_act_on_box_items_in_their_place() {
        let f = MovedFixture::new(true, "123").await;
        f.place("fd", IN_ROOT);
        f.place("ft", IN_D);
        f.place("new", IN_D);

        f.box_change("new", "new.txt").await;
        assert_eq!(f.writes(), ["delete file new"]);
        f.box_change("ft", "t.txt").await;
        assert_eq!(f.writes(), ["upload version ft"]);
        *f.engine.client.test_folders.lock().unwrap() = Some([("fd".into(), vec![])].into());
        std::fs::write(f.root.path().join("d/y.txt"), b"y").unwrap();
        f.local_change("d/y.txt").await;
        assert_eq!(f.writes(), ["upload y.txt to fd"]);
        // The stub gives every upload the ID "new".
        f.place_as("new", "y.txt", IN_D);
        f.delete_locally("d/t.txt");
        f.local_change("d/t.txt").await;
        assert_eq!(f.writes(), ["delete file ft"]);
        f.delete_locally("d");
        f.local_change("d").await;
        assert_eq!(f.writes(), ["delete file new", "delete folder fd"]);
        assert!(f.tracked().await.is_empty());
    }

    #[tokio::test]
    async fn events_send_nothing_into_a_box_folder_moved_out_of_the_root() {
        for folder_place in [Some(OUTSIDE), Some(None), None] {
            let f = MovedFixture::new(true, "123").await;
            if let Some(above) = folder_place {
                f.place("fd", above);
            }
            let same: crate::box_api::types::BoxItem = serde_json::from_value(serde_json::json!({
                "type": "file", "id": "same", "name": "same.txt",
                "sha1": crate::util::hash::compute_sha1(&f.root.path().join("keep.txt"))
                    .await
                    .unwrap(),
                "content_modified_at": "2001-01-01T00:00:00Z"
            }))
            .unwrap();
            f.place("same", folder_place.flatten().and(IN_MOVED_D));
            *f.engine.client.test_folders.lock().unwrap() =
                Some([("fd".into(), vec![same])].into());
            std::fs::create_dir_all(f.root.path().join("d/p/q")).unwrap();
            for file in ["d/y.txt", "d/same.txt", "d/p/q/z.txt"] {
                std::fs::write(f.root.path().join(file), b"k").unwrap();
            }
            for path in ["d/y.txt", "d/same.txt", "d/p", "d/p/q/z.txt"] {
                f.local_change(path).await;
                assert!(f.writes().is_empty(), "{path} {folder_place:?}");
            }
            assert_eq!(f.tracked().await, ["d", "d/t.txt"]);
        }
    }

    #[tokio::test]
    async fn events_wait_when_box_does_not_tell_the_place() {
        let f = MovedFixture::new(true, "123").await;
        f.delete_locally("d/t.txt");
        f.place("ft", None);
        let log = warnings_of(async {
            f.local_change("d/t.txt").await;
            true
        })
        .await;
        assert!(log.contains("d/t.txt"), "{log}");

        // Box answers the first question of the event, but not the second.
        f.engine
            .client
            .test_files
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .clear();
        let delete = super::SyncAction::DeleteRemote {
            relative_path: "d/t.txt".into(),
            box_id: "ft".into(),
            etag: None,
            is_dir: false,
        };
        assert!(
            !f.engine
                .event_action_allowed(0, &delete, None)
                .await
                .unwrap()
        );

        // A moved item is nothing to warn about.
        f.place("ft", OUTSIDE);
        let log = warnings_of(async {
            f.local_change("d/t.txt").await;
            true
        })
        .await;
        assert!(log.is_empty(), "{log}");
        assert!(f.writes().is_empty());
        assert_eq!(f.tracked().await, ["d", "d/t.txt"]);
    }

    #[tokio::test]
    async fn events_work_in_a_root_on_the_top_box_folder() {
        let f = MovedFixture::new(true, "0").await;
        f.place("fd", Some(&["0"]));
        f.place("ft", Some(&["0", "fd"]));
        f.delete_locally("d/t.txt");
        f.local_change("d/t.txt").await;
        assert_eq!(f.writes(), ["delete file ft"]);
        f.place("ft", Some(&["0", "999"]));
        std::fs::write(f.root.path().join("d/t.txt"), b"t").unwrap();
        let mut row = entry("d/t.txt");
        row.box_id = Some("ft".into());
        state::upsert(&f.engine.pool, &row).await.unwrap();
        f.box_change("ft", "t.txt").await;
        assert!(f.writes().is_empty());
    }

    /// Two-way roots work as before the check: they ask Box once.
    #[tokio::test]
    async fn two_way_events_do_not_ask_where_the_item_is() {
        let f = MovedFixture::new(false, "123").await;
        f.place("ft", OUTSIDE);
        f.place("fd", OUTSIDE);
        f.delete_locally("d/t.txt");
        f.local_change("d/t.txt").await;
        assert_eq!(f.writes(), ["delete file ft"]);
        let reads = || std::mem::take(&mut *f.engine.client.test_reads.lock().unwrap());
        assert_eq!(reads(), ["file ft"]);
        f.delete_locally("d");
        f.local_change("d").await;
        assert_eq!(f.writes(), ["delete folder fd"]);
        assert_eq!(reads(), ["folder fd"]);
    }

    fn box_folder(id: &str, name: &str) -> crate::box_api::types::BoxItem {
        serde_json::from_value(serde_json::json!({"type": "folder", "id": id, "name": name}))
            .unwrap()
    }

    /// A local time finer than a second: Box gets and keeps whole seconds,
    /// and later passes do not take the rest for a change.
    #[tokio::test]
    async fn box_gets_whole_seconds_once() {
        for upload_only in [true, false] {
            for tracked in [true, false] {
                let case = format!("upload only {upload_only}, tracked {tracked}");
                let f = MovedFixture::new(upload_only, "123").await;
                f.delete_locally("keep.txt");
                let file = f.root.path().join("d/t.txt");
                super::downloader::set_file_mtime(&file, "2020-01-01T00:00:00.123456789Z").unwrap();
                let row = state::get_by_path(&f.engine.pool, 0, "d/t.txt").await;
                let mut row = row.unwrap().unwrap();
                row.remote_sha1 = row.local_sha1.clone();
                state::upsert(&f.engine.pool, &row).await.unwrap();
                if !tracked {
                    state::delete_entry(&f.engine.pool, row.id).await.unwrap();
                }
                let on_box = |time: &str| {
                    let mut t = box_item("file", "t.txt");
                    t.id = "ft".into();
                    t.sha1 = row.local_sha1.clone();
                    t.content_modified_at = Some(time.into());
                    [("123", vec![box_folder("fd", "d")]), ("fd", vec![t])]
                };

                f.full_pass(&on_box("2025-01-01T00:00:00Z")).await;
                assert_eq!(f.writes(), ["set time ft 2020-01-01T00:00:00Z"], "{case}");

                let mut synced = Vec::new();
                for _ in 0..3 {
                    f.full_pass(&on_box("2020-01-01T00:00:00Z")).await;
                    assert!(f.writes().is_empty(), "{case}");
                    let row = state::get_by_path(&f.engine.pool, 0, "d/t.txt").await;
                    synced.push(row.unwrap().unwrap().last_sync_at);
                }
                // A two-way root takes the time of Box, once.
                assert_eq!(synced[1], synced[2], "{case}: written in every pass");
            }
        }
    }

    /// The rows and times a pass writes are newer than what it listed: the
    /// step that evens out times must not go back to the old ones.
    #[tokio::test]
    async fn times_step_leaves_what_the_pass_wrote() {
        const OLD: &str = "2020-01-01T00:00:00Z";
        const NEW: &str = "2025-01-01T00:00:00Z";
        let mtime = |f: &MovedFixture| {
            let meta = std::fs::metadata(f.root.path().join("d/t.txt")).unwrap();
            super::whole_seconds(
                &chrono::DateTime::<chrono::Utc>::from(meta.modified().unwrap()).into(),
            )
        };
        let on_box = |sha1: &str, time: &str| {
            let mut t = box_item("file", "t.txt");
            t.id = "ft".into();
            t.sha1 = Some(sha1.into());
            t.content_modified_at = Some(time.into());
            [("123", vec![box_folder("fd", "d")]), ("fd", vec![t])]
        };

        // Edited locally: the new version goes to Box.
        for (upload_only, local, listed) in [(true, OLD, NEW), (false, OLD, NEW), (false, NEW, OLD)]
        {
            let case = format!("upload only {upload_only}, local {local}");
            let f = MovedFixture::new(upload_only, "123").await;
            f.delete_locally("keep.txt");
            let file = f.root.path().join("d/t.txt");
            std::fs::write(&file, b"edited").unwrap();
            super::downloader::set_file_mtime(&file, local).unwrap();
            f.full_pass(&on_box("x", listed)).await;

            assert_eq!(f.writes(), ["upload version ft"], "{case}");
            assert_eq!(mtime(&f), local, "{case}");
            let row = state::get_by_path(&f.engine.pool, 0, "d/t.txt").await;
            let row = row.unwrap().unwrap();
            let sha1 = crate::util::hash::compute_sha1(&file).await.unwrap();
            assert_eq!(row.local_sha1, Some(sha1), "{case}");
            assert_eq!(row.remote_sha1.as_deref(), Some("sent"), "{case}");
            assert_eq!(row.remote_etag.as_deref(), Some("sent"), "{case}");
            assert_eq!(row.local_size, Some(6), "{case}");
            assert_eq!(row.remote_modified_at.as_deref(), Some(local), "{case}");
        }

        // Edited on Box: the new version comes from there.
        let f = MovedFixture::new(false, "123").await;
        f.delete_locally("keep.txt");
        super::downloader::set_file_mtime(&f.root.path().join("d/t.txt"), OLD).unwrap();
        f.place("ft", Some(&["0", "123", "fd"]));
        {
            let mut files = f.engine.client.test_files.lock().unwrap();
            let file = files.as_mut().unwrap().get_mut("ft").unwrap();
            file.sha1 = Some(FROM_BOX.into());
            file.content_modified_at = Some(NEW.into());
        }
        *f.engine.client.test_content.lock().unwrap() =
            Some(Box::new(|_: &str| b"from box".to_vec()));
        f.full_pass(&on_box(FROM_BOX, NEW)).await;
        assert!(f.writes().is_empty(), "the old time went to Box");
        assert_eq!(mtime(&f), NEW);
        let row = state::get_by_path(&f.engine.pool, 0, "d/t.txt").await;
        let row = row.unwrap().unwrap();
        assert_eq!(row.remote_sha1.as_deref(), Some(FROM_BOX));
        assert_eq!(row.local_size, Some(8));
    }

    /// A two-way root that syncs "d/t.txt", as listed on Box, and has the new
    /// file "a.txt", whose upload runs before anything is done for "d/t.txt".
    /// The first Box call that starts with `during` finds "d/t.txt" edited.
    struct EditFixture {
        f: MovedFixture,
        listed: crate::box_api::types::BoxItem,
        file: std::path::PathBuf,
        edits: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }

    const OLD: &str = "2020-01-01T00:00:00Z";
    const NEW: &str = "2025-01-01T00:00:00Z";

    impl EditFixture {
        async fn new(tracked: bool, local_time: &str, box_time: &str, during: &str) -> Self {
            let f = MovedFixture::new(false, "123").await;
            f.delete_locally("keep.txt");
            std::fs::write(f.root.path().join("a.txt"), b"a").unwrap();
            let file = f.root.path().join("d/t.txt");
            super::downloader::set_file_mtime(&file, local_time).unwrap();
            let row = state::get_by_path(&f.engine.pool, 0, "d/t.txt").await;
            let mut row = row.unwrap().unwrap();
            row.remote_sha1 = row.local_sha1.clone();
            let look = super::observed::known_since(chrono::Utc::now());
            row.last_sync_at = Some(look.to_rfc3339());
            state::upsert(&f.engine.pool, &row).await.unwrap();
            if !tracked {
                state::delete_entry(&f.engine.pool, row.id).await.unwrap();
            }
            let mut listed = box_item("file", "t.txt");
            listed.id = "ft".into();
            listed.sha1 = row.local_sha1;
            listed.content_modified_at = Some(box_time.into());

            let edits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let (count, path, during) = (edits.clone(), file.clone(), during.to_string());
            *f.engine.client.test_during.lock().unwrap() = Some(Box::new(move |call| {
                let first = std::sync::atomic::Ordering::SeqCst;
                if call.starts_with(&during) && count.fetch_add(1, first) == 0 {
                    std::fs::write(&path, b"edited").unwrap();
                }
            }));
            Self {
                f,
                listed,
                file,
                edits,
            }
        }

        fn edited(&self) -> bool {
            self.edits.load(std::sync::atomic::Ordering::SeqCst) > 0
        }

        /// A full pass with the file on Box as `listed`; the changes on Box
        /// without the ones for "a.txt".
        async fn pass(&self) -> Vec<String> {
            let mut a = box_item("file", "a.txt");
            (a.id, a.sha1) = ("new".into(), None);
            let mut top = vec![box_folder("fd", "d")];
            if self.f.tracked().await.contains(&"a.txt".to_string()) {
                top.push(a);
            }
            self.f
                .full_pass(&[("123", top), ("fd", vec![self.listed.clone()])])
                .await;
            let mut writes = self.f.writes();
            writes.retain(|w| !w.contains("a.txt") && w != "upload version new");
            writes
        }

        async fn is_echo(&self) -> bool {
            let row = state::get_by_path(&self.f.engine.pool, 0, "d/t.txt").await;
            let meta = std::fs::symlink_metadata(&self.file).unwrap();
            super::unchanged_since_sync(&meta, &row.unwrap().unwrap())
        }

        /// The edit is on the disk with its own time, its event counts, and
        /// the next pass sends it, once.
        async fn assert_edit_is_sent(&mut self, case: &str) {
            assert!(self.edited(), "{case}: no edit");
            assert_eq!(std::fs::read(&self.file).unwrap(), b"edited", "{case}");
            let modified = std::fs::metadata(&self.file).unwrap().modified().unwrap();
            assert!(modified.elapsed().unwrap().as_secs() < 60, "{case}: time");
            assert!(!self.is_echo().await, "{case}: event dropped");
            assert_eq!(self.pass().await, ["upload version ft"], "{case}");

            self.listed.sha1 = Some("sent".into());
            let row = state::get_by_path(&self.f.engine.pool, 0, "d/t.txt").await;
            self.listed.content_modified_at = row.unwrap().unwrap().remote_modified_at;
            for _ in 0..2 {
                assert_eq!(self.pass().await, Vec::<String>::new(), "{case}: again");
            }
        }
    }

    /// The file is edited after the walk of the pass, or while boxyncd sends
    /// or records it. The pass must not record the edit as synced.
    #[tokio::test]
    async fn edit_during_a_pass_is_sent_later() {
        for (tracked, local, on_box, during) in [
            (true, NEW, OLD, "upload a.txt"),
            (true, OLD, NEW, "upload a.txt"),
            (true, OLD, NEW, "set time ft"),
            (false, NEW, OLD, "upload a.txt"),
            (false, OLD, NEW, "upload a.txt"),
            (false, OLD, NEW, "set time ft"),
            (false, OLD, OLD, "upload a.txt"),
        ] {
            let case = format!("tracked {tracked}, {local} here, {on_box} on Box, {during}");
            let mut e = EditFixture::new(tracked, local, on_box, during).await;
            e.pass().await;
            e.assert_edit_is_sent(&case).await;
        }
    }

    /// The same while an upload of the file runs.
    #[tokio::test]
    async fn edit_during_an_upload_is_sent_later() {
        let mut e = EditFixture::new(true, OLD, OLD, "upload version ft").await;
        std::fs::write(&e.file, b"first").unwrap();
        assert_eq!(e.pass().await, ["upload version ft"]);
        e.listed.sha1 = Some("sent".into());
        e.assert_edit_is_sent("new version").await;

        let mut e = EditFixture::new(true, OLD, OLD, "upload t.txt").await;
        std::fs::write(&e.file, b"first").unwrap();
        e.f.full_pass(&[("123", vec![box_folder("fd", "d")]), ("fd", vec![])])
            .await;
        assert!(e.f.writes().contains(&"upload t.txt to fd".to_string()));
        assert!(e.edited());
        assert!(!e.is_echo().await);
        (e.listed.id, e.listed.sha1) = ("new".into(), None);
        e.f.full_pass(&[
            ("123", vec![box_folder("fd", "d")]),
            ("fd", vec![e.listed.clone()]),
        ])
        .await;
        assert!(e.f.writes().contains(&"upload version new".to_string()));
    }

    /// The file changed on Box, and is edited here while the new version is
    /// fetched, or directly after it was written.
    #[tokio::test]
    async fn edit_during_a_download_is_kept() {
        let from_box = |e: &mut EditFixture| {
            e.f.place("ft", IN_D);
            let mut files = e.f.engine.client.test_files.lock().unwrap();
            let file = files.as_mut().unwrap().get_mut("ft").unwrap();
            file.sha1 = Some(FROM_BOX.into());
            file.content_modified_at = Some(NEW.into());
            (e.listed.sha1, e.listed.content_modified_at) =
                (Some(FROM_BOX.into()), Some(NEW.into()));
        };
        let conflict_copies = |e: &EditFixture| {
            let mut names = names_in(e.file.parent().unwrap());
            names.retain(|n| n.contains("Conflicted"));
            names.len()
        };

        // After the new version was written: a change of that version.
        let mut e = EditFixture::new(true, OLD, OLD, "never").await;
        from_box(&mut e);
        *e.f.engine.client.test_content.lock().unwrap() = Some(Box::new(|_| b"from box".to_vec()));
        {
            use super::downloader::{download, record};
            let filter = default_filter();
            let probe = super::RootProbe {
                base_path: e.f.root.path(),
                filter: &filter,
                charset: e.f.engine.charset(),
                expects_content: true.into(),
                filter_folders: Default::default(),
                leaving: Default::default(),
            };
            let local = e.f.engine.stat_local_entry(0, "d/t.txt").await.unwrap();
            let client = &e.f.engine.client;
            let file = download(client, "ft", "d/t.txt", &probe, local.as_ref()).await;
            std::fs::write(&e.file, b"edited").unwrap();
            e.edits.store(1, std::sync::atomic::Ordering::SeqCst);
            record(&e.f.engine.pool, "d/t.txt", 0, &probe, file.unwrap())
                .await
                .unwrap();
        }
        e.assert_edit_is_sent("written").await;
        assert_eq!(conflict_copies(&e), 0);

        // While it is fetched, for a tracked file and for a new one: the next
        // pass finds a conflict.
        for tracked in [true, false] {
            let mut e = EditFixture::new(tracked, OLD, OLD, "never").await;
            from_box(&mut e);
            if !tracked {
                std::fs::remove_file(&e.file).unwrap();
            }
            let path = e.file.clone();
            *e.f.engine.client.test_content.lock().unwrap() = Some(Box::new(move |_| {
                std::fs::write(&path, b"edited").unwrap();
                b"from box".to_vec()
            }));
            for pass in 1..=2 {
                e.pass().await;
                assert_eq!(
                    std::fs::read(&e.file).unwrap(),
                    b"edited",
                    "{tracked} {pass}"
                );
                assert_eq!(conflict_copies(&e), pass - 1, "{tracked} {pass}");
                let names = names_in(e.file.parent().unwrap());
                assert!(!names.iter().any(|n| n.ends_with(".tmp")), "{names:?}");
            }
        }
    }

    /// The file was deleted on Box and is edited here before the pass deletes
    /// it: the edit wins, as it does when the walk finds it.
    #[tokio::test]
    async fn edit_before_a_local_delete_is_kept() {
        for trash in [false, true] {
            let outside = tempfile::tempdir().unwrap();
            let mut e = EditFixture::new(true, OLD, OLD, "upload a.txt").await;
            e.f.engine.config.sync[0].remote_trash_path = trash.then(|| outside.path().into());
            let gone = [("123", vec![box_folder("fd", "d")]), ("fd", vec![])];
            e.f.full_pass(&gone).await;
            assert!(e.edited());
            assert_eq!(std::fs::read(&e.file).unwrap(), b"edited", "{trash}");
            e.f.writes();
            e.f.full_pass(&gone).await;
            assert!(e.f.writes().contains(&"upload t.txt to fd".to_string()));
        }
    }

    /// boxyncd's own writes are no local changes: the time it sets in a pass
    /// and a downloaded file.
    #[tokio::test]
    async fn own_writes_are_an_echo() {
        for tracked in [true, false] {
            let e = EditFixture::new(tracked, NEW, OLD, "never").await;
            e.pass().await;
            assert!(e.is_echo().await, "time set, tracked {tracked}");
        }
        let mut e = EditFixture::new(true, OLD, OLD, "never").await;
        e.f.place("ft", IN_D);
        {
            let mut files = e.f.engine.client.test_files.lock().unwrap();
            let file = files.as_mut().unwrap().get_mut("ft").unwrap();
            file.sha1 = Some(FROM_BOX.into());
            file.content_modified_at = Some(NEW.into());
        }
        (e.listed.sha1, e.listed.content_modified_at) = (Some(FROM_BOX.into()), Some(NEW.into()));
        *e.f.engine.client.test_content.lock().unwrap() = Some(Box::new(|_| b"from box".to_vec()));
        e.pass().await;
        assert_eq!(std::fs::read(&e.file).unwrap(), b"from box");
        assert!(e.is_echo().await, "downloaded");
    }

    /// A file whose content is read in one pass is not read in the next ones,
    /// also when only its metadata changed.
    #[tokio::test]
    async fn unchanged_files_are_read_once() {
        let e = EditFixture::new(true, OLD, OLD, "never").await;
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        let mode = std::os::unix::fs::PermissionsExt::from_mode(0o640);
        std::fs::set_permissions(&e.file, mode).unwrap();
        assert!(!e.is_echo().await);
        tokio::time::sleep(std::time::Duration::from_millis(2500)).await;
        assert_eq!(e.pass().await, Vec::<String>::new());
        assert!(e.is_echo().await);
    }

    /// Rows of older versions can name a time after an edit they do not hold.
    /// The modification time of the file still tells.
    #[tokio::test]
    async fn edit_hidden_by_an_old_row_is_found() {
        let e = EditFixture::new(true, OLD, OLD, "never").await;
        let row = state::get_by_path(&e.f.engine.pool, 0, "d/t.txt").await;
        let mut row = row.unwrap().unwrap();
        row.local_modified_at = Some(OLD.into());
        row.last_sync_at = None;
        std::fs::write(&e.file, b"edited").unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        state::upsert(&e.f.engine.pool, &row).await.unwrap();
        assert!(!e.is_echo().await);
        assert_eq!(e.pass().await, ["upload version ft"]);
    }

    /// "d" was moved out on Box and holds a new, empty folder: that goes into a
    /// new "d", not into the moved one.
    #[tokio::test]
    async fn new_folder_stays_out_of_a_folder_moved_out_of_the_root() {
        let f = MovedFixture::new(false, "123").await;
        f.delete_locally("keep.txt");
        std::fs::create_dir(f.root.path().join("d/empty")).unwrap();
        f.place("fd", OUTSIDE);
        f.full_pass(&[("123", vec![])]).await;
        assert_eq!(
            f.writes(),
            ["create folder d in 123", "create folder empty in new-d"]
        );
        assert!(!f.root.path().join("d/t.txt").exists());
        assert_eq!(f.tracked().await, ["d", "d/empty"]);
    }

    /// The place check compares the names of Box with the tracked path.
    #[tokio::test]
    async fn events_on_paths_with_umlauts_are_allowed() {
        let f = MovedFixture::new(true, "123").await;
        f.delete_locally("d");
        f.engine.forget_at_and_below(0, "d").await.unwrap();
        let (mut folder, mut file) = (folder_entry("Büro"), entry("Büro/Tür.txt"));
        (folder.box_id, file.box_id) = (Some("fd".into()), Some("ft".into()));
        for row in [folder, file] {
            state::upsert(&f.engine.pool, &row).await.unwrap();
        }
        std::fs::create_dir(f.root.path().join("Büro")).unwrap();
        std::fs::write(f.root.path().join("Büro/neu für.txt"), b"n").unwrap();
        f.place_as("fd", "Büro", IN_ROOT);
        f.place_as("ft", "Tür.txt", IN_D);
        f.box_lists(vec![("fd", Vec::new())]);

        f.local_change("Büro/Tür.txt").await;
        assert_eq!(f.writes(), ["delete file ft"]);
        f.local_change("Büro/neu für.txt").await;
        assert_eq!(f.writes(), ["upload neu für.txt to fd"]);
    }

    /// Move "path" of the fixture to a folder outside the root and put a
    /// symbolic link to it in its place.
    fn replace_by_link(f: &MovedFixture, path: &str, outside: &Path) -> std::path::PathBuf {
        let (item, target) = (f.root.path().join(path), outside.join("target"));
        std::fs::rename(&item, &target).unwrap();
        std::os::unix::fs::symlink(&target, &item).unwrap();
        target
    }

    /// The walk does not follow links, so the sync after the resume would
    /// delete the item on Box.
    #[tokio::test]
    async fn two_way_resume_refuses_an_item_replaced_by_a_link() {
        for (path, missing) in [
            ("d", ["d", "d/t.txt"].as_slice()),
            ("d/t.txt", &["d/t.txt"]),
        ] {
            let f = MovedFixture::new(false, "123").await;
            let outside = tempfile::tempdir().unwrap();
            replace_by_link(&f, path, outside.path());
            state::suspend(&f.engine.pool, 0, "empty").await.unwrap();
            match f.engine.resume_root(0).await.unwrap() {
                super::ResumeOutcome::RefusedMissing(paths) => assert_eq!(paths, missing),
                other => panic!("{path}: {other:?}"),
            }
            assert!(state::is_suspended(&f.engine.pool, 0).await.unwrap());
            assert_eq!(f.writes(), Vec::<String>::new());
        }
    }

    /// `resume --from-box` puts a file from Box in the place of a link, and
    /// writes nothing through a link in the place of a folder. What the links
    /// lead to stays, and so does Box.
    #[tokio::test]
    async fn resume_from_box_leaves_link_targets_alone() {
        for path in ["d", "d/t.txt"] {
            let f = MovedFixture::new(false, "123").await;
            f.delete_locally("keep.txt");
            std::fs::write(f.root.path().join("other.txt"), b"o").unwrap();
            let outside = tempfile::tempdir().unwrap();
            let target = replace_by_link(&f, path, outside.path());
            f.place("ft", IN_D);
            f.place_from_box(&["ft"]);
            *f.engine.client.test_content.lock().unwrap() =
                Some(Box::new(|_| b"from box".to_vec()));
            state::suspend(&f.engine.pool, 0, "empty").await.unwrap();
            f.box_lists(vec![("123", vec![])]);
            let report = f.engine.resume_root_from_box(0).await.unwrap();
            assert!(matches!(report, super::ResumeReport::Resumed), "{report:?}");

            let mut t = box_item("file", "t.txt");
            (t.id, t.sha1) = ("ft".into(), Some(FROM_BOX.into()));
            for pass in 1..=2 {
                f.full_pass(&[
                    ("123", vec![box_folder("fd", "d")]),
                    ("fd", vec![t.clone()]),
                ])
                .await;
                let deletes = f.writes().iter().any(|w| w.starts_with("delete"));
                assert!(!deletes, "{path}, pass {pass}");
                let file = if path == "d" {
                    assert_eq!(names_in(&target), ["t.txt"], "pass {pass}");
                    target.join("t.txt")
                } else {
                    target.clone()
                };
                assert_eq!(std::fs::read(file).unwrap(), b"t", "{path}, pass {pass}");
            }
            let item = f.root.path().join(path);
            if path == "d" {
                assert!(item.is_symlink());
                // Without the link the folder comes from Box.
                std::fs::remove_file(&item).unwrap();
                f.full_pass(&[
                    ("123", vec![box_folder("fd", "d")]),
                    ("fd", vec![t.clone()]),
                ])
                .await;
            }
            let file = f.root.path().join("d/t.txt");
            assert!(!file.is_symlink());
            assert_eq!(std::fs::read(file).unwrap(), b"from box", "{path}");
        }
    }

    /// The full pass does not see what is behind a link, so an event for it
    /// must record nothing: the next pass would take the row for a file
    /// deleted locally, and delete it on Box.
    #[tokio::test]
    async fn events_behind_a_linked_folder_change_nothing() {
        for upload_only in [false, true] {
            let f = MovedFixture::new(upload_only, "123").await;
            let outside = tempfile::tempdir().unwrap();
            let target = replace_by_link(&f, "d", outside.path());
            std::fs::write(target.join("t.txt"), b"edited").unwrap();
            std::fs::write(target.join("mine.txt"), b"m").unwrap();
            *f.engine.client.test_content.lock().unwrap() =
                Some(Box::new(|_| b"from box".to_vec()));
            for id in ["fd", "ft", "new"] {
                let above = if id == "fd" {
                    Some(&["0", "123"][..])
                } else {
                    IN_D
                };
                f.place(id, above);
            }
            let (mut new, mut t) = (box_item("file", "new.txt"), box_item("file", "t.txt"));
            (new.id, t.id) = ("new".into(), "ft".into());
            f.box_lists(vec![
                ("123", vec![box_folder("fd", "d")]),
                ("fd", vec![new, t]),
            ]);
            let before = f.rows().await;
            f.local_change("d/t.txt").await;
            f.local_change("d/mine.txt").await;
            f.box_change("ft", "t.txt").await;
            f.box_change("new", "new.txt").await;
            f.engine
                .sync_remote_change(0, &box_trash_event("ft"))
                .await
                .unwrap();
            assert_eq!(
                f.writes(),
                Vec::<String>::new(),
                "upload only {upload_only}"
            );
            assert_eq!(f.rows().await, before, "upload only {upload_only}");
            assert_eq!(names_in(&target), ["mine.txt", "t.txt"]);
            assert_eq!(std::fs::read(target.join("t.txt")).unwrap(), b"edited");
        }
    }

    /// The folder was replaced by a link after the action was decided.
    #[tokio::test]
    async fn no_local_write_goes_through_a_linked_folder() {
        use super::SyncAction;
        let f = MovedFixture::new(false, "123").await;
        let outside = tempfile::tempdir().unwrap();
        let target = replace_by_link(&f, "d", outside.path());
        f.place("ft", IN_D);
        *f.engine.client.test_content.lock().unwrap() = Some(Box::new(|_| b"from box".to_vec()));
        let before = f.rows().await;
        let (relative_path, box_id) = ("d/t.txt".to_string(), "ft".to_string());
        let folder = |path: &str| super::RemoteEntry {
            is_dir: true,
            ..remote_entry(path, "fd", "2025-01-01T00:00:00Z")
        };
        for (action, remote) in [
            (
                SyncAction::Download {
                    relative_path: "d/new.txt".into(),
                    box_id: box_id.clone(),
                },
                None,
            ),
            (
                SyncAction::Conflict {
                    relative_path: relative_path.clone(),
                    box_id,
                },
                None,
            ),
            (SyncAction::DeleteLocal { relative_path }, None),
            (
                SyncAction::CreateLocalDir {
                    relative_path: "d".into(),
                },
                Some(folder("d")),
            ),
            (
                SyncAction::CreateLocalDir {
                    relative_path: "d/sub".into(),
                },
                Some(folder("d/sub")),
            ),
        ] {
            let out = f
                .engine
                .execute_single_action(0, &action, f.root.path(), remote.as_ref(), None)
                .await;
            let error = out.expect_err(&format!("{action:?}")).to_string();
            assert!(
                error.contains("d is a symbolic link"),
                "{action:?}: {error}"
            );
            assert_eq!(names_in(&target), ["t.txt"], "{action:?}");
        }
        assert_eq!(std::fs::read(target.join("t.txt")).unwrap(), b"t");
        let paths = |rows: &[(String, String, Option<String>, Option<String>)]| -> Vec<String> {
            rows.iter().map(|r| r.0.clone()).collect()
        };
        assert_eq!(paths(&f.rows().await), paths(&before));
    }

    /// "d" was deleted on Box. What is behind a link in it is not in the root.
    #[tokio::test]
    async fn a_folder_delete_leaves_what_is_behind_a_link() {
        let f = MovedFixture::new(false, "123").await;
        let sha = {
            let rows = state::get_all_for_root(&f.engine.pool, 0).await.unwrap();
            rows.iter().find_map(|e| e.local_sha1.clone())
        };
        std::fs::create_dir_all(f.root.path().join("d/sub/empty")).unwrap();
        std::fs::write(f.root.path().join("d/sub/x.txt"), b"t").unwrap();
        for path in ["d/sub", "d/sub/empty"] {
            let row = folder_entry(path);
            state::upsert(&f.engine.pool, &row).await.unwrap();
        }
        let mut x = entry("d/sub/x.txt");
        (x.box_id, x.local_sha1) = (Some("fx".into()), sha);
        state::upsert(&f.engine.pool, &x).await.unwrap();
        let outside = tempfile::tempdir().unwrap();
        let target = replace_by_link(&f, "d/sub", outside.path());
        f.engine
            .sync_remote_change(0, &box_trash_event("fd"))
            .await
            .unwrap();
        assert_eq!(names_in(&target), ["empty", "x.txt"]);
        f.full_pass(&[("123", vec![])]).await;
        assert_eq!(names_in(&target), ["empty", "x.txt"]);
        assert_eq!(names_in(&f.root.path().join("d")), ["sub"]);
        // The rows at the link, and the one of the folder that holds it, stay
        // until the user removes it.
        let mut rows = f.tracked().await;
        rows.retain(|p| p.starts_with('d'));
        assert_eq!(rows, ["d", "d/sub", "d/sub/empty", "d/sub/x.txt"]);
        assert!(
            !f.writes()
                .iter()
                .any(|w| w.contains('d') && !w.starts_with("upload"))
        );
    }

    /// What a sync does not do because of a link is not listed as an action,
    /// and the preview still tells that something is left out.
    #[tokio::test]
    async fn plan_leaves_out_what_a_linked_folder_would_receive() {
        let f = MovedFixture::new(false, "123").await;
        let outside = tempfile::tempdir().unwrap();
        let target = replace_by_link(&f, "d", outside.path());
        std::fs::create_dir(f.root.path().join("e")).unwrap();
        std::os::unix::fs::symlink(&target, f.root.path().join("e/link")).unwrap();
        for path in ["d", "d/t.txt"] {
            let row = state::get_by_path(&f.engine.pool, 0, path).await.unwrap();
            state::delete_entry(&f.engine.pool, row.unwrap().id)
                .await
                .unwrap();
        }
        let file = |id: &str, name: &str| {
            let mut item = box_item("file", name);
            (item.id, item.sha1) = (id.into(), Some("x".into()));
            item
        };
        let keep = crate::util::hash::compute_sha1(&f.root.path().join("keep.txt"))
            .await
            .unwrap();
        let mut keep_item = file("fk", "keep.txt");
        keep_item.sha1 = Some(keep);
        let lists = [
            (
                "123",
                vec![box_folder("fd", "d"), box_folder("fe", "e"), keep_item],
            ),
            ("fd", vec![file("ft", "t.txt"), box_folder("fs", "sub")]),
            ("fs", vec![file("fx", "x.txt")]),
            ("fe", vec![box_folder("fl", "link")]),
            ("fl", vec![file("fy", "y.txt")]),
        ];
        for pass in 1..=3 {
            f.box_lists(lists.to_vec());
            let plan = f.engine.dry_run().await.remove(0).1.unwrap();
            let super::DryRunPlan::Actions {
                actions, linked, ..
            } = plan
            else {
                panic!("{plan:?}")
            };
            let mut paths: Vec<_> = actions.iter().filter_map(super::action_path).collect();
            paths.sort();
            // The first pass records what both sides have.
            let expected: &[&str] = if pass == 1 { &["e", "keep.txt"] } else { &[] };
            assert_eq!(paths, expected, "pass {pass}");
            assert_eq!(linked, ["d", "e/link"], "pass {pass}");

            let log = log_of(tracing::Level::INFO, f.full_pass(&lists)).await;
            let warnings = log.lines().filter(|l| l.contains("it is a symbolic link"));
            assert_eq!(warnings.count(), 2, "{log}");
            assert!(!log.contains("ERROR"), "{log}");
            assert!(!log.contains("everything in sync"), "{log}");
            assert_eq!(f.tracked().await, ["e", "keep.txt"], "pass {pass}");
            let deletes = f.writes().iter().any(|w| w.starts_with("delete"));
            assert!(!deletes, "pass {pass}");
            assert_eq!(names_in(&target), ["t.txt"], "pass {pass}");
        }
    }

    #[tokio::test]
    async fn download_names_a_folder_in_the_place_of_the_file() {
        let f = MovedFixture::new(false, "123").await;
        f.delete_locally("d/t.txt");
        std::fs::create_dir(f.root.path().join("d/t.txt")).unwrap();
        f.place("ft", IN_D);
        f.place_from_box(&["ft"]);
        *f.engine.client.test_content.lock().unwrap() = Some(Box::new(|_| b"from box".to_vec()));
        let action = super::SyncAction::Download {
            relative_path: "d/t.txt".into(),
            box_id: "ft".into(),
        };
        let local = f.engine.stat_local_entry(0, "d/t.txt").await.unwrap();
        let out = f
            .engine
            .execute_single_action(0, &action, f.root.path(), None, local.as_ref())
            .await;
        let error = out.unwrap_err().to_string();
        assert_eq!(error, "d/t.txt is a folder locally, not overwritten");
        assert_eq!(names_in(&f.root.path().join("d")), ["t.txt"]);
    }

    /// These cases are documented: the check reads through the link.
    #[tokio::test]
    async fn resume_from_box_refuses_other_items_in_the_place_of_a_file() {
        for case in ["broken link", "other content", "folder"] {
            let f = MovedFixture::new(false, "123").await;
            let outside = tempfile::tempdir().unwrap();
            let target = replace_by_link(&f, "d/t.txt", outside.path());
            let item = f.root.path().join("d/t.txt");
            match case {
                "broken link" => std::fs::remove_file(&target).unwrap(),
                "other content" => std::fs::write(&target, b"other").unwrap(),
                _ => {
                    std::fs::remove_file(&item).unwrap();
                    std::fs::create_dir(&item).unwrap();
                }
            }
            state::suspend(&f.engine.pool, 0, "empty").await.unwrap();
            match f.engine.resume_root_from_box(0).await.unwrap() {
                super::ResumeReport::RefusedModified(paths) => assert_eq!(paths, ["d/t.txt"]),
                other => panic!("{case}: {other:?}"),
            }
        }
    }

    /// A two-way root in which "d/t.txt" was changed here ("mine") and on Box
    /// ("from box").
    struct ConflictFixture {
        f: MovedFixture,
        dir: std::path::PathBuf,
    }

    impl ConflictFixture {
        async fn new() -> Self {
            let f = MovedFixture::new(false, "123").await;
            f.delete_locally("keep.txt");
            let dir = f.root.path().join("d");
            std::fs::write(dir.join("t.txt"), b"mine").unwrap();
            f.place("fd", IN_ROOT);
            let c = Self { f, dir };
            c.box_has(b"from box");
            c
        }

        /// "d/t.txt" has this content on Box.
        fn box_has(&self, content: &'static [u8]) {
            self.f.place("ft", IN_D);
            let client = &self.f.engine.client;
            let mut files = client.test_files.lock().unwrap();
            let file = files.as_mut().unwrap().get_mut("ft").unwrap();
            file.sha1 = Some(crate::util::hash::sha1_of(content));
            *client.test_content.lock().unwrap() = Some(Box::new(move |_| content.to_vec()));
        }

        /// The Box folders, with `copy` as an uploaded conflict copy.
        fn listing(
            &self,
            copy: Option<&str>,
        ) -> Vec<(&'static str, Vec<crate::box_api::types::BoxItem>)> {
            let files = self.f.engine.client.test_files.lock().unwrap();
            let mut t = box_item("file", "t.txt");
            (t.id, t.sha1) = ("ft".into(), files.as_ref().unwrap()["ft"].sha1.clone());
            let mut in_d = vec![t];
            in_d.extend(copy.map(|name| {
                let mut item = box_item("file", name);
                item.id = "new".into();
                item
            }));
            vec![("123", vec![box_folder("fd", "d")]), ("fd", in_d)]
        }

        /// A full pass; the changes it makes on Box.
        async fn pass(&self, copy: Option<&str>) -> Vec<String> {
            self.f.full_pass(&self.listing(copy)).await;
            self.sent()
        }

        /// The changes on Box since the last call, which then has them.
        fn sent(&self) -> Vec<String> {
            let writes = self.f.writes();
            if writes.contains(&"upload version ft".to_string()) {
                let mut files = self.f.engine.client.test_files.lock().unwrap();
                files.as_mut().unwrap().get_mut("ft").unwrap().sha1 = Some("sent".into());
            }
            writes
        }

        async fn row(&self) -> SyncEntry {
            let row = state::get_by_path(&self.f.engine.pool, 0, "d/t.txt").await;
            row.unwrap().unwrap()
        }

        /// The content of all files in "d", sorted.
        fn contents(&self) -> Vec<String> {
            let mut contents: Vec<String> = names_in(&self.dir)
                .iter()
                .map(|name| std::fs::read_to_string(self.dir.join(name)).unwrap())
                .collect();
            contents.sort();
            contents
        }

        async fn planned(&self) -> Vec<super::SyncAction> {
            self.f.box_lists(self.listing(None));
            match self.f.engine.dry_run().await.remove(0).1.unwrap() {
                super::DryRunPlan::Actions { actions, .. } => actions,
                other => panic!("{other:?}"),
            }
        }

        /// The name of the only conflict copy. It has the content from Box, and
        /// the local file is unchanged.
        fn copy(&self) -> String {
            let names = names_in(&self.dir);
            assert_eq!(names.len(), 2, "{names:?}");
            assert!(names[0].starts_with("t (Conflicted Copy "), "{names:?}");
            assert_eq!(names[1], "t.txt");
            let read = |name: &str| std::fs::read(self.dir.join(name)).unwrap();
            assert_eq!(read(&names[0]), b"from box");
            assert_eq!(read(&names[1]), b"mine");
            names[0].clone()
        }
    }

    /// The local version goes to Box under the original name, and the copy, a
    /// new local file, under its own. Each is sent once, and nothing deletes or
    /// replaces them.
    #[tokio::test]
    async fn conflict_copy_stays_and_is_uploaded() {
        for (event, trash) in [(false, false), (false, true), (true, false)] {
            let outside = tempfile::tempdir().unwrap();
            let mut c = ConflictFixture::new().await;
            c.f.engine.config.sync[0].remote_trash_path = trash.then(|| outside.path().into());
            if event {
                c.f.box_change("ft", "t.txt").await;
            } else {
                assert_eq!(c.pass(None).await, Vec::<String>::new());
            }
            let copy = c.copy();
            assert_eq!(c.f.tracked().await, ["d", "d/t.txt"]);
            let upload = super::SyncAction::Upload {
                relative_path: format!("d/{copy}"),
                parent_id: String::new(),
            };
            let version = super::SyncAction::UploadVersion {
                relative_path: "d/t.txt".into(),
                file_id: "ft".into(),
                etag: None,
            };
            assert_eq!(c.planned().await, [upload, version]);
            // An event for the original is no echo.
            let meta = std::fs::symlink_metadata(c.dir.join("t.txt")).unwrap();
            assert!(!super::unchanged_since_sync(&meta, &c.row().await));
            let sent = if event {
                c.f.local_change(&format!("d/{copy}")).await;
                c.f.local_change("d/t.txt").await;
                c.sent()
            } else {
                c.pass(None).await
            };
            let expected = [
                format!("upload {copy} to fd"),
                "upload version ft".to_string(),
            ];
            assert_eq!(sent, expected);
            assert_eq!(c.row().await.sync_status, "synced");
            for _ in 0..2 {
                assert_eq!(c.pass(Some(&copy)).await, Vec::<String>::new());
                assert_eq!(c.copy(), copy);
            }
            assert_eq!(names_in(outside.path()), Vec::<String>::new());
        }
    }

    /// A trash event for the Box file is about "d/t.txt", not about the copy.
    #[tokio::test]
    async fn conflict_copy_stays_when_the_box_file_is_deleted() {
        let c = ConflictFixture::new().await;
        c.pass(None).await;
        let copy = c.copy();
        let event = box_trash_event("ft");
        c.f.engine.sync_remote_change(0, &event).await.unwrap();
        assert!(c.dir.join(&copy).exists());
        c.f.full_pass(&[("123", vec![box_folder("fd", "d")]), ("fd", vec![])])
            .await;
        assert!(c.dir.join(&copy).exists());
    }

    #[tokio::test]
    async fn conflict_copy_outside_the_rules_stays_local() {
        let mut c = ConflictFixture::new().await;
        c.f.engine.config.sync[0].exclude = vec!["*Conflicted Copy*".into()];
        for sent in [&[][..], &["upload version ft"], &[]] {
            assert_eq!(c.pass(None).await, sent);
            c.copy();
        }
        assert_eq!(c.f.tracked().await, ["d", "d/t.txt"]);
    }

    #[tokio::test]
    async fn conflict_copy_follows_the_user() {
        // Deleted before it was uploaded: only the local version goes to Box.
        let c = ConflictFixture::new().await;
        c.pass(None).await;
        let copy = c.copy();
        std::fs::remove_file(c.dir.join(&copy)).unwrap();
        c.f.local_change(&format!("d/{copy}")).await;
        assert_eq!(c.pass(None).await, ["upload version ft"]);
        assert_eq!(c.contents(), ["mine"]);

        // Changed or deleted after it was uploaded.
        for (edit, expected) in [(true, "upload version new"), (false, "delete file new")] {
            let c = ConflictFixture::new().await;
            c.pass(None).await;
            let copy = c.copy();
            c.pass(None).await;
            if edit {
                std::fs::write(c.dir.join(&copy), b"edited").unwrap();
            } else {
                std::fs::remove_file(c.dir.join(&copy)).unwrap();
            }
            assert_eq!(c.pass(Some(&copy)).await, [expected]);
        }
    }

    /// Both uploads are tried again. The local file keeps its time meanwhile,
    /// also when Box has an older one.
    #[tokio::test]
    async fn both_versions_are_sent_after_failed_uploads() {
        let c = ConflictFixture::new().await;
        let file = c.dir.join("t.txt");
        super::downloader::set_file_mtime(&file, NEW).unwrap();
        let mut lists = c.listing(None);
        lists[1].1[0].content_modified_at = Some(OLD.into());
        c.f.full_pass(&lists).await;
        let copy = c.copy();
        // Without the list the uploads ask for a token, and there is none.
        let writes = c.f.engine.client.test_writes.lock().unwrap().take();
        for _ in 0..2 {
            c.f.full_pass(&lists).await;
            assert_eq!(c.copy(), copy);
        }
        *c.f.engine.client.test_writes.lock().unwrap() = writes;
        let modified = std::fs::metadata(&file).unwrap().modified().unwrap();
        let modified = chrono::DateTime::<chrono::Utc>::from(modified);
        assert_eq!(modified, chrono::DateTime::parse_from_rfc3339(NEW).unwrap());
        let expected = [
            format!("upload {copy} to fd"),
            "upload version ft".to_string(),
        ];
        assert_eq!(c.pass(None).await, expected);
        assert_eq!(c.copy(), copy);
    }

    /// Box gets one more version before the local one is sent.
    #[tokio::test]
    async fn newer_box_version_before_the_upload_is_a_new_conflict() {
        for (tracked, event) in [(true, false), (false, false), (true, true)] {
            let c = ConflictFixture::new().await;
            if !tracked {
                let id = c.row().await.id;
                state::delete_entry(&c.f.engine.pool, id).await.unwrap();
            }
            assert_eq!(c.pass(None).await, Vec::<String>::new());
            assert_eq!(c.contents(), ["from box", "mine"]);
            // The name of a copy has the time in seconds.
            tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
            c.box_has(b"third");
            if event {
                c.f.box_change("ft", "t.txt").await;
            } else {
                c.f.full_pass(&c.listing(None)).await;
            }
            assert!(!c.sent().contains(&"upload version ft".to_string()));
            assert_eq!(c.contents(), ["from box", "mine", "third"]);
            assert_eq!(std::fs::read(c.dir.join("t.txt")).unwrap(), b"mine");
            assert!(
                c.pass(None)
                    .await
                    .contains(&"upload version ft".to_string())
            );
        }
    }

    /// Without the copy the Box version would be only an old one on Box.
    #[tokio::test]
    async fn nothing_is_sent_when_the_conflict_copy_cannot_be_written() {
        use std::os::unix::fs::PermissionsExt;
        let c = ConflictFixture::new().await;
        let mode = |mode| {
            std::fs::set_permissions(&c.dir, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        mode(0o555);
        if std::fs::write(c.dir.join("probe"), b"").is_ok() {
            return; // root writes anywhere
        }
        for _ in 0..2 {
            assert_eq!(c.pass(None).await, Vec::<String>::new());
        }
        mode(0o755);
        assert_eq!(c.contents(), ["mine"]);
        assert_eq!(c.pass(None).await, Vec::<String>::new());
        c.copy();
    }

    /// The version that arrived after the listing is the local one.
    #[tokio::test]
    async fn conflict_with_equal_content_uploads_no_version() {
        let c = ConflictFixture::new().await;
        let stale = c.listing(None);
        c.box_has(b"mine");
        c.f.full_pass(&stale).await;
        assert_eq!(c.row().await.sync_status, "synced");
        assert!(
            !c.pass(None)
                .await
                .contains(&"upload version ft".to_string())
        );
    }

    /// A large local version is sent in parts. Box got a newer version after
    /// the listing ("e2"): the commit must be refused, and the next pass finds
    /// a new conflict.
    #[tokio::test]
    async fn large_upload_does_not_replace_a_newer_box_version() {
        use crate::box_api::client::test_upload::serve;
        for (etag, busy) in [("e2", false), ("e2", true), ("e1", true)] {
            let case = format!("{etag}, busy {busy}");
            let mut c = ConflictFixture::new().await;
            let expires = chrono::Utc::now() + chrono::Duration::hours(1);
            let token = serde_json::json!({
                "access_token": "a", "refresh_token": "r", "expires_at": expires
            });
            let tokens = c.f._tokens.path();
            std::fs::write(tokens.join("tokens.json"), token.to_string()).unwrap();
            let (pool, config) = (c.f.engine.pool.clone(), c.f.engine.config.clone());
            c.f.engine = offline_engine_with(pool, tokens, config);
            let client = c.f.engine.client.clone();
            *client.test_files.lock().unwrap() = Some(Default::default());
            *client.test_folder_info.lock().unwrap() = Some(Default::default());
            *client.test_writes.lock().unwrap() = Some(Vec::new());
            c.f.place("fd", IN_ROOT);
            c.box_has(b"from box");
            // The copy stays out of the way.
            c.f.engine.config.sync[0].exclude = vec!["*Conflicted Copy*".into()];
            let file = c.dir.join("t.txt");
            let size = 20 * 1024 * 1024;
            let grow = std::fs::File::options().write(true).open(&file).unwrap();
            grow.set_len(size).unwrap();
            drop(grow);

            let mut lists = c.listing(None);
            lists[1].1[0].etag = Some("e1".into());
            c.f.full_pass(&lists).await;
            let baseline = Some(crate::util::hash::sha1_of(b"from box"));
            assert_eq!(c.row().await.remote_sha1, baseline, "{case}");

            let (base, commits) = serve(etag, busy).await;
            *client.test_upload_base.lock().unwrap() = Some(base);
            let writes = client.test_writes.lock().unwrap().take();
            c.f.full_pass(&lists).await;
            let sent = commits.lock().unwrap().clone();
            assert_eq!(
                sent,
                vec![Some("e1".to_string()); 1 + busy as usize],
                "{case}"
            );
            *client.test_writes.lock().unwrap() = writes;

            let row = c.row().await;
            if etag == "e1" {
                assert_eq!(row.sync_status, "synced", "{case}");
                assert_eq!(row.remote_sha1.as_deref(), Some("sent"), "{case}");
                continue;
            }
            assert_eq!(row.sync_status, "error", "{case}");
            assert!(row.last_error.unwrap().contains("etag mismatch"), "{case}");
            assert_eq!(row.remote_sha1, baseline, "{case}");
            assert_eq!(row.local_sha1, baseline, "{case}");
            tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
            c.box_has(b"third");
            assert_eq!(c.pass(None).await, Vec::<String>::new(), "{case}");
            let contents = c.contents();
            assert!(contents.contains(&"third".to_string()), "{case}");
            assert_eq!(contents.len(), 3, "{case}");
            assert_eq!(std::fs::metadata(&file).unwrap().len(), size, "{case}");
        }
    }

    /// The user saves the Box version under the original name and deletes the
    /// copy: both sides are equal, and the conflict is over.
    #[tokio::test]
    async fn conflict_resolved_with_the_box_version_is_synced() {
        for (event, failed) in [(false, false), (true, false), (false, true), (true, true)] {
            let c = ConflictFixture::new().await;
            c.pass(None).await;
            let copy = c.copy();
            let row = c.row().await;
            assert_eq!(row.sync_status, "conflict");
            if failed {
                // The upload of the local version failed before.
                let pool = &c.f.engine.pool;
                state::set_error(pool, row.id, "etag mismatch")
                    .await
                    .unwrap();
                assert_eq!(c.planned().await.len(), 2, "still to be sent");
            }
            std::fs::rename(c.dir.join(copy), c.dir.join("t.txt")).unwrap();
            if event {
                c.f.local_change("d/t.txt").await;
            } else {
                assert_eq!(c.pass(None).await, Vec::<String>::new());
            }
            let row = c.row().await;
            assert_eq!(row.sync_status, "synced", "event {event}, failed {failed}");
            assert_eq!(row.last_error, None);
            assert_eq!(c.planned().await, []);
            assert_eq!(c.contents(), ["from box"]);
        }
    }

    /// Box twice names a checksum that is not the one of the content: a copy
    /// now would be followed by one more in each pass.
    #[tokio::test]
    async fn content_that_never_matches_the_box_checksum_is_not_written() {
        let c = ConflictFixture::new().await;
        {
            let mut files = c.f.engine.client.test_files.lock().unwrap();
            files.as_mut().unwrap().get_mut("ft").unwrap().sha1 = Some("other".into());
        }
        let before = c.row().await.local_sha1;
        for _ in 0..2 {
            assert_eq!(c.pass(None).await, Vec::<String>::new());
            assert_eq!(c.contents(), ["mine"]);
        }
        let row = c.row().await;
        assert_eq!(row.local_sha1, before);
        assert!(row.last_error.unwrap().contains("checksum"));
    }

    /// Versions up to 0.11 recorded the local version of a conflict as synced.
    /// A newer Box version must not replace it after the upgrade.
    #[tokio::test]
    async fn conflict_row_of_an_older_version_is_compared_again() {
        for status in ["conflict", "error"] {
            let c = ConflictFixture::new().await;
            let pool = &c.f.engine.pool;
            let mut row = c.row().await;
            row.local_sha1 = Some(crate::util::hash::sha1_of(b"mine"));
            row.remote_sha1 = Some(crate::util::hash::sha1_of(b"from box"));
            row.sync_status = status.into();
            state::upsert(pool, &row).await.unwrap();
            c.box_has(b"third");
            sqlx::query("DELETE FROM _sqlx_migrations WHERE version = ?")
                .bind(state::CONFLICT_COPIES_MIGRATION)
                .execute(pool)
                .await
                .unwrap();
            let conflict = super::SyncAction::Conflict {
                relative_path: "d/t.txt".into(),
                box_id: "ft".into(),
            };
            assert_eq!(c.planned().await, [conflict]);
            crate::db::run_migrations(pool).await.unwrap();
            // An unmounted root is suspended because of its rows.
            assert_eq!(c.f.tracked().await, ["d", "d/t.txt"], "{status}");
            assert_eq!(c.pass(None).await, Vec::<String>::new());
            assert_eq!(c.contents(), ["mine", "third"]);
            assert!(
                c.pass(None)
                    .await
                    .contains(&"upload version ft".to_string())
            );
        }
    }

    /// A dry-run before the migration lists what the first pass does, also
    /// where the row of an old conflict protects something: in an unmounted
    /// root, and for a link in the place of the file.
    #[tokio::test]
    async fn dry_run_before_the_migration_agrees_with_the_pass() {
        for status in ["conflict", "error"] {
            for case in ["unmounted", "link"] {
                let c = ConflictFixture::new().await;
                let pool = &c.f.engine.pool;
                let mut row = c.row().await;
                row.local_sha1 = Some(crate::util::hash::sha1_of(b"mine"));
                row.remote_sha1 = Some(crate::util::hash::sha1_of(b"old"));
                row.sync_status = status.into();
                state::upsert(pool, &row).await.unwrap();
                let outside = tempfile::tempdir().unwrap();
                if case == "unmounted" {
                    let folder = state::get_by_path(pool, 0, "d").await.unwrap();
                    state::delete_entry(pool, folder.unwrap().id).await.unwrap();
                    c.f.delete_locally("d");
                } else {
                    std::fs::write(c.dir.join("other.txt"), b"o").unwrap();
                    replace_by_link(&c.f, "d/t.txt", outside.path());
                }
                sqlx::query("DELETE FROM _sqlx_migrations WHERE version = ?")
                    .bind(state::CONFLICT_COPIES_MIGRATION)
                    .execute(pool)
                    .await
                    .unwrap();
                let rows = c.f.rows().await;
                let plan = async || {
                    c.f.box_lists(c.listing(None));
                    let plan = c.f.engine.dry_run().await.remove(0).1;
                    plan.map_err(|e| e.to_string())
                };
                let before = plan().await;
                if case == "unmounted" {
                    let error = before.as_ref().unwrap_err();
                    assert!(error.contains("empty or missing"), "{status}: {error}");
                } else {
                    let Ok(super::DryRunPlan::Actions {
                        actions, replaced, ..
                    }) = &before
                    else {
                        panic!("{status}: {before:?}")
                    };
                    let paths: Vec<_> = actions.iter().filter_map(super::action_path).collect();
                    assert_eq!(paths, ["d/other.txt"], "{status}: {actions:?}");
                    assert_eq!(replaced, &["d/t.txt"], "{status}");
                }
                assert_eq!(c.f.rows().await, rows, "a dry-run writes nothing");

                crate::db::run_migrations(pool).await.unwrap();
                let after = plan().await;
                assert_eq!(
                    format!("{before:?}"),
                    format!("{after:?}"),
                    "{status}, {case}"
                );
                c.pass(None).await;
                let suspended = state::is_suspended(pool, 0).await.unwrap();
                assert_eq!(suspended, case == "unmounted", "{status}");
            }
        }
    }

    /// Versions up to 0.11 recorded a copy with the ID of the Box file it came
    /// from. Such a row must not count, neither after the migration nor in a
    /// dry-run before it.
    #[tokio::test]
    async fn conflict_rows_of_older_versions_do_not_count() {
        for original_tracked in [true, false] {
            let c = ConflictFixture::new().await;
            c.pass(None).await;
            let copy = format!("d/{}", c.copy());
            let pool = &c.f.engine.pool;
            let original = state::get_by_path(pool, 0, "d/t.txt").await.unwrap();
            let mut row = original.unwrap();
            if !original_tracked {
                state::delete_entry(pool, row.id).await.unwrap();
                c.f.delete_locally("d/t.txt");
            }
            row.relative_path = copy.clone();
            row.local_sha1 = Some(crate::util::hash::sha1_of(b"from box"));
            state::upsert(pool, &row).await.unwrap();
            state::upsert(pool, &entry("d/z.txt")).await.unwrap();
            // A folder can have such a name too.
            let in_folder = format!("{copy}/z.txt");
            state::upsert(pool, &entry(&in_folder)).await.unwrap();

            // The database as the older version left it.
            sqlx::query("DELETE FROM _sqlx_migrations WHERE version = ?")
                .bind(state::CONFLICT_COPIES_MIGRATION)
                .execute(pool)
                .await
                .unwrap();
            let deletes = |actions: &[super::SyncAction]| {
                super::local_deletes(actions)
                    .into_iter()
                    .collect::<Vec<_>>()
            };
            assert_eq!(deletes(&c.planned().await), Vec::<String>::new());
            crate::db::run_migrations(pool).await.unwrap();

            assert!(!c.f.tracked().await.contains(&copy));
            assert!(c.f.tracked().await.contains(&"d/z.txt".to_string()));
            assert!(c.f.tracked().await.contains(&in_folder));
            assert_eq!(deletes(&c.planned().await), Vec::<String>::new());
            let name = copy.strip_prefix("d/").unwrap();
            let sent = c.pass(None).await;
            assert!(sent.contains(&format!("upload {name} to fd")), "{sent:?}");
            assert!(c.dir.join(name).exists());
        }
    }

    /// Box gets a new version of a file while boxyncd downloads it: the row
    /// must hold the content that was written, so that the next pass finds the
    /// newer one.
    #[tokio::test]
    async fn version_that_arrives_during_a_download_is_found() {
        use crate::util::hash::sha1_of;
        // (tracked, by event, content fetched, Box has after the download)
        for (tracked, event, fetched, later) in [
            (true, false, "v2", "v3"),
            (false, false, "v2", "v3"),
            (true, true, "v2", "v3"),
            (false, true, "v2", "v3"),
            // The version is there before the content is fetched.
            (true, false, "v3", "v3"),
            // One more arrives after that.
            (true, false, "v3", "v4"),
        ] {
            let case = format!("tracked {tracked}, event {event}, {fetched}, {later}");
            let f = MovedFixture::new(false, "123").await;
            f.delete_locally("keep.txt");
            std::fs::write(f.root.path().join("d/other.txt"), b"o").unwrap();
            if !tracked {
                f.delete_locally("d/t.txt");
                let row = state::get_by_path(&f.engine.pool, 0, "d/t.txt").await;
                let id = row.unwrap().unwrap().id;
                state::delete_entry(&f.engine.pool, id).await.unwrap();
            }
            f.place("fd", IN_ROOT);
            f.place("ft", IN_D);
            let client = f.engine.client.clone();
            let has = move |client: &BoxClient, version: &str| {
                let mut files = client.test_files.lock().unwrap();
                let file = files.as_mut().unwrap().get_mut("ft").unwrap();
                file.sha1 = Some(sha1_of(version.as_bytes()));
                file.etag = Some(format!("etag {version}"));
            };
            let gives = |version: &'static str, after: &'static str| {
                let hook_client = Arc::downgrade(&client);
                *client.test_content.lock().unwrap() = Some(Box::new(move |_| {
                    has(&hook_client.upgrade().unwrap(), after);
                    version.as_bytes().to_vec()
                }));
            };
            let pass = async || {
                let mut t = box_item("file", "t.txt");
                t.id = "ft".into();
                t.sha1 = {
                    let files = client.test_files.lock().unwrap();
                    files.as_ref().unwrap()["ft"].sha1.clone()
                };
                let mut other = box_item("file", "other.txt");
                other.sha1 = Some(sha1_of(b"o"));
                f.full_pass(&[("123", vec![box_folder("fd", "d")]), ("fd", vec![other, t])])
                    .await;
            };
            let row = async || {
                let row = state::get_by_path(&f.engine.pool, 0, "d/t.txt").await;
                row.unwrap().unwrap()
            };
            let file = f.root.path().join("d/t.txt");

            has(&client, "v2");
            gives(fetched, later);
            if event {
                f.box_change("ft", "t.txt").await;
            } else {
                pass().await;
            }
            assert_eq!(std::fs::read(&file).unwrap(), fetched.as_bytes(), "{case}");
            let first = row().await;
            let sha1 = Some(sha1_of(fetched.as_bytes()));
            assert_eq!(first.local_sha1, sha1, "{case}");
            assert_eq!(first.remote_sha1, sha1, "{case}");
            // Never the etag of a newer version: a delete would take that one.
            let etag = if later == "v4" { "v2" } else { fetched };
            assert_eq!(first.remote_etag, Some(format!("etag {etag}")), "{case}");

            gives(later, later);
            if event {
                f.box_change("ft", "t.txt").await;
            } else {
                pass().await;
            }
            assert_eq!(std::fs::read(&file).unwrap(), later.as_bytes(), "{case}");

            // Settled: nothing is fetched again.
            *client.test_content.lock().unwrap() = Some(Box::new(|_| b"again".to_vec()));
            f.writes();
            pass().await;
            assert_eq!(std::fs::read(&file).unwrap(), later.as_bytes(), "{case}");
            assert_eq!(f.writes(), Vec::<String>::new(), "{case}");
            assert_eq!(names_in(&f.root.path().join("d")), ["other.txt", "t.txt"]);
        }
    }

    /// The same for a conflict: the row of the original names the version that
    /// is in the copy, not the one listed before. Box then has nothing new, and
    /// the local version is not replaced.
    #[tokio::test]
    async fn version_that_arrives_before_a_conflict_copy_is_written() {
        let c = ConflictFixture::new().await;
        let stale = c.listing(None);
        c.box_has(b"from box, newer");
        c.f.full_pass(&stale).await;
        // Another file in the listing than the one that was fetched.
        let row = state::get_by_path(&c.f.engine.pool, 0, "d/t.txt").await;
        let sha1 = crate::util::hash::sha1_of(b"from box, newer");
        assert_eq!(row.unwrap().unwrap().remote_sha1, Some(sha1));
        for _ in 0..2 {
            c.pass(None).await;
            assert_eq!(std::fs::read(c.dir.join("t.txt")).unwrap(), b"mine");
        }
    }

    /// Without a checksum from Box the row has none either, or the file would
    /// be downloaded in each pass.
    #[tokio::test]
    async fn download_without_a_box_checksum_settles() {
        let c = ConflictFixture::new().await;
        std::fs::write(c.dir.join("t.txt"), b"t").unwrap();
        let row = state::get_by_path(&c.f.engine.pool, 0, "d/t.txt").await;
        let mut row = row.unwrap().unwrap();
        row.remote_sha1 = Some("old".into());
        state::upsert(&c.f.engine.pool, &row).await.unwrap();
        {
            let mut files = c.f.engine.client.test_files.lock().unwrap();
            files.as_mut().unwrap().get_mut("ft").unwrap().sha1 = None;
        }
        c.pass(None).await;
        assert_eq!(std::fs::read(c.dir.join("t.txt")).unwrap(), b"from box");
        *c.f.engine.client.test_content.lock().unwrap() = Some(Box::new(|_| b"again".to_vec()));
        c.pass(None).await;
        assert_eq!(std::fs::read(c.dir.join("t.txt")).unwrap(), b"from box");
    }

    /// A two-way root that syncs "d/t.txt" and "keep.txt". A link or a special
    /// file is in the place of `path`; the item itself is in `outside`.
    async fn replaced_item(
        upload_only: bool,
        path: &str,
        link: bool,
    ) -> (MovedFixture, tempfile::TempDir) {
        let f = MovedFixture::new(upload_only, "123").await;
        let sha1 = Some(crate::util::hash::sha1_of(b"t"));
        for (path, id, content) in [("d/t.txt", "ft", b"t"), ("keep.txt", "fk", b"k")] {
            let mut row = entry(path);
            row.box_id = Some(id.into());
            row.local_sha1 = Some(crate::util::hash::sha1_of(content));
            row.remote_sha1 = row.local_sha1.clone();
            state::upsert(&f.engine.pool, &row).await.unwrap();
        }
        f.place("fd", IN_ROOT);
        f.place("ft", IN_D);
        {
            let mut files = f.engine.client.test_files.lock().unwrap();
            files.as_mut().unwrap().get_mut("ft").unwrap().sha1 = sha1;
        }
        *f.engine.client.test_content.lock().unwrap() = Some(Box::new(|_| b"from box".to_vec()));
        let outside = tempfile::tempdir().unwrap();
        let target = replace_by_link(&f, path, outside.path());
        if !link {
            let item = f.root.path().join(path);
            std::fs::remove_file(&item).unwrap();
            make_unsynced(&item, false);
        }
        if target.is_dir() {
            std::fs::write(target.join("mine.txt"), b"m").unwrap();
        }
        (f, outside)
    }

    /// The Box folders of `replaced_item`: "d" with "t.txt" that has this
    /// checksum and, for a changed one, the new file "new.txt".
    fn box_with_d(
        t_sha1: Option<&str>,
    ) -> Vec<(&'static str, Vec<crate::box_api::types::BoxItem>)> {
        let file = |id: &str, name: &str, sha1: &str| {
            let mut item = box_item("file", name);
            (item.id, item.sha1) = (id.into(), Some(sha1.into()));
            item
        };
        let unchanged = crate::util::hash::sha1_of(b"t");
        let sha1 = t_sha1.unwrap_or(&unchanged);
        let mut in_d = vec![file("ft", "t.txt", sha1)];
        if t_sha1.is_some() {
            in_d.push(file("fn", "new.txt", FROM_BOX));
        }
        let keep = file("fk", "keep.txt", &crate::util::hash::sha1_of(b"k"));
        vec![("123", vec![box_folder("fd", "d"), keep]), ("fd", in_d)]
    }

    fn box_without_d() -> Vec<(&'static str, Vec<crate::box_api::types::BoxItem>)> {
        let mut lists = box_with_d(None);
        lists[0].1.remove(0);
        lists.truncate(1);
        lists
    }

    /// While a link or a special file is in the place of a synced item, nothing
    /// changes for it on either side, whatever Box has; the rest syncs.
    #[tokio::test]
    async fn pass_leaves_a_replaced_item_alone() {
        for (path, link) in [
            ("d", true),
            ("d", false),
            ("d/t.txt", true),
            ("d/t.txt", false),
        ] {
            for (on_box, lists) in [
                ("unchanged", box_with_d(None)),
                ("changed", box_with_d(Some(FROM_BOX))),
                ("deleted", box_without_d()),
            ] {
                let case = format!("{path}, link {link}, {on_box}");
                let (f, outside) = replaced_item(false, path, link).await;
                // A row that is there without the one of its folder.
                if path == "d" && on_box == "deleted" {
                    let row = state::get_by_path(&f.engine.pool, 0, "d").await.unwrap();
                    state::delete_entry(&f.engine.pool, row.unwrap().id)
                        .await
                        .unwrap();
                }
                let before = f.tracked().await;
                f.place("fn", IN_D);
                f.place_from_box(&["fn"]);
                for pass in 1..=2 {
                    f.box_lists(lists.clone());
                    let plan = f.engine.dry_run().await.remove(0).1.unwrap();
                    let super::DryRunPlan::Actions {
                        actions,
                        linked,
                        replaced,
                    } = plan
                    else {
                        panic!("{plan:?}")
                    };
                    let new_file = path != "d" && on_box == "changed" && pass == 1;
                    let paths: Vec<_> = actions.iter().filter_map(super::action_path).collect();
                    let expected: &[&str] = if new_file { &["d/new.txt"] } else { &[] };
                    assert_eq!(paths, expected, "{case}: {actions:?}");
                    assert_eq!(actions.len(), expected.len(), "{case}: {actions:?}");
                    assert_eq!(
                        (linked, replaced),
                        (vec![], vec![path.to_string()]),
                        "{case}"
                    );

                    let log = log_of(tracing::Level::INFO, f.full_pass(&lists)).await;
                    let warnings = log.lines().filter(|l| l.contains("WARN")).count();
                    assert_eq!(warnings, 1, "{case}: {log}");
                    assert!(!log.contains("ERROR"), "{case}: {log}");
                    assert!(!log.contains("everything in sync"), "{case}: {log}");
                    assert_eq!(f.writes(), Vec::<String>::new(), "{case}");
                }
                let mut rows = f.tracked().await;
                rows.retain(|p| p != "d/new.txt");
                assert_eq!(rows, before, "{case}");
                let item = f.root.path().join(path).symlink_metadata().unwrap();
                assert!(!item.is_dir() && !item.is_file(), "{case}");
                let target = outside.path().join("target");
                if path == "d" {
                    assert_eq!(names_in(&target), ["mine.txt", "t.txt"], "{case}");
                } else {
                    assert_eq!(std::fs::read(&target).unwrap(), b"t", "{case}");
                }
            }
        }
    }

    /// Without the link the item counts as deleted; once it is back it syncs.
    #[tokio::test]
    async fn replaced_item_syncs_again_without_the_link() {
        for (path, deleted) in [
            ("d", ["delete file ft", "delete folder fd"].as_slice()),
            ("d/t.txt", &["delete file ft"]),
        ] {
            for back in [false, true] {
                let (f, outside) = replaced_item(false, path, true).await;
                f.full_pass(&box_with_d(None)).await;
                let item = f.root.path().join(path);
                std::fs::remove_file(&item).unwrap();
                if back {
                    std::fs::rename(outside.path().join("target"), &item).unwrap();
                    f.full_pass(&box_with_d(None)).await;
                    let mine = f.writes();
                    let expected: &[&str] = if path == "d" {
                        &["upload mine.txt to fd"]
                    } else {
                        &[]
                    };
                    assert_eq!(mine, expected, "{path}");
                    std::fs::write(f.root.path().join("d/t.txt"), b"edited").unwrap();
                    f.local_change("d/t.txt").await;
                    assert_eq!(f.writes(), ["upload version ft"], "{path}");
                } else {
                    f.full_pass(&box_with_d(None)).await;
                    assert_eq!(f.writes(), deleted, "{path}");
                    assert!(!f.tracked().await.contains(&"d/t.txt".into()));
                }
            }
        }
    }

    #[tokio::test]
    async fn events_leave_a_replaced_item_alone() {
        for (path, link) in [
            ("d", true),
            ("d", false),
            ("d/t.txt", true),
            ("d/t.txt", false),
        ] {
            let case = format!("{path}, link {link}");
            let (f, outside) = replaced_item(false, path, link).await;
            let before = f.rows().await;
            f.box_lists(box_with_d(None));
            for event in [path, "d/t.txt"] {
                f.local_change(event).await;
                assert_eq!(f.writes(), Vec::<String>::new(), "{case}: {event}");
            }
            {
                let mut files = f.engine.client.test_files.lock().unwrap();
                files.as_mut().unwrap().get_mut("ft").unwrap().sha1 = Some(FROM_BOX.into());
            }
            f.box_change("ft", "t.txt").await;
            for id in ["ft", "fd"] {
                // The folder "d" itself is synced as before.
                if id == "ft" || path == "d" {
                    let event = box_trash_event(id);
                    f.engine.sync_remote_change(0, &event).await.unwrap();
                }
            }
            assert_eq!(f.writes(), Vec::<String>::new(), "{case}");
            assert_eq!(f.rows().await, before, "{case}");
            let item = f.root.path().join(path).symlink_metadata().unwrap();
            assert!(!item.is_dir() && !item.is_file(), "{case}");
            assert!(outside.path().join("target").exists());
        }
    }

    /// The link gets there after the look at the local path.
    #[tokio::test]
    async fn item_replaced_during_an_event_stays_on_box() {
        for (path, during, expected) in [
            ("d/t.txt", "file ft", [].as_slice()),
            ("d", "folder fd", &[]),
            // Between the deletes of the files in the folder.
            (
                "d",
                "delete file fa",
                &["delete file fa", "delete folder fd"],
            ),
        ] {
            let (f, outside) = replaced_item(false, path, true).await;
            let item = f.root.path().join(path);
            std::fs::remove_file(&item).unwrap();
            let mut row = entry("d/a.txt");
            row.box_id = Some("fa".into());
            state::upsert(&f.engine.pool, &row).await.unwrap();
            let empty = outside.path().join("empty");
            std::fs::create_dir(&empty).unwrap();
            let during = during.to_string();
            *f.engine.client.test_during.lock().unwrap() = Some(Box::new(move |call| {
                if call == during {
                    let _ = std::os::unix::fs::symlink(&empty, &item);
                }
            }));
            let _ = f.engine.sync_local_change(0, path).await;
            assert!(f.root.path().join(path).is_symlink(), "{path}");
            assert_eq!(f.writes(), expected, "{path}");
            assert!(f.tracked().await.contains(&"d/t.txt".to_string()));
        }
    }

    /// An upload-only root and a path that the rules leave out do not change:
    /// the first deletes the item on Box, the second drops its row.
    #[tokio::test]
    async fn replaced_items_without_protection() {
        let (f, _outside) = replaced_item(true, "d/t.txt", true).await;
        f.full_pass(&box_with_d(None)).await;
        assert_eq!(f.writes(), ["delete file ft"]);

        let (mut f, _outside) = replaced_item(false, "d/t.txt", true).await;
        f.engine.config.sync[0].exclude = vec!["d/t.txt".into()];
        let log = log_of(tracing::Level::INFO, f.full_pass(&box_with_d(None))).await;
        assert!(!log.contains("WARN"), "{log}");
        assert_eq!(f.writes(), Vec::<String>::new());
        assert_eq!(f.tracked().await, ["d", "keep.txt"]);
    }

    /// Only folders below the root count: the root itself may be a link.
    #[tokio::test]
    async fn a_root_that_is_a_link_syncs() {
        let mut f = MovedFixture::new(false, "123").await;
        let links = tempfile::tempdir().unwrap();
        let link = links.path().join("root");
        std::os::unix::fs::symlink(f.root.path(), &link).unwrap();
        f.engine.config.sync[0].local_path = link;
        f.place("ft", IN_D);
        f.place("new", IN_D);
        f.place_from_box(&["ft", "new"]);
        *f.engine.client.test_content.lock().unwrap() = Some(Box::new(|_| b"from box".to_vec()));
        let mut new = box_item("file", "new.txt");
        (new.id, new.sha1) = ("new".into(), Some(FROM_BOX.into()));
        let mut t = box_item("file", "t.txt");
        (t.id, t.sha1) = ("ft".into(), Some(FROM_BOX.into()));
        let mut n = box_folder("fn", "n");
        n.etag = Some("1".into());
        f.full_pass(&[
            ("123", vec![box_folder("fd", "d"), n]),
            ("fd", vec![t, new]),
            ("fn", vec![]),
        ])
        .await;
        let root = f.root.path();
        assert_eq!(std::fs::read(root.join("d/new.txt")).unwrap(), b"from box");
        assert!(root.join("n").is_dir());
        state::suspend(&f.engine.pool, 0, "empty").await.unwrap();
        let out = f.engine.resume_root(0).await.unwrap();
        assert!(matches!(out, super::ResumeOutcome::Resumed), "{out:?}");
    }

    /// A web link on Box has the name of a local file without a row. The link
    /// is not a version of the file: the file is sent as a new one.
    #[tokio::test]
    async fn web_link_is_not_taken_for_the_local_file() {
        for upload_only in [true, false] {
            let f = MovedFixture::new(upload_only, "123").await;
            let mut link = box_item("web_link", "keep.txt");
            link.id = "l".into();
            let row = state::get_by_path(&f.engine.pool, 0, "d/t.txt").await;
            let mut row = row.unwrap().unwrap();
            row.remote_sha1 = row.local_sha1.clone();
            state::upsert(&f.engine.pool, &row).await.unwrap();
            let mut t = box_item("file", "t.txt");
            (t.id, t.sha1) = ("ft".into(), row.local_sha1);
            let on_box = [("123", vec![box_folder("fd", "d"), link]), ("fd", vec![t])];
            f.box_lists(on_box.to_vec());

            f.local_change("keep.txt").await;
            assert_eq!(f.writes(), ["upload keep.txt to 123"], "{upload_only}");

            // Box refuses the name while the link has it.
            let row = state::get_by_path(&f.engine.pool, 0, "keep.txt").await;
            let row = row.unwrap().unwrap();
            state::delete_entry(&f.engine.pool, row.id).await.unwrap();
            *f.engine.client.test_writes.lock().unwrap() = None;
            assert!(f.engine.sync_local_change(0, "keep.txt").await.is_err());
            assert_eq!(f.tracked().await, ["d", "d/t.txt"], "{upload_only}");
            assert_eq!(std::fs::read(f.root.path().join("keep.txt")).unwrap(), b"k");

            // The full pass removes the link only where Box follows the disk.
            *f.engine.client.test_writes.lock().unwrap() = Some(Vec::new());
            f.full_pass(&on_box).await;
            let sent: &[&str] = if upload_only {
                &["delete web link l", "upload keep.txt to 123"]
            } else {
                &["upload keep.txt to 123"]
            };
            assert_eq!(f.writes(), sent, "{upload_only}");
        }
    }

    /// The row names another Box file than the listed one: neither gets a time.
    #[tokio::test]
    async fn upload_root_fixup_leaves_rows_of_another_box_item() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let engine = upload_engine(root.path(), tokens.path(), mem_pool().await);
        let local = [super::LocalEntry {
            relative_path: "a.txt".into(),
            is_dir: false,
            sha1: Some("x".into()),
            size: 1,
            modified_at: "2020-01-01T00:00:00Z".into(),
            seen: None,
        }];
        state::upsert(&engine.pool, &entry("a.txt")).await.unwrap(); // Box ID "b"
        let db = state::get_all_for_root(&engine.pool, 0).await.unwrap();
        let fixup = async |box_id: &str| {
            let remote = [remote_entry("a.txt", box_id, "2025-01-01T00:00:00Z")];
            engine
                .fixup_timestamps(0, root.path(), &db, &remote, &local)
                .await
        };
        assert!(fixup("b").await.is_err(), "the local time must go to Box");
        assert!(fixup("new").await.is_ok());
    }

    /// A row whose upload failed in the same pass keeps the old time of Box:
    /// the content there is still the old one.
    #[tokio::test]
    async fn fixup_leaves_a_row_whose_action_failed() {
        let f = MovedFixture::new(true, "123").await;
        let db = state::get_all_for_root(&f.engine.pool, 0).await.unwrap();
        let row = db.iter().find(|e| e.relative_path == "d/t.txt").unwrap();
        let local = [super::LocalEntry {
            relative_path: "d/t.txt".into(),
            is_dir: false,
            sha1: Some("x".into()),
            size: 1,
            modified_at: "2020-01-01T00:00:00Z".into(),
            seen: None,
        }];
        let remote = [remote_entry("d/t.txt", "ft", "2025-01-01T00:00:00Z")];
        state::set_error(&f.engine.pool, row.id, "upload failed")
            .await
            .unwrap();
        f.engine
            .fixup_timestamps(0, f.root.path(), &db, &remote, &local)
            .await
            .unwrap();
        assert_eq!(f.writes(), Vec::<String>::new());
        let row = state::get_by_path(&f.engine.pool, 0, "d/t.txt").await;
        assert_eq!(row.unwrap().unwrap().sync_status, "error");
    }

    /// An item is gone on Box, and the share was unmounted after the gate: the
    /// file is not known to be gone here, so its row stays.
    #[tokio::test]
    async fn event_keeps_the_row_in_an_unmounted_root() {
        let f = MovedFixture::new(false, "123").await;
        f.delete_locally("keep.txt");
        f.delete_locally("d/t.txt");
        let row = state::get_by_path(&f.engine.pool, 0, "d/t.txt").await;
        let forget = super::SyncAction::RemoveDbEntry {
            entry_id: row.unwrap().unwrap().id,
        };
        let run = async || {
            f.engine
                .execute_single_action(0, &forget, f.root.path(), None, None)
                .await
        };
        f.delete_locally("d");
        assert!(run().await.is_err());
        assert_eq!(f.tracked().await, ["d", "d/t.txt"]);

        std::fs::create_dir(f.root.path().join("d")).unwrap();
        run().await.unwrap();
        assert_eq!(f.tracked().await, ["d"]);
    }

    /// The alert says what counts as present, and that a resume is safe.
    #[tokio::test]
    async fn two_way_alert_names_links() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("keep.txt"), b"x").unwrap();
        let pool = mem_pool().await;
        state::suspend(&pool, 0, "test").await.unwrap();
        let engine = targeted_engine(root.path(), tokens.path(), &[], &[], pool);
        engine.sync_root(0).await.unwrap();
        let text = std::fs::read_to_string(root.path().join(ALERT_FILENAME)).unwrap();
        assert!(
            text.contains("a symbolic link in its place does not count"),
            "{text}"
        );
        assert!(
            text.contains("Neither option deletes anything on Box."),
            "{text}"
        );
    }

    /// The share was unmounted while Box was listed: the first check passed,
    /// the walk sees the empty mount point.
    #[tokio::test]
    async fn root_unmounted_during_a_pass_plans_nothing() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let pool = mem_pool().await;
        let upload = upload_engine(root.path(), tokens.path(), pool.clone());
        let both = targeted_engine(root.path(), tokens.path(), &[], &[], mem_pool().await);

        for engine in [&upload, &both] {
            let plan = planned_box_deletes(engine, &["a.txt"]).await;
            assert!(plan.is_err(), "planned {plan:?}");
            assert!(!state::is_suspended(&engine.pool, 0).await.unwrap());
        }

        // With another file there, a missing one was really deleted.
        std::fs::write(root.path().join("b.txt"), b"b").unwrap();
        for engine in [&upload, &both] {
            assert_eq!(
                planned_box_deletes(engine, &["a.txt"]).await.unwrap(),
                ["a.txt"]
            );
        }
    }

    /// A two-way root that tracks nothing takes everything from Box, also
    /// into an empty folder.
    #[tokio::test]
    async fn two_way_first_sync_fills_an_empty_folder() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let engine = targeted_engine(root.path(), tokens.path(), &[], &[], mem_pool().await);
        let remote = vec![remote_entry("a.txt", "b", "2025-01-01T00:00:00Z")];
        let none = super::UnsyncedDirs::new();
        let plan = engine
            .plan_root(0, &default_filter(), &[], remote, &none, &[])
            .await
            .unwrap();
        assert_eq!(
            plan.actions,
            [super::SyncAction::Download {
                relative_path: "a.txt".into(),
                box_id: "b".into(),
            }]
        );
    }

    #[test]
    fn walk_is_trusted_only_with_content_during_and_after() {
        use super::{LocalWalk, walk_is_trusted};
        let empty = LocalWalk::default();
        let unreadable_only = LocalWalk {
            unreadable: ["a.txt".to_string()].into(),
            ..Default::default()
        };
        let found = LocalWalk {
            entries: vec![super::LocalEntry {
                relative_path: "a.txt".into(),
                is_dir: false,
                sha1: None,
                size: 1,
                modified_at: String::new(),
                seen: None,
            }],
            ..Default::default()
        };
        assert!(walk_is_trusted(&found, true));
        assert!(walk_is_trusted(&unreadable_only, true));
        // Unmounted during the walk.
        assert!(!walk_is_trusted(&found, false));
        // Unmounted before the walk, mounted again after it.
        assert!(!walk_is_trusted(&empty, true));
        assert!(!walk_is_trusted(&empty, false));
    }

    #[tokio::test]
    async fn stat_error_is_not_a_delete() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let p = root.path();
        std::fs::create_dir(p.join("d")).unwrap();
        std::fs::write(p.join("d/a.txt"), b"a").unwrap();
        std::fs::write(p.join("file"), b"f").unwrap();
        let upload = upload_engine(p, tokens.path(), mem_pool().await);
        let both = targeted_engine(p, tokens.path(), &[], &[], mem_pool().await);

        let unreadable = make_unreadable(&p.join("d"));
        for engine in [&upload, &both] {
            for absent in ["nope", "file/below"] {
                assert!(
                    engine.stat_local_entry(0, absent).await.unwrap().is_none(),
                    "{absent}"
                );
            }
            if unreadable {
                assert!(engine.stat_local_entry(0, "d/a.txt").await.is_err());
            }
        }
        std::fs::set_permissions(p.join("d"), std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[test]
    fn stale_trash_events_are_recognized() {
        use super::is_stale_trash_event;
        let event = |event_type: &str, box_id: Option<&str>| super::RemoteEvent {
            event_type: event_type.into(),
            box_id: box_id.map(Into::into),
            name: Some("f.txt".into()),
            parent_id: Some("123".into()),
        };
        let both = root_cfg(&[], &[]);
        let mut upload = both.clone();
        upload.direction_raw = Some("upload".into());
        let tracked = entry("f.txt"); // Box ID "b"

        let old = event("ITEM_TRASH", Some("old"));
        assert!(is_stale_trash_event(&upload, &old, Some(&tracked)));
        assert!(!is_stale_trash_event(&both, &old, Some(&tracked)));
        assert!(!is_stale_trash_event(&upload, &old, None));
        for current in [
            event("ITEM_TRASH", Some("b")),
            event("ITEM_TRASH", None),
            event("ITEM_UPLOAD", Some("old")),
        ] {
            assert!(
                !is_stale_trash_event(&upload, &current, Some(&tracked)),
                "{current:?}"
            );
        }
    }

    #[tokio::test]
    async fn upload_root_ignores_stale_trash_event() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("f.txt"), b"f").unwrap();
        let pool = mem_pool().await;
        state::upsert(&pool, &entry("f.txt")).await.unwrap(); // Box ID "b"
        let engine = upload_engine(root.path(), tokens.path(), pool);
        let trash = |box_id: &str| super::RemoteEvent {
            event_type: "ITEM_TRASH".into(),
            box_id: Some(box_id.into()),
            name: Some("f.txt".into()),
            parent_id: Some("123".into()),
        };
        // The tracked item was trashed: the upload is tried and fails offline.
        assert!(engine.sync_remote_change(0, &trash("b")).await.is_err());
        let out = engine.sync_remote_change(0, &trash("old")).await;
        assert!(out.is_ok(), "a stale event must not upload: {out:?}");
    }

    #[tokio::test]
    async fn upload_root_alert_does_not_offer_from_box() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("keep.txt"), b"x").unwrap();
        let pool = mem_pool().await;
        state::suspend(&pool, 0, "test").await.unwrap();
        let engine = upload_engine(root.path(), tokens.path(), pool);
        engine.sync_root(0).await.unwrap();
        let text = std::fs::read_to_string(root.path().join(ALERT_FILENAME)).unwrap();
        assert!(text.contains("boxyncd resume\n"), "{text}");
        assert!(!text.contains("--from-box"), "{text}");
        assert!(
            !text.contains("A) "),
            "a single option has no letter: {text}"
        );
    }

    #[tokio::test]
    async fn upload_root_refuses_resume_from_box() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join(ALERT_FILENAME), b"alert").unwrap();
        let pool = mem_pool().await;
        state::upsert(&pool, &entry("f.txt")).await.unwrap();
        state::suspend(&pool, 0, "test").await.unwrap();
        let engine = upload_engine(root.path(), tokens.path(), pool.clone());
        let report = engine.resume_root_from_box(0).await.unwrap();
        assert!(matches!(report, super::ResumeReport::RefusedUploadOnly));
        assert!(state::is_suspended(&pool, 0).await.unwrap());
        assert_eq!(state::count_for_root(&pool, 0).await.unwrap(), 1);
        assert_eq!(names_in(root.path()), [ALERT_FILENAME]);
    }

    #[tokio::test]
    async fn missing_paths_are_checked_before_they_are_accepted() {
        use super::MissingCheck;
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let p = root.path();
        std::fs::create_dir(p.join("d")).unwrap();
        std::fs::write(p.join("d/a.txt"), b"a").unwrap();
        let pool = mem_pool().await;
        for path in ["d/a.txt", "gone.txt"] {
            state::upsert(&pool, &entry(path)).await.unwrap();
        }
        let mut engine = upload_engine(p, tokens.path(), pool.clone());
        let check = async |engine: &SyncEngine| engine.check_missing(0).await.unwrap();

        assert_eq!(check(&engine).await, MissingCheck::NotSuspended);
        state::suspend(&pool, 0, "test").await.unwrap();
        assert_eq!(
            check(&engine).await,
            MissingCheck::Acceptable(vec!["gone.txt".into()])
        );

        // The walk skips a link, and with it everything behind it.
        std::fs::rename(p.join("d"), tokens.path().join("d")).unwrap();
        std::os::unix::fs::symlink(tokens.path().join("d"), p.join("d")).unwrap();
        std::fs::write(p.join("b.txt"), b"b").unwrap();
        assert_eq!(
            check(&engine).await,
            MissingCheck::Acceptable(vec!["d/a.txt".into(), "gone.txt".into()])
        );
        std::fs::remove_file(p.join("b.txt")).unwrap();
        std::fs::remove_file(p.join("d")).unwrap();
        std::fs::rename(tokens.path().join("d"), p.join("d")).unwrap();

        let locked = make_unreadable(&p.join("d"));
        let unreadable = check(&engine).await;
        let resumed = engine.resume_root(0).await;
        std::fs::set_permissions(p.join("d"), std::fs::Permissions::from_mode(0o755)).unwrap();
        if locked {
            assert!(
                matches!(&unreadable, MissingCheck::Unreadable(path, _) if path == "d/a.txt"),
                "{unreadable:?}"
            );
            let error = resumed.unwrap_err().to_string();
            assert!(error.contains("whether d/a.txt is missing"), "{error}");
            assert!(state::is_suspended(&pool, 0).await.unwrap());
        }

        engine.config.sync[0].filter_file = Some("f.txt".into());
        assert_eq!(check(&engine).await, MissingCheck::FilterWaiting);
        engine.config.sync[0].filter_file = None;
        engine.config.sync[0].direction_raw = None;
        assert_eq!(check(&engine).await, MissingCheck::TwoWay);
        engine.config.sync[0].direction_raw = Some("upload".into());
        std::fs::remove_dir_all(p.join("d")).unwrap();
        assert!(matches!(check(&engine).await, MissingCheck::NoContent(_)));
        assert!(state::is_suspended(&pool, 0).await.unwrap());
    }

    #[tokio::test]
    async fn entries_below_a_folder_leave_out_siblings() {
        let pool = mem_pool().await;
        for path in [
            "x",
            "x/a",
            "x/b",
            "x/b/c",
            "x-other",
            "x-other/z",
            "xy",
            "x0",
            "x.txt",
            "w/x/a",
        ] {
            let mut e = entry(path);
            e.sync_root_index = 0;
            state::upsert(&pool, &e).await.unwrap();
        }
        let mut other_root = entry("x/q");
        other_root.sync_root_index = 1;
        state::upsert(&pool, &other_root).await.unwrap();

        let mut got: Vec<String> = state::get_below(&pool, 0, "x")
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.relative_path)
            .collect();
        got.sort();
        assert_eq!(got, ["x/a", "x/b", "x/b/c"]);
        assert_eq!(state::count_for_root(&pool, 0).await.unwrap(), 10);
        assert_eq!(state::count_for_root(&pool, 1).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn removed_folder_lists_tracked_entries_below() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let p = root.path();
        let pool = mem_pool().await;
        let engine = targeted_engine(p, tokens.path(), &["**/*.pdf"], &[], pool.clone());
        for (path, kind) in [
            ("a", "folder"),
            ("a/x.pdf", "file"),
            ("a/b", "folder"),
            ("a/b/y.pdf", "file"),
            ("ab.pdf", "file"),
        ] {
            let mut e = entry(path);
            e.sync_root_index = 0;
            e.entry_type = kind.into();
            state::upsert(&pool, &e).await.unwrap();
        }
        // "rm -r a": the watcher reports only "a".
        assert_eq!(
            engine.removed_folder_descendants(0, "a").await.unwrap(),
            ["a/b/y.pdf", "a/b", "a/x.pdf"]
        );
        // While the folder is there, nothing below it is touched.
        tokio::fs::create_dir(p.join("a")).await.unwrap();
        assert!(
            engine
                .removed_folder_descendants(0, "a")
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn targeted_pass_through_folder_event_does_nothing() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        tokio::fs::create_dir(root.path().join("a")).await.unwrap();
        tokio::fs::write(root.path().join("a/notes.txt"), b"n")
            .await
            .unwrap();
        let engine = targeted_engine(
            root.path(),
            tokens.path(),
            &["**/*.pdf"],
            &[],
            mem_pool().await,
        );
        assert!(engine.sync_local_change(0, "a").await.is_ok());
    }

    #[tokio::test]
    async fn top_level_parent_is_sync_root_without_box_call() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let engine = targeted_engine(root.path(), tokens.path(), &["*"], &[], mem_pool().await);
        let got = engine
            .resolve_parent_id("top.txt", 0, &std::collections::HashMap::new(), None)
            .await
            .unwrap();
        assert_eq!(got, "123");
    }

    use super::{DeleteFailure, classify_delete_error};

    #[test]
    fn action_path_delete_remote() {
        let action = super::SyncAction::DeleteRemote {
            relative_path: "d/t.txt".into(),
            box_id: "ft".into(),
            etag: None,
            is_dir: false,
        };
        assert_eq!(super::action_path(&action), Some("d/t.txt"));
    }

    #[test]
    fn delete_errors_are_classified() {
        assert_eq!(
            classify_delete_error(&anyhow::anyhow!(
                "Box API error (400 Bad Request): {{\"code\":\"folder_not_empty\"}}"
            )),
            DeleteFailure::NotEmpty
        );
        assert_eq!(
            classify_delete_error(&anyhow::anyhow!(
                "Box API error 400: Folder is not empty (code: folder_not_empty)"
            )),
            DeleteFailure::NotEmpty
        );
        assert_eq!(
            classify_delete_error(&anyhow::anyhow!("Box API error (404 Not Found): x")),
            DeleteFailure::NotFound
        );
        assert_eq!(
            classify_delete_error(&anyhow::anyhow!(
                "Box API error 404: Not Found (code: not_found)"
            )),
            DeleteFailure::NotFound
        );
        assert_eq!(
            classify_delete_error(&anyhow::anyhow!("Folder 1 was modified (etag mismatch)")),
            DeleteFailure::Modified
        );
        // A Box ID that happens to contain 404 is not a "not found".
        assert_eq!(
            classify_delete_error(
                &anyhow::anyhow!("Box API error 500: boom (code: none)")
                    .context("Failed to delete folder 140412")
            ),
            DeleteFailure::Other
        );
    }

    #[test]
    fn delete_409_answers_are_classified() {
        use crate::box_api::client::delete_outcome;
        use reqwest::StatusCode;
        let not_empty = delete_outcome(
            StatusCode::CONFLICT,
            r#"{"type":"error","status":409,"code":"folder_not_empty","message":"Folder not empty"}"#,
            "x",
        )
        .unwrap_err();
        assert_eq!(classify_delete_error(&not_empty), DeleteFailure::NotEmpty);
        let blocked = delete_outcome(
            StatusCode::CONFLICT,
            r#"{"type":"error","status":409,"code":"operation_blocked_temporary","message":"busy"}"#,
            "x",
        )
        .unwrap_err();
        assert_eq!(classify_delete_error(&blocked), DeleteFailure::Other);
    }

    fn folder_entry(path: &str) -> SyncEntry {
        SyncEntry {
            entry_type: "folder".into(),
            local_sha1: None,
            remote_sha1: None,
            local_size: None,
            ..entry(path)
        }
    }

    /// Root with tracked folder "d" holding tracked "d/t.txt"; the DB
    /// baseline of t.txt is `baseline`, the file on disk holds `content`.
    async fn tracked_folder(
        root: &Path,
        content: &[u8],
        baseline: Option<&[u8]>,
    ) -> sqlx::SqlitePool {
        let pool = mem_pool().await;
        tokio::fs::create_dir(root.join("d")).await.unwrap();
        tokio::fs::write(root.join("d/t.txt"), content)
            .await
            .unwrap();
        let sha = match baseline {
            Some(b) => {
                let p = root.join("baseline.tmp");
                tokio::fs::write(&p, b).await.unwrap();
                let s = crate::util::hash::compute_sha1(&p).await.unwrap();
                tokio::fs::remove_file(&p).await.unwrap();
                s
            }
            None => crate::util::hash::compute_sha1(&root.join("d/t.txt"))
                .await
                .unwrap(),
        };
        let mut d = folder_entry("d");
        d.box_id = Some("fd".into());
        state::upsert(&pool, &d).await.unwrap();
        let mut t = entry("d/t.txt");
        t.box_id = Some("ft".into());
        t.local_sha1 = Some(sha);
        state::upsert(&pool, &t).await.unwrap();
        pool
    }

    /// Delete the tracked folder "d", which was deleted on Box.
    async fn delete_dir_d(engine: &SyncEngine, base: &Path) -> anyhow::Result<()> {
        let rows = state::get_all_for_root(&engine.pool, 0).await.unwrap();
        let filter = default_filter();
        let probe = super::RootProbe {
            base_path: base,
            filter: &filter,
            charset: engine.charset(),
            expects_content: true.into(),
            filter_folders: Default::default(),
            leaving: rows.into_iter().map(|e| e.relative_path).collect(),
        };
        engine.delete_local_dir(0, &probe, "d").await
    }

    #[tokio::test]
    async fn local_folder_delete_keeps_untracked_content() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let base = root.path();
        let pool = tracked_folder(base, b"t", None).await;
        tokio::fs::write(base.join("d/x.tmp"), b"x").await.unwrap();
        let engine = targeted_engine(base, tokens.path(), &["*"], &["*.tmp"], pool.clone());

        delete_dir_d(&engine, base).await.unwrap();

        assert!(!base.join("d/t.txt").exists());
        assert!(base.join("d/x.tmp").exists());
        // The kept folder is no longer tracked, so the next sync does not
        // try to delete it again.
        assert!(state::get_by_path(&pool, 0, "d").await.unwrap().is_none());
        assert!(
            state::get_by_path(&pool, 0, "d/t.txt")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn local_folder_delete_keeps_changed_file() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let base = root.path();
        let pool = tracked_folder(base, b"changed", Some(b"original")).await;
        let engine = targeted_engine(base, tokens.path(), &["*"], &[], pool.clone());

        delete_dir_d(&engine, base).await.unwrap();

        assert!(base.join("d/t.txt").exists());
        assert!(
            state::get_by_path(&pool, 0, "d/t.txt")
                .await
                .unwrap()
                .is_some()
        );
        // The folder entry goes, so a re-upload of t.txt creates a new
        // folder on Box instead of using the deleted one.
        assert!(state::get_by_path(&pool, 0, "d").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn changed_file_kept_in_folder_deleted_on_box_gets_a_new_parent() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let base = root.path();
        let pool = tracked_folder(base, b"changed", Some(b"original")).await;
        let engine = targeted_engine(base, tokens.path(), &["*"], &[], pool.clone());

        delete_dir_d(&engine, base).await.unwrap();
        assert!(state::get_by_path(&pool, 0, "d").await.unwrap().is_none());

        // "fd" was deleted on Box. The parent is created anew on Box; offline
        // that Box call is what fails.
        let err = engine
            .resolve_parent_id("d/t.txt", 0, &std::collections::HashMap::new(), None)
            .await
            .expect_err("the parent must be created on Box, not resolved to \"fd\"");
        assert!(
            format!("{err:#}").contains("Not authenticated"),
            "expected the Box call to fail: {err:#}"
        );
    }

    #[tokio::test]
    async fn local_folder_delete_keeps_entry_when_a_synced_file_could_not_go() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let base = root.path();
        let pool = tracked_folder(base, b"t", None).await;
        let engine = targeted_engine(base, tokens.path(), &["*"], &[], pool.clone());
        // A read-only folder: the unchanged t.txt cannot be deleted.
        let d = base.join("d");
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o555)).unwrap();

        let result = delete_dir_d(&engine, base).await;
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o755)).unwrap();
        result.unwrap();

        assert!(base.join("d/t.txt").exists());
        // The delete is retried on the next sync, so the folder stays tracked
        // and is not re-created on Box as a new, empty folder.
        assert!(state::get_by_path(&pool, 0, "d").await.unwrap().is_some());
        assert!(
            state::get_by_path(&pool, 0, "d/t.txt")
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn local_folder_delete_removes_emptied_folder() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let base = root.path();
        let pool = tracked_folder(base, b"t", None).await;
        let engine = targeted_engine(base, tokens.path(), &["*"], &[], pool.clone());

        delete_dir_d(&engine, base).await.unwrap();

        assert!(!base.join("d").exists());
        assert!(state::get_by_path(&pool, 0, "d").await.unwrap().is_none());
        assert!(
            state::get_by_path(&pool, 0, "d/t.txt")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn local_folder_delete_with_trash_moves_tracked_files_only() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let base = root.path();
        let pool = tracked_folder(base, b"t", None).await;
        tokio::fs::write(base.join("d/x.tmp"), b"x").await.unwrap();
        let mut cfg = crate::config::auth_only_config();
        cfg.sync.push(crate::config::SyncRoot {
            local_path: base.to_path_buf(),
            box_folder_id: "123".into(),
            exclude: Vec::new(),
            remote_trash_path: Some(".trash".into()),
            remote_trash_days: None,
            include: None,
            rules: None,
            filter_file: None,
            direction_raw: None,
        });
        let engine = offline_engine_with(pool.clone(), tokens.path(), cfg);

        delete_dir_d(&engine, base).await.unwrap();

        assert!(!base.join("d/t.txt").exists());
        assert!(base.join("d/x.tmp").exists(), "untracked file must stay");
        let trashed = state::get_expired_trash(&pool, 0, "9999-01-01T00:00:00Z")
            .await
            .unwrap();
        assert_eq!(trashed[0].relative_path, "d/t.txt");
        let moved = trashed[0].trash_path.as_ref().unwrap();
        assert!(Path::new(moved).exists());
        assert!(!Path::new(moved).parent().unwrap().join("x.tmp").exists());
    }

    #[tokio::test]
    async fn suspend_then_clear_roundtrip() {
        let pool = mem_pool().await;
        // Simulate a tripped root.
        state::suspend(&pool, 0, "local sync root is empty")
            .await
            .unwrap();
        assert!(state::is_suspended(&pool, 0).await.unwrap());
        // A subsequent guard call with content present must STILL be suspended
        // (no auto-resume).
        let g = evaluate_root_guard(5, true, true, Direction::Both);
        assert!(matches!(g, RootGuard::Suspend(_)));
        // Explicit clear (what resume does) lifts it.
        state::clear_suspension(&pool, 0).await.unwrap();
        assert!(!state::is_suspended(&pool, 0).await.unwrap());
        let g2 = evaluate_root_guard(5, false, true, Direction::Both);
        assert!(matches!(g2, RootGuard::Ok));
    }

    #[tokio::test]
    async fn probe_finds_content_below_include() {
        let dir = tempfile::tempdir().unwrap();
        let drawings = dir.path().join("Projects/Beta/Drawings");
        tokio::fs::create_dir_all(&drawings).await.unwrap();
        tokio::fs::write(drawings.join("a.dwg"), b"x")
            .await
            .unwrap();
        let filter = local_filter(&["Projects/Beta/Drawings/**"], &[]);
        assert!(root_has_content_at(dir.path(), &filter, Default::default()).await);

        let empty = tempfile::tempdir().unwrap();
        tokio::fs::create_dir(empty.path().join("Projects"))
            .await
            .unwrap();
        assert!(!root_has_content_at(empty.path(), &filter, Default::default()).await);
    }

    #[tokio::test]
    async fn probe_counts_pass_through_folder() {
        let dir = tempfile::tempdir().unwrap();
        tokio::fs::create_dir(dir.path().join("a")).await.unwrap();
        tokio::fs::write(dir.path().join("a/x.pdf"), b"x")
            .await
            .unwrap();
        assert!(
            root_has_content_at(
                dir.path(),
                &local_filter(&["**/*.pdf"], &[]),
                Default::default()
            )
            .await
        );
    }

    fn filter_root_config(dir: &Path) -> crate::config::Config {
        let mut cfg = crate::config::auth_only_config();
        let mut r = root_cfg(&[], &[]);
        r.local_path = dir.to_path_buf();
        r.filter_file = Some("sync-filter.txt".into());
        cfg.sync.push(r);
        cfg
    }

    fn sub_filter_engine(root: &Path, tokens: &Path, pool: sqlx::SqlitePool) -> super::SyncEngine {
        sub_filter_engine_at(root, tokens, pool, "share/boxyncd-filter.txt")
    }

    fn sub_filter_engine_at(
        root: &Path,
        tokens: &Path,
        pool: sqlx::SqlitePool,
        filter_file: &str,
    ) -> super::SyncEngine {
        let mut cfg = crate::config::auth_only_config();
        let mut r = root_cfg(&["*"], &[]);
        r.local_path = root.to_path_buf();
        r.filter_file = Some(filter_file.into());
        cfg.sync.push(r);
        offline_engine_with(pool, tokens, cfg)
    }

    async fn confirm_all(pool: &sqlx::SqlitePool, root: &Path) {
        confirm_all_at(pool, root, "share/boxyncd-filter.txt").await;
    }

    async fn confirm_all_at(pool: &sqlx::SqlitePool, root: &Path, filter_file: &str) {
        let lp = root.display().to_string();
        state::bind_filter_state(pool, 0, &lp, filter_file)
            .await
            .unwrap();
        let key =
            super::filter::rules_key(root, &super::filter::FilterRules::from_normalized("INC *"));
        state::confirm_filter(pool, 0, "INC *", &key, "2026-12-14T00:00:00Z")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn targeted_control_only_folder_is_not_synced() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let p = root.path();
        let pool = mem_pool().await;
        let engine = sub_filter_engine(p, tokens.path(), pool.clone());
        confirm_all(&pool, p).await;
        let allowed = |rel: &'static str| {
            let engine = &engine;
            async move {
                engine
                    .targeted_path_allowed(0, super::Side::Local, rel)
                    .await
                    .unwrap()
            }
        };

        // Created for the filter file, before and after the file is written.
        tokio::fs::create_dir(p.join("share")).await.unwrap();
        assert!(!allowed("share").await);
        tokio::fs::write(p.join("share/boxyncd-filter.txt"), b"INC *")
            .await
            .unwrap();
        tokio::fs::write(p.join("share/boxyncd-filter-report.txt"), b"r")
            .await
            .unwrap();
        assert!(!allowed("share").await);

        // Any other folder, even an empty one, syncs as before.
        tokio::fs::create_dir(p.join("empty")).await.unwrap();
        assert!(allowed("empty").await);

        // A synced entry below makes the folder sync.
        tokio::fs::create_dir(p.join("share/sub")).await.unwrap();
        assert!(allowed("share").await);
        tokio::fs::remove_dir(p.join("share/sub")).await.unwrap();
        tokio::fs::write(p.join("share/notes.txt"), b"n")
            .await
            .unwrap();
        assert!(allowed("share").await);
        tokio::fs::remove_file(p.join("share/notes.txt"))
            .await
            .unwrap();
        assert!(!allowed("share").await);

        // A folder boxyncd already syncs keeps syncing.
        let mut e = entry("share");
        e.sync_root_index = 0;
        e.entry_type = "folder".into();
        state::upsert(&pool, &e).await.unwrap();
        assert!(allowed("share").await);
    }

    #[tokio::test]
    async fn full_walk_drops_control_only_folder() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let p = root.path();
        tokio::fs::create_dir(p.join("share")).await.unwrap();
        tokio::fs::write(p.join("share/boxyncd-filter.txt"), b"INC *")
            .await
            .unwrap();
        tokio::fs::write(p.join("share/boxyncd-filter-report.txt"), b"r")
            .await
            .unwrap();
        tokio::fs::write(p.join("a.txt"), b"a").await.unwrap();
        let pool = mem_pool().await;
        let engine = sub_filter_engine(p, tokens.path(), pool.clone());
        confirm_all(&pool, p).await;
        let super::RootFilter::Ready(filter) =
            engine.root_filter(0, super::Side::Local).await.unwrap()
        else {
            panic!("expected ready");
        };

        let super::LocalWalk {
            entries: mut local,
            unsynced,
            ..
        } = engine
            .walk_local_tree(p, &filter, &std::collections::HashMap::new(), true)
            .await
            .unwrap();
        let mut remote = Vec::new();
        filter.prune_pass_through(&mut local, &mut remote);
        super::reconciler::prune_unsynced_only_dirs(
            &mut local,
            &mut remote,
            &[],
            &unsynced,
            &super::UnsyncedDirs::new(),
        );
        let got: Vec<&str> = local.iter().map(|e| e.relative_path.as_str()).collect();
        assert_eq!(got, ["a.txt"]);

        // The vanished-root probe does not count it as content.
        tokio::fs::remove_file(p.join("a.txt")).await.unwrap();
        assert!(!root_has_content_at(p, &filter, Default::default()).await);
    }

    #[tokio::test]
    async fn nested_control_only_folders_are_not_synced() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let p = root.path();
        let ff = "a/b/boxyncd-filter.txt";
        tokio::fs::create_dir_all(p.join("a/b")).await.unwrap();
        tokio::fs::write(p.join(ff), b"INC *").await.unwrap();
        tokio::fs::write(p.join("a/b/boxyncd-filter-report.txt"), b"r")
            .await
            .unwrap();
        tokio::fs::write(p.join("top.txt"), b"t").await.unwrap();
        let pool = mem_pool().await;
        let engine = sub_filter_engine_at(p, tokens.path(), pool.clone(), ff);
        confirm_all_at(&pool, p, ff).await;

        // Targeted: neither folder goes to Box.
        for rel in ["a", "a/b"] {
            assert!(
                !engine
                    .targeted_path_allowed(0, super::Side::Local, rel)
                    .await
                    .unwrap(),
                "{rel} was allowed"
            );
        }

        // Full sync: both folders are dropped.
        let super::RootFilter::Ready(filter) =
            engine.root_filter(0, super::Side::Local).await.unwrap()
        else {
            panic!("expected ready");
        };
        let super::LocalWalk {
            entries: mut local,
            unsynced,
            ..
        } = engine
            .walk_local_tree(p, &filter, &std::collections::HashMap::new(), true)
            .await
            .unwrap();
        let mut remote = Vec::new();
        filter.prune_pass_through(&mut local, &mut remote);
        super::reconciler::prune_unsynced_only_dirs(
            &mut local,
            &mut remote,
            &[],
            &unsynced,
            &super::UnsyncedDirs::new(),
        );
        let got: Vec<&str> = local.iter().map(|e| e.relative_path.as_str()).collect();
        assert_eq!(got, ["top.txt"]);

        // Not content for the vanished-root probe either.
        tokio::fs::remove_file(p.join("top.txt")).await.unwrap();
        assert!(!root_has_content_at(p, &filter, Default::default()).await);

        // A synced file next to the nested folder makes "a" sync.
        tokio::fs::write(p.join("a/x.txt"), b"x").await.unwrap();
        assert!(
            engine
                .targeted_path_allowed(0, super::Side::Local, "a")
                .await
                .unwrap()
        );
        assert!(
            !engine
                .targeted_path_allowed(0, super::Side::Local, "a/b")
                .await
                .unwrap()
        );
    }

    /// A mount point whose file system is not mounted: the folder is empty
    /// while the database still tracks files in it.
    #[tokio::test]
    async fn unmounted_root_with_sub_filter_file_is_suspended() {
        for pre_existing in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let tokens = tempfile::tempdir().unwrap();
            let p = root.path();
            let pool = mem_pool().await;
            let engine = sub_filter_engine(p, tokens.path(), pool.clone());
            confirm_all(&pool, p).await;
            for i in 0..3 {
                let mut e = entry(&format!("f{i}.txt"));
                e.sync_root_index = 0;
                state::upsert(&pool, &e).await.unwrap();
            }
            if pre_existing {
                // Left behind by an earlier version.
                tokio::fs::create_dir(p.join("share")).await.unwrap();
                tokio::fs::write(p.join("share/boxyncd-filter.txt"), b"INC *")
                    .await
                    .unwrap();
            }

            engine.prepare_filters().await.unwrap();
            engine.process_filter_file(0).await.unwrap();
            if !pre_existing {
                let left: Vec<_> = std::fs::read_dir(p).unwrap().collect();
                assert!(left.is_empty(), "the empty mount point got {left:?}");
            }

            engine.sync_root(0).await.unwrap();
            assert!(
                state::is_suspended(&pool, 0).await.unwrap(),
                "pre_existing={pre_existing}"
            );
            assert_eq!(state::get_all_for_root(&pool, 0).await.unwrap().len(), 3);
        }
    }

    #[tokio::test]
    async fn filter_file_is_written_into_a_root_with_content() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let p = root.path();
        let pool = mem_pool().await;
        let engine = sub_filter_engine(p, tokens.path(), pool.clone());
        let mut e = entry("f.txt");
        e.sync_root_index = 0;
        state::upsert(&pool, &e).await.unwrap();
        tokio::fs::write(p.join("f.txt"), b"x").await.unwrap();
        engine.prepare_filters().await.unwrap();
        assert!(p.join("share/boxyncd-filter.txt").is_file());

        // A fresh root that tracks nothing gets it too.
        let fresh = tempfile::tempdir().unwrap();
        let engine = sub_filter_engine(fresh.path(), tokens.path(), mem_pool().await);
        engine.prepare_filters().await.unwrap();
        assert!(fresh.path().join("share/boxyncd-filter.txt").is_file());
    }

    /// A dry-run on a new installation: there is no database file yet.
    #[tokio::test]
    async fn dry_run_without_a_database_lists_box_deletes() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("a.txt"), b"a").unwrap();
        let pool = crate::db::memory_db().await.unwrap();
        let engine = upload_engine(root.path(), tokens.path(), pool.clone());
        *engine.client.test_folders.lock().unwrap() =
            Some([("123".into(), vec![box_item("file", "box-only.txt")])].into());

        let super::DryRunPlan::Actions { actions: plan, .. } =
            engine.dry_run().await.remove(0).1.unwrap()
        else {
            panic!("the root has no filter file to wait for");
        };
        assert!(
            plan.iter().any(|a| matches!(a,
                super::SyncAction::DeleteRemote { relative_path, .. }
                    if relative_path == "box-only.txt")),
            "{plan:?}"
        );

        assert!(state::get_all_for_root(&pool, 0).await.unwrap().is_empty());
        assert!(state::get_filter_state(&pool, 0).await.unwrap().is_none());
        assert!(!state::is_suspended(&pool, 0).await.unwrap());
        // The data lives as long as the one connection.
        let options = pool.options();
        assert_eq!(options.get_max_connections(), 1);
        assert_eq!(options.get_idle_timeout(), None);
        assert_eq!(options.get_max_lifetime(), None);
    }

    #[tokio::test]
    async fn waiting_root_syncs_nothing() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        tokio::fs::write(root.path().join("a.txt"), b"a")
            .await
            .unwrap();
        let pool = mem_pool().await;
        let engine =
            offline_engine_with(pool.clone(), tokens.path(), filter_root_config(root.path()));
        let mut e = entry("a.txt");
        e.sync_root_index = 0;
        state::upsert(&pool, &e).await.unwrap();

        assert!(matches!(
            engine.root_filter(0, super::Side::Local).await.unwrap(),
            super::RootFilter::Waiting
        ));
        engine.sync_root(0).await.unwrap();
        assert!(!state::is_suspended(&pool, 0).await.unwrap());
        engine.sync_local_change(0, "a.txt").await.unwrap();
        assert!(matches!(
            engine.dry_run().await.remove(0).1.unwrap(),
            super::DryRunPlan::WaitsForFilter
        ));
        assert_eq!(state::get_all_for_root(&pool, 0).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn waiting_root_is_never_suspended() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let pool = mem_pool().await;
        let engine =
            offline_engine_with(pool.clone(), tokens.path(), filter_root_config(root.path()));
        for i in 0..5 {
            let mut e = entry(&format!("f{i}.txt"));
            e.sync_root_index = 0;
            state::upsert(&pool, &e).await.unwrap();
        }
        engine.sync_root(0).await.unwrap();
        assert!(!state::is_suspended(&pool, 0).await.unwrap());
    }

    #[tokio::test]
    async fn confirmed_root_is_ready_and_stale_binding_is_waiting() {
        let root = tempfile::tempdir().unwrap();
        let tokens = tempfile::tempdir().unwrap();
        let pool = mem_pool().await;
        let engine =
            offline_engine_with(pool.clone(), tokens.path(), filter_root_config(root.path()));
        let lp = root.path().display().to_string();
        let key_a = super::filter::rules_key(
            root.path(),
            &super::filter::FilterRules::from_normalized("INC a/**"),
        );

        // Confirmed for another filter file: still waiting.
        state::bind_filter_state(&pool, 0, &lp, "other.txt")
            .await
            .unwrap();
        state::confirm_filter(&pool, 0, "INC a/**", &key_a, "2026-12-14T00:00:00Z")
            .await
            .unwrap();
        assert!(matches!(
            engine.root_filter(0, super::Side::Local).await.unwrap(),
            super::RootFilter::Waiting
        ));

        // Matching binding with confirmed rules: ready and narrowed.
        state::bind_filter_state(&pool, 0, &lp, "sync-filter.txt")
            .await
            .unwrap();
        state::confirm_filter(&pool, 0, "INC a/**", &key_a, "2026-12-14T00:00:00Z")
            .await
            .unwrap();
        match engine.root_filter(0, super::Side::Local).await.unwrap() {
            super::RootFilter::Ready(f) => {
                assert!(f.allows("a/x.txt", false));
                assert!(!f.allows("b/x.txt", false));
            }
            super::RootFilter::Waiting => panic!("expected ready"),
        }
    }
}
