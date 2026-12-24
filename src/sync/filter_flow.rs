//! Glue between a root's filter file and the engine: writes the template,
//! builds the report and stores confirmed rules.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use super::filter::{self, Activation, FilterRules, ParsedFilter, PathFilter, ReportedKey, Side};
use super::filter_report::{self, ReportData, ReportInput, ReportStatus};
use super::state::{self, FilterState};
use super::{
    RootFilter, SyncEngine, SyncEntry, control_only_folder, count_expecting_content,
    filter_folders_on_disk, root_has_content_at, trashes_outside_rules,
};
use crate::config::{Direction, SyncRoot};

/// What processing a filter file changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilterOutcome {
    /// The rules in the file were confirmed just now.
    pub activated: bool,
}

/// How long a filter file must stay unchanged before it is processed.
pub const FILTER_QUIET: Duration = Duration::from_secs(10);

/// Decides when the filter file of a root is processed: once it has been
/// quiet for `FILTER_QUIET` since it was last marked, and never twice at
/// the same time for one root.
#[derive(Debug, Default)]
pub struct FilterScheduler {
    marked: HashMap<usize, Instant>,
    running: HashSet<usize>,
}

impl FilterScheduler {
    pub fn new() -> Self {
        Self::default()
    }

    /// Note that the filter file of `root` changed at `now`. A later mark
    /// restarts the quiet time; an earlier one does not shorten it.
    pub fn mark(&mut self, root: usize, now: Instant) {
        let at = self.marked.entry(root).or_insert(now);
        *at = (*at).max(now);
    }

    /// The roots that have been quiet long enough and are not running.
    /// They count as running until `finished` is called for them.
    pub fn due(&mut self, now: Instant) -> Vec<usize> {
        let mut due: Vec<usize> = self
            .marked
            .iter()
            .filter(|(root, at)| {
                !self.running.contains(root) && now.saturating_duration_since(**at) >= FILTER_QUIET
            })
            .map(|(root, _)| *root)
            .collect();
        due.sort_unstable();
        for root in &due {
            self.marked.remove(root);
            self.running.insert(*root);
        }
        due
    }

    /// Processing of `root` ended; a mark made meanwhile counts again.
    pub fn finished(&mut self, root: usize) {
        self.running.remove(&root);
    }
}

impl SyncEngine {
    /// Bind the filter state of a root to its configured local path and
    /// filter file, in the same string forms `root_filter` compares.
    async fn bind_filter(&self, root_index: i64) -> Result<Option<FilterState>> {
        let root = &self.config.sync[root_index as usize];
        let Some(filter_rel) = root.filter_rel() else {
            return Ok(None);
        };
        let local_path = root.local_path.display().to_string();
        state::bind_filter_state(&self.pool, root_index, &local_path, &filter_rel)
            .await
            .map(Some)
    }

    /// At start-up: drop the filter state of roots without a filter file,
    /// bind the others and write their filter file if it is missing.
    pub async fn prepare_filters(&self) -> Result<()> {
        for index in 0..self.config.sync.len() {
            let root_index = index as i64;
            match self.bind_filter(root_index).await? {
                None => state::drop_filter_state(&self.pool, root_index).await?,
                Some(st) => {
                    if let Err(e) = self.ensure_filter_file(root_index, &st).await {
                        tracing::error!(
                            root = %self.config.sync[index].local_path.display(),
                            error = %e,
                            "cannot write the filter file"
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// Write the filter file of a root when it is missing: the confirmed
    /// rules with their CNF line, or the template while waiting. Missing
    /// folders below the root are created; a missing root is left alone.
    async fn ensure_filter_file(&self, root_index: i64, st: &FilterState) -> Result<()> {
        let root = &self.config.sync[root_index as usize];
        let Some(filter_rel) = root.filter_rel() else {
            return Ok(());
        };
        if !tokio::fs::metadata(&root.local_path)
            .await
            .is_ok_and(|m| m.is_dir())
        {
            return Ok(());
        }
        let path = root.local_path.join(&filter_rel);
        if tokio::fs::symlink_metadata(&path).await.is_ok() {
            self.release_filter_file(root_index);
            return Ok(());
        }
        // A root that tracks files but holds nothing except control files
        // looks like a mount point whose file system is not mounted. Writing
        // there would make the later mount fail, and a folder made for the
        // filter file must not look like content to the vanished-root guard.
        // An upload-only root syncs nothing while it is empty, so for it the
        // same holds while it tracks nothing. A new two-way root may well be
        // empty and needs the template to start.
        let control = PathFilter::new(root, Side::Local);
        // With tracked files the vanished-root guard has to see content: once
        // the folder of the filter file is there, its row no longer counts.
        let has_content = root_has_content_at(&root.local_path, &control, self.charset()).await;
        let present = filter_folders_on_disk(&root.local_path, &control, self.charset()).await;
        let tracks_files = count_expecting_content(&self.pool, root_index, &present).await? > 0;
        let empty = if tracks_files {
            !has_content
        } else {
            root.is_upload_only()
                && !holds_more_than_control_files(&root.local_path, &control, self.charset()).await
        };
        if empty {
            if self
                .held_filter_files
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(root_index)
            {
                let reason = if tracks_files {
                    "the sync folder is empty although boxyncd tracks files in it"
                } else {
                    "the folder of this upload-only root is still empty"
                };
                tracing::warn!(
                    root = %root.local_path.display(),
                    path = %path.display(),
                    "not writing the filter file: {reason} (file system not mounted?)"
                );
            }
            return Ok(());
        }
        self.release_filter_file(root_index);

        let mut dir = root.local_path.clone();
        let mut parts: Vec<&str> = filter_rel.split('/').collect();
        parts.pop();
        for part in parts {
            let next = dir.join(part);
            match tokio::fs::create_dir(&next).await {
                Ok(()) => adopt_owner(&next, &dir),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => {
                    return Err(e)
                        .with_context(|| format!("Failed to create folder {}", next.display()));
                }
            }
            dir = next;
        }

        let text = match (&st.confirmed_rules, &st.confirmed_key) {
            (Some(rules), Some(key)) => filter::confirmed_file_text(
                &root.local_path,
                &FilterRules::from_normalized(rules),
                key,
                root.direction(),
            ),
            _ => filter::template_text(&root.local_path, root.direction()),
        };
        // create_new: never overwrite a file that appeared meanwhile.
        let file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .await;
        let mut file = match file {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Ok(()),
            Err(e) => {
                return Err(e).with_context(|| format!("Failed to create {}", path.display()));
            }
        };
        // A tokio file finishes its write in the background unless flushed.
        file.write_all(text.as_bytes())
            .await
            .with_context(|| format!("Failed to write {}", path.display()))?;
        file.flush()
            .await
            .with_context(|| format!("Failed to write {}", path.display()))?;
        adopt_owner(&path, &dir);
        tracing::info!(path = %path.display(), "wrote the filter file");
        Ok(())
    }

    fn release_filter_file(&self, root_index: i64) {
        self.held_filter_files
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&root_index);
    }

    /// Whether the missing filter file of a root is not written because the
    /// folder holds no content yet.
    pub fn filter_file_is_held(&self, root_index: i64) -> bool {
        self.held_filter_files
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&root_index)
    }

    /// Read a root's filter file, confirm its rules when the CNF line counts,
    /// and write the report next to it. Does nothing when the last report is
    /// still current, see `report_is_current`.
    pub async fn process_filter_file(&self, root_index: i64) -> Result<FilterOutcome> {
        let inactive = FilterOutcome { activated: false };
        let root = &self.config.sync[root_index as usize];
        let (Some(filter_rel), Some(report_rel)) = (root.filter_rel(), root.report_rel()) else {
            return Ok(inactive);
        };
        let Some(st) = self.bind_filter(root_index).await? else {
            return Ok(inactive);
        };
        if let Err(e) = self.ensure_filter_file(root_index, &st).await {
            tracing::error!(root = %root.local_path.display(), error = %e, "cannot write the filter file");
        }

        let filter_path = root.local_path.join(&filter_rel);
        let report_path = root.local_path.join(&report_rel);
        let bytes = match tokio::fs::read(&filter_path).await {
            Ok(b) => b,
            // ensure_filter_file already said why it is missing.
            Err(e)
                if e.kind() == std::io::ErrorKind::NotFound
                    && self.filter_file_is_held(root_index) =>
            {
                return Ok(inactive);
            }
            Err(e) => {
                tracing::error!(
                    path = %filter_path.display(),
                    error = %e,
                    "cannot read the filter file"
                );
                return Ok(inactive);
            }
        };
        let sha = sha256_hex(&bytes);
        let parsed = match filter::decode_filter_bytes(&bytes, self.charset()) {
            Ok(text) => filter::parse_filter(&text),
            Err(e) => ParsedFilter {
                rules: FilterRules::default(),
                cnf: None,
                errors: vec![e],
                old_header: false,
                two_way_header: false,
                upload_header: false,
            },
        };
        let key = filter::root_rules_key(root, &parsed.rules);
        // A file with errors has no key.
        let current_key = parsed.errors.is_empty().then_some(key.as_str());
        if report_is_current(
            st.source_sha256.as_deref(),
            &sha,
            tokio::fs::try_exists(&report_path).await.unwrap_or(false),
            st.reported_key.as_deref(),
            current_key,
        ) {
            return Ok(inactive);
        }
        let now = Utc::now();
        let activation = filter::decide_activation(&parsed, &key, last_report(&st).as_ref(), now);

        // A confirmation that no longer counts leaves the root waiting.
        let mut confirmed_key = confirmed_rules(root, &st).and(st.confirmed_key.clone());
        let activated = activation == Activation::Activate;
        if activated {
            state::confirm_filter(
                &self.pool,
                root_index,
                &parsed.rules.normalized(),
                &key,
                &now.to_rfc3339(),
            )
            .await?;
            confirmed_key = Some(key.clone());
            tracing::info!(root = %root.local_path.display(), key = %key, "filter rules confirmed");
            // The activation is committed. A failing walk must not undo it
            // or make the next call activate again.
            if let Err(e) = self.untrack_outside_filter(root_index).await {
                tracing::error!(
                    root = %root.local_path.display(),
                    error = %e,
                    "cannot drop entries outside the confirmed filter"
                );
            }
        }

        let status = if !parsed.errors.is_empty() {
            ReportStatus::Errors
        } else if confirmed_key.as_deref() == Some(key.as_str())
            && parsed.cnf.as_deref() == Some(key.as_str())
        {
            ReportStatus::Active
        } else {
            ReportStatus::NotActive
        };
        // After an activation a failing report must not leave the old
        // "NOT ACTIVE" report on disk: write one without the numbers.
        let mut data_error: Option<String> = None;
        let data = match status {
            ReportStatus::Errors => None,
            _ => match self.report_data(root_index, &parsed.rules).await {
                Ok(d) => Some(d),
                Err(e) if activated => {
                    tracing::error!(
                        root = %root.local_path.display(),
                        error = format!("{e:#}"),
                        "cannot build the filter report"
                    );
                    data_error = Some(format!("{e:#}"));
                    None
                }
                Err(e) => return Err(e),
            },
        };
        // Without the Box side, the report of an upload-only root cannot show
        // what would be trashed: it carries no key and is built again.
        let withheld = root.is_upload_only()
            && current_key.is_some()
            && !data.as_ref().is_some_and(|d| d.box_reachable);
        let reported_key = current_key.filter(|_| !withheld);
        {
            let text = filter_report::render(&ReportInput {
                status,
                direction: root.direction(),
                generated_at: now,
                root: &root.local_path,
                filter_rel: &filter_rel,
                data: data.as_ref(),
                data_error: data_error.as_deref(),
                rules: &parsed.rules,
                errors: &parsed.errors,
                key: reported_key,
                cnf_was_present: parsed.cnf.is_some(),
                stale: activation == Activation::Stale,
                has_confirmed: confirmed_key.is_some(),
                old_header: parsed.old_header,
                wrong_header: match root.direction() {
                    Direction::Both => parsed.upload_header,
                    Direction::Upload => parsed.two_way_header,
                },
            });
            match tokio::fs::write(&report_path, text).await {
                Ok(()) => adopt_owner(
                    &report_path,
                    filter_path.parent().unwrap_or(&root.local_path),
                ),
                Err(e) => tracing::error!(
                    path = %report_path.display(),
                    error = %e,
                    "cannot write the filter report"
                ),
            }
        }
        state::record_report(
            &self.pool,
            root_index,
            reported_key,
            parsed.cnf.as_deref(),
            (!withheld).then_some(sha.as_str()),
            &now.to_rfc3339(),
        )
        .await?;
        Ok(FilterOutcome { activated })
    }

    /// Forget the database entries that the confirmed filter no longer
    /// covers on either side. Nothing on disk or on Box is touched.
    async fn untrack_outside_filter(&self, root_index: i64) -> Result<()> {
        let (RootFilter::Ready(local), RootFilter::Ready(remote)) = (
            self.root_filter(root_index, Side::Local).await?,
            self.root_filter(root_index, Side::Remote).await?,
        ) else {
            return Ok(());
        };
        let ids: Vec<i64> = state::get_all_for_root(&self.pool, root_index)
            .await?
            .iter()
            .filter(|e| {
                let is_dir = e.entry_type == "folder";
                !local.allows(&e.relative_path, is_dir) && !remote.allows(&e.relative_path, is_dir)
            })
            .map(|e| e.id)
            .collect();
        let removed = state::delete_entries_by_id(&self.pool, &ids).await?;
        if removed > 0 {
            tracing::info!(
                count = removed,
                "entries outside the confirmed filter are no longer synced"
            );
        }
        Ok(())
    }

    /// Walk both trees with the config rules narrowed by `rules` and sort
    /// the files by what a sync would do. Box being unreachable is not an
    /// error: the data then covers the local side only.
    async fn report_data(&self, root_index: i64, rules: &FilterRules) -> Result<ReportData> {
        let root = &self.config.sync[root_index as usize];
        let local_filter = PathFilter::new(root, Side::Local).with_rules(rules);
        let remote_filter = PathFilter::new(root, Side::Remote).with_rules(rules);
        let db = state::get_all_for_root(&self.pool, root_index).await?;
        let db_by_path: std::collections::HashMap<&str, &SyncEntry> =
            db.iter().map(|e| (e.relative_path.as_str(), e)).collect();
        let local = self
            .walk_local_tree(&root.local_path, &local_filter, &db_by_path, false)
            .await?;
        let (remote, skipped) = match self
            .walk_remote_tree(
                &root.box_folder_id,
                "",
                &remote_filter,
                trashes_outside_rules(root),
            )
            .await
        {
            Ok((entries, _, skipped)) => (Some(entries), skipped),
            Err(e) => {
                tracing::warn!(
                    root = %root.local_path.display(),
                    error = %e,
                    "Box not reachable, the filter report covers the local side only"
                );
                (None, Vec::new())
            }
        };
        // A sync leaves both kinds of paths alone.
        let mut left_alone = local.replaced_items(root, &local_filter, &db);
        left_alone.extend(local.unreadable);
        let mut data = filter_report::classify(
            &local.entries,
            remote.as_deref(),
            &db,
            &local_filter,
            root.direction(),
            &skipped,
            &left_alone,
        );
        // The same check that keeps a sync pass from running.
        data.waits_for_content = root.is_upload_only()
            && !root_has_content_at(&root.local_path, &local_filter, self.charset()).await;
        Ok(data)
    }
}

/// Whether the last report still describes the filter file and the root's
/// configuration: nothing changed that gives another key. The keys are
/// `None` for a file with errors, which has none. A report built without
/// the Box data it needs stores no `stored_sha` and is never current.
pub fn report_is_current(
    stored_sha: Option<&str>,
    file_sha: &str,
    report_exists: bool,
    reported_key: Option<&str>,
    current_key: Option<&str>,
) -> bool {
    report_exists && stored_sha == Some(file_sha) && reported_key == current_key
}

/// The confirmed filter-file rules of a root, if the confirmation still
/// counts: it was made for this local path and filter file, and its key is
/// the one the rules and the root's configuration give now. That leaves out
/// a key of another version (a 0.10 daemon still running after the
/// migration, which checked the rules under the unordered reading) and, for
/// an upload-only root, a changed direction, Box folder or config rules.
pub fn confirmed_rules(root: &SyncRoot, st: &FilterState) -> Option<FilterRules> {
    if st.local_path != root.local_path.display().to_string()
        || root.filter_rel().as_deref() != Some(st.filter_file.as_str())
    {
        return None;
    }
    let rules = FilterRules::from_normalized(st.confirmed_rules.as_deref()?);
    (st.confirmed_key.as_deref()? == filter::root_rules_key(root, &rules)).then_some(rules)
}

/// The key of the last report, if one was written and its time is readable.
fn last_report(st: &FilterState) -> Option<ReportedKey> {
    let written_at = DateTime::parse_from_rfc3339(st.reported_at.as_deref()?)
        .ok()?
        .with_timezone(&Utc);
    Some(ReportedKey {
        key: st.reported_key.clone()?,
        written_at,
        source_cnf: st.reported_source_cnf.clone(),
    })
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Give `path` the owner and group of `from_dir`, so files the daemon
/// creates in a shared folder belong to that folder's people. Failure is
/// only logged.
fn adopt_owner(path: &Path, from_dir: &Path) {
    use std::os::unix::fs::MetadataExt;
    let (uid, gid) = match std::fs::metadata(from_dir) {
        Ok(m) => (m.uid(), m.gid()),
        Err(e) => {
            tracing::warn!(path = %from_dir.display(), error = %e, "cannot read folder owner");
            return;
        }
    };
    if std::fs::symlink_metadata(path).is_ok_and(|m| m.uid() == uid && m.gid() == gid) {
        return;
    }
    if let Err(e) = std::os::unix::fs::chown(path, Some(uid), Some(gid)) {
        tracing::warn!(
            path = %path.display(),
            error = %e,
            "cannot give the file the owner of its folder"
        );
    }
}

/// Whether the top level of `base` holds anything other than control files
/// and folders that hold only control files. A missing or unreadable folder
/// holds nothing.
async fn holds_more_than_control_files(
    base: &Path,
    filter: &PathFilter,
    charset: crate::util::path::LegacyCharset,
) -> bool {
    let Ok(mut rd) = tokio::fs::read_dir(base).await else {
        return false;
    };
    while let Ok(Some(entry)) = rd.next_entry().await {
        let (name, _) = crate::util::path::name_to_key(&entry.file_name(), charset);
        if filter.is_control_file(&name) {
            continue;
        }
        let is_dir = entry.file_type().await.is_ok_and(|t| t.is_dir());
        if is_dir
            && filter.leads_to_control_file(&name)
            && control_only_folder(base, &name, filter, charset).await
        {
            continue;
        }
        return true;
    }
    false
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use tempfile::TempDir;

    use super::*;
    use crate::sync::SyncAction;
    use crate::sync::filter::{parse_filter, root_rules_key};
    use crate::sync::guard_tests::{mem_pool, offline_engine_with};
    use crate::sync::reconciler::RemoteKind;

    const FILTER: &str = "boxyncd-filter.txt";
    const REPORT: &str = "boxyncd-filter-report.txt";

    /// An item on Box: `(type, ID, name, size)`.
    type BoxItem<'a> = (&'a str, &'a str, &'a str, u64);

    /// One root with a filter file and an engine without Box access.
    struct Fixture {
        root: TempDir,
        _tokens: TempDir,
        engine: SyncEngine,
    }

    impl Fixture {
        async fn new(filter_file: &str) -> Fixture {
            let root = tempfile::tempdir().unwrap();
            let tokens = tempfile::tempdir().unwrap();
            let mut sr: SyncRoot = toml::from_str("local_path='/s'\nbox_folder_id='1'").unwrap();
            sr.local_path = root.path().to_path_buf();
            sr.filter_file = Some(filter_file.into());
            let mut cfg = crate::config::auth_only_config();
            cfg.sync.push(sr);
            let engine = offline_engine_with(mem_pool().await, tokens.path(), cfg);
            Fixture {
                root,
                _tokens: tokens,
                engine,
            }
        }

        fn path(&self, rel: &str) -> PathBuf {
            self.root.path().join(rel)
        }

        fn write(&self, rel: &str, text: &str) {
            std::fs::write(self.path(rel), text).unwrap();
        }

        fn read(&self, rel: &str) -> String {
            std::fs::read_to_string(self.path(rel)).unwrap()
        }

        fn report(&self) -> String {
            self.read(REPORT)
        }

        fn key(&self, rules: &str) -> String {
            root_rules_key(&self.engine.config.sync[0], &parse_filter(rules).rules)
        }

        /// An upload-only root with these config rules.
        async fn upload(rules: &[&str]) -> Fixture {
            let mut f = Fixture::new(FILTER).await;
            f.set_direction(Direction::Upload);
            f.set_config_rules(rules);
            f
        }

        fn set_direction(&mut self, direction: Direction) {
            let value = match direction {
                Direction::Both => "both",
                Direction::Upload => "upload",
            };
            self.engine.config.sync[0].direction_raw = Some(value.into());
        }

        fn set_config_rules(&mut self, rules: &[&str]) {
            self.engine.config.sync[0].rules = Some(rules.iter().map(|s| s.to_string()).collect());
        }

        /// Let Box answer with these folders: `(folder ID, items)`. The root
        /// is folder 1.
        fn box_has(&self, folders: &[(&str, &[BoxItem])]) {
            let folders = folders
                .iter()
                .map(|(id, items)| {
                    let items = items
                        .iter()
                        .map(|(kind, id, name, size)| {
                            serde_json::from_value(serde_json::json!({
                                "type": kind, "id": id, "name": name, "size": size, "sha1": "box"
                            }))
                            .unwrap()
                        })
                        .collect();
                    (id.to_string(), items)
                })
                .collect();
            *self.engine.client.test_folders.lock().unwrap() = Some(folders);
        }

        fn box_goes_away(&self) {
            *self.engine.client.test_folders.lock().unwrap() = None;
        }

        async fn is_waiting(&self) -> bool {
            matches!(self.local_filter().await, RootFilter::Waiting)
        }

        async fn process(&self) -> bool {
            self.engine.process_filter_file(0).await.unwrap().activated
        }

        async fn state(&self) -> Option<state::FilterState> {
            state::get_filter_state(&self.engine.pool, 0).await.unwrap()
        }

        async fn local_filter(&self) -> RootFilter {
            self.engine.root_filter(0, Side::Local).await.unwrap()
        }

        /// Write `rules`, let a report be built, then confirm its key.
        async fn activate(&self, rules: &str) -> String {
            self.engine.prepare_filters().await.unwrap();
            self.write(FILTER, rules);
            assert!(!self.process().await);
            let key = self.key(rules);
            self.write(FILTER, &format!("{rules}\nCNF {key}\n"));
            assert!(self.process().await);
            key
        }
    }

    fn entry(path: &str) -> SyncEntry {
        SyncEntry {
            id: 0,
            sync_root_index: 0,
            box_id: Some("9".into()),
            box_parent_id: Some("1".into()),
            entry_type: "file".into(),
            relative_path: path.into(),
            local_sha1: Some("s".into()),
            remote_sha1: Some("s".into()),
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
    async fn activation_with_failing_report_data_still_reports_active() {
        use std::os::unix::fs::PermissionsExt;
        let f = Fixture::new(FILTER).await;
        std::fs::create_dir(f.path("locked")).unwrap();
        f.engine.prepare_filters().await.unwrap();
        f.write(FILTER, "INC locked\n");
        assert!(!f.process().await);
        assert!(f.report().starts_with("STATUS: NOT ACTIVE"));
        let key = f.key("INC locked\n");
        // The folder becomes unreadable, so the report data cannot be built.
        std::fs::set_permissions(f.path("locked"), std::fs::Permissions::from_mode(0o000)).unwrap();
        f.write(FILTER, &format!("INC locked\nCNF {key}\n"));
        let activated = f.process().await;
        std::fs::set_permissions(f.path("locked"), std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(activated);
        let report = f.report();
        assert!(report.starts_with("STATUS: ACTIVE"), "{report}");
        assert!(report.contains("could not be computed"), "{report}");
        assert!(report.contains("INC locked"), "{report}");
        assert!(report.contains(&key), "{report}");
    }

    #[tokio::test]
    async fn template_written_and_report_says_nothing_synced() {
        let f = Fixture::new(FILTER).await;
        f.write("a.txt", "a");
        f.engine.prepare_filters().await.unwrap();
        let parsed = parse_filter(&f.read(FILTER));
        assert!(parsed.errors.is_empty() && parsed.rules.rules.is_empty());
        assert!(!f.process().await);
        let report = f.report();
        assert!(report.starts_with("STATUS: NOT ACTIVE"), "{report}");
        assert!(report.contains("Box could not be reached"), "{report}");
        let total = report
            .lines()
            .find(|l| l.contains("Files that will be synced"))
            .unwrap();
        assert!(total[42..].trim_start().starts_with("0 files"), "{total}");
        assert!(matches!(f.local_filter().await, RootFilter::Waiting));
    }

    #[tokio::test]
    async fn template_goes_into_missing_parent_folders() {
        let f = Fixture::new("conf/sub/filter.txt").await;
        f.engine.prepare_filters().await.unwrap();
        assert!(
            parse_filter(&f.read("conf/sub/filter.txt"))
                .errors
                .is_empty()
        );
        assert!(!f.process().await);
        assert!(
            f.read("conf/sub/filter-report.txt")
                .starts_with("STATUS: NOT ACTIVE")
        );
    }

    /// An empty folder of an upload-only root that tracks nothing may be a
    /// mount point whose file system is not mounted.
    #[tokio::test]
    async fn upload_root_gets_its_template_with_the_first_content() {
        let mut f = Fixture::new("conf/filter.txt").await;
        f.set_direction(Direction::Upload);
        let names = || {
            let entries = std::fs::read_dir(f.root.path()).unwrap();
            let mut names: Vec<_> = entries.map(|e| e.unwrap().file_name()).collect();
            names.sort();
            names
        };
        assert!(!f.engine.filter_file_is_held(0));
        f.engine.prepare_filters().await.unwrap();
        assert!(!f.process().await);
        assert!(names().is_empty(), "{:?}", names());
        assert!(f.engine.filter_file_is_held(0));

        // boxyncd's own files are no content.
        f.write("00-BOXYNCD-ALERT.txt", "alert");
        std::fs::create_dir(f.path("conf")).unwrap();
        f.write("conf/filter-report.txt", "report");
        assert!(!f.process().await);
        assert!(!f.path("conf/filter.txt").exists());

        f.write("a.txt", "a");
        assert!(!f.process().await);
        assert!(!f.engine.filter_file_is_held(0));
        assert!(parse_filter(&f.read("conf/filter.txt")).upload_header);
        assert!(
            f.read("conf/filter-report.txt")
                .starts_with("STATUS: NOT ACTIVE")
        );
    }

    /// Once somebody wrote the filter file, nothing waits for content.
    #[tokio::test]
    async fn filter_file_written_by_hand_is_no_longer_held() {
        let mut f = Fixture::new(FILTER).await;
        f.set_direction(Direction::Upload);
        f.engine.prepare_filters().await.unwrap();
        assert!(f.engine.filter_file_is_held(0));
        f.write(FILTER, "INC *\n");
        assert!(!f.process().await);
        assert!(!f.engine.filter_file_is_held(0));
    }

    #[tokio::test]
    async fn two_way_root_gets_its_template_in_an_empty_folder() {
        let f = Fixture::new(FILTER).await;
        f.engine.prepare_filters().await.unwrap();
        assert!(!f.engine.filter_file_is_held(0));
        assert!(parse_filter(&f.read(FILTER)).two_way_header);
    }

    #[tokio::test]
    async fn missing_root_folder_is_not_created() {
        let f = Fixture::new(FILTER).await;
        std::fs::remove_dir(f.root.path()).unwrap();
        f.engine.prepare_filters().await.unwrap();
        assert!(!f.process().await);
        assert!(!f.root.path().exists());
    }

    #[tokio::test]
    async fn upgrade_forces_recheck() {
        let f = Fixture::new(FILTER).await;
        f.write("a.txt", "a");
        f.activate("INC a.txt").await;
        sqlx::raw_sql(include_str!(
            "../../migrations/20261218000000_recheck_sync_filters.sql"
        ))
        .execute(&f.engine.pool)
        .await
        .unwrap();
        // A file confirmed under 0.10 holds a key made without the version mark.
        let mut h = sha2::Sha256::new();
        sha2::Digest::update(&mut h, format!("{}\nINC a.txt", f.root.path().display()));
        let old_key: String = sha2::Digest::finalize(h)[..4]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        f.write(FILTER, &format!("INC a.txt\nCNF {old_key}\n"));
        assert!(!f.process().await);
        assert!(matches!(f.local_filter().await, RootFilter::Waiting));
        let report = f.report();
        assert!(report.starts_with("STATUS: NOT ACTIVE"), "{report}");
        let new_key = f.state().await.unwrap().reported_key.unwrap();
        assert_ne!(new_key, old_key);
        assert!(report.contains(&format!("CNF {new_key}")), "{report}");
    }

    #[tokio::test]
    async fn confirmation_with_old_key_is_not_used() {
        // A 0.10 daemon still running after the migration can store rules
        // confirmed with a key made without the version mark.
        let f = Fixture::new(FILTER).await;
        f.write("a.txt", "a");
        f.activate("INC a.txt").await;
        sqlx::query("UPDATE sync_filter_state SET confirmed_key = 'deadbeef'")
            .execute(&f.engine.pool)
            .await
            .unwrap();
        assert!(matches!(f.local_filter().await, RootFilter::Waiting));
    }

    #[tokio::test]
    async fn confirm_after_report_activates() {
        let f = Fixture::new(FILTER).await;
        f.write("a.txt", "a");
        f.engine.prepare_filters().await.unwrap();
        f.write(FILTER, "INC a.txt\n");
        assert!(!f.process().await);
        let key = f.key("INC a.txt");
        let report = f.report();
        assert!(report.starts_with("STATUS: NOT ACTIVE"), "{report}");
        assert!(report.contains(&format!("CNF {key}")), "{report}");
        assert_eq!(
            f.state().await.unwrap().reported_key.as_deref(),
            Some(key.as_str())
        );

        f.write(FILTER, &format!("INC a.txt\nCNF {key}\n"));
        assert!(f.process().await);
        let RootFilter::Ready(filter) = f.local_filter().await else {
            panic!("root still waiting");
        };
        assert!(filter.allows("a.txt", false));
        assert!(!filter.allows("b.txt", false));
        let report = f.report();
        assert!(report.starts_with("STATUS: ACTIVE"), "{report}");
    }

    #[tokio::test]
    async fn report_write_failure_keeps_activation() {
        let f = Fixture::new(FILTER).await;
        f.write("a.txt", "a");
        f.engine.prepare_filters().await.unwrap();
        f.write(FILTER, "INC a.txt\n");
        assert!(!f.process().await);
        let key = f.key("INC a.txt");
        // The report path becomes a folder, so the report cannot be written.
        std::fs::remove_file(f.path(REPORT)).unwrap();
        std::fs::create_dir(f.path(REPORT)).unwrap();
        f.write(FILTER, &format!("INC a.txt\nCNF {key}\n"));
        assert!(f.process().await);
        let st = f.state().await.unwrap();
        assert_eq!(st.confirmed_key.as_deref(), Some(key.as_str()));
        assert!(matches!(f.local_filter().await, RootFilter::Ready(_)));
        // The same file text is not processed (and activated) again.
        assert!(!f.process().await);
    }

    #[tokio::test]
    async fn cnf_written_with_rules_does_not_activate() {
        let f = Fixture::new(FILTER).await;
        f.engine.prepare_filters().await.unwrap();
        let key = f.key("INC a.txt");
        f.write(FILTER, &format!("INC a.txt\nCNF {key}\n"));
        assert!(!f.process().await);
        assert!(matches!(f.local_filter().await, RootFilter::Waiting));
        let report = f.report();
        assert!(report.starts_with("STATUS: NOT ACTIVE"), "{report}");
        assert!(
            report.contains("The file already had a CNF line"),
            "{report}"
        );
    }

    #[tokio::test]
    async fn broken_edit_keeps_confirmed_rules() {
        let f = Fixture::new(FILTER).await;
        f.activate("INC a.txt").await;
        f.write(FILTER, "INC b.txt\nBOGUS\n");
        assert!(!f.process().await);
        let report = f.report();
        assert!(report.starts_with("STATUS: ERRORS"), "{report}");
        assert!(report.contains("line 2: unknown line: BOGUS"), "{report}");
        let RootFilter::Ready(filter) = f.local_filter().await else {
            panic!("confirmed rules lost");
        };
        assert!(filter.allows("a.txt", false));
        assert!(!filter.allows("b.txt", false));
        assert_eq!(f.state().await.unwrap().reported_key, None);
    }

    #[tokio::test]
    async fn activation_drops_entries_outside() {
        let f = Fixture::new(FILTER).await;
        f.write("a.txt", "a");
        f.write("b.txt", "b");
        state::upsert(&f.engine.pool, &entry("a.txt"))
            .await
            .unwrap();
        state::upsert(&f.engine.pool, &entry("b.txt"))
            .await
            .unwrap();
        f.activate("INC a.txt").await;
        let left: Vec<String> = state::get_all_for_root(&f.engine.pool, 0)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.relative_path)
            .collect();
        assert_eq!(left, ["a.txt"]);
        assert!(f.path("b.txt").exists());
    }

    #[tokio::test]
    async fn unchanged_file_does_nothing() {
        let f = Fixture::new(FILTER).await;
        f.engine.prepare_filters().await.unwrap();
        f.write(FILTER, "INC a.txt\n");
        assert!(!f.process().await);
        let before = std::fs::metadata(f.path(REPORT))
            .unwrap()
            .modified()
            .unwrap();
        let state_before = f.state().await;
        assert!(!f.process().await);
        let after = std::fs::metadata(f.path(REPORT))
            .unwrap()
            .modified()
            .unwrap();
        assert_eq!(before, after);
        assert_eq!(state_before, f.state().await);
    }

    #[tokio::test]
    async fn deleted_report_is_rebuilt() {
        let f = Fixture::new(FILTER).await;
        f.engine.prepare_filters().await.unwrap();
        assert!(!f.process().await);
        std::fs::remove_file(f.path(REPORT)).unwrap();
        assert!(!f.process().await);
        assert!(f.report().starts_with("STATUS: NOT ACTIVE"));
    }

    #[tokio::test]
    async fn deleted_filter_file_is_recreated_with_cnf() {
        let f = Fixture::new(FILTER).await;
        let key = f.activate("INC a.txt").await;
        std::fs::remove_file(f.path(FILTER)).unwrap();
        assert!(!f.process().await);
        let parsed = parse_filter(&f.read(FILTER));
        assert_eq!(parsed.rules.normalized(), "INC a.txt");
        assert_eq!(parsed.cnf.as_deref(), Some(key.as_str()));
        let report = f.report();
        assert!(report.starts_with("STATUS: ACTIVE"), "{report}");
        assert!(matches!(f.local_filter().await, RootFilter::Ready(_)));
    }

    #[tokio::test]
    async fn filter_path_is_a_folder() {
        let f = Fixture::new(FILTER).await;
        std::fs::create_dir(f.path(FILTER)).unwrap();
        f.engine.prepare_filters().await.unwrap();
        let before = f.state().await;
        assert!(!f.process().await);
        assert_eq!(before, f.state().await);
        assert!(!f.path(REPORT).exists());
    }

    #[tokio::test]
    async fn removing_filter_file_from_config_drops_state() {
        let f = Fixture::new(FILTER).await;
        f.activate("INC a.txt").await;
        let mut engine = f.engine;
        engine.config.sync[0].filter_file = None;
        engine.prepare_filters().await.unwrap();
        assert_eq!(
            state::get_filter_state(&engine.pool, 0).await.unwrap(),
            None
        );
        assert!(!engine.process_filter_file(0).await.unwrap().activated);
    }

    #[tokio::test]
    async fn sample_report_text() {
        let f = Fixture::new(FILTER).await;
        std::fs::create_dir(f.path("Projects")).unwrap();
        f.write("Projects/plan.pdf", &"x".repeat(2048));
        f.write("Projects/notes.txt", "notes");
        f.write("readme.txt", "hi");
        f.write("other.tmp", "tmp");
        f.engine.prepare_filters().await.unwrap();
        f.write(FILTER, "INC Projects\nINC readme.txt\nEXC *.txt\n");
        assert!(!f.process().await);
        let report = f.report();
        println!("{report}");
        assert!(report.contains("  Projects/plan.pdf"), "{report}");
        assert!(!report.contains("notes.txt"), "{report}");
    }

    #[test]
    fn report_is_current_requires_same_key() {
        let current =
            |sha, exists, reported, key| report_is_current(sha, "s", exists, reported, key);
        assert!(current(Some("s"), true, Some("aaaa"), Some("aaaa")));
        assert!(!current(Some("s"), true, Some("aaaa"), Some("bbbb")));
        assert!(!current(None, true, Some("aaaa"), Some("aaaa")));
        assert!(!current(Some("other"), true, Some("aaaa"), Some("aaaa")));
        assert!(!current(Some("s"), false, Some("aaaa"), Some("aaaa")));
        // A file with errors has no key, and its report shows none.
        assert!(current(Some("s"), true, None, None));
        assert!(!current(Some("s"), true, Some("aaaa"), None));
        assert!(!current(Some("s"), true, None, Some("aaaa")));
    }

    #[tokio::test]
    async fn report_of_a_file_with_errors_is_not_rewritten() {
        for direction in [Direction::Both, Direction::Upload] {
            let mut f = Fixture::new(FILTER).await;
            f.set_direction(direction);
            f.write(FILTER, "BOGUS\n");
            assert!(!f.process().await);
            assert!(f.report().starts_with("STATUS: ERRORS"));
            f.write(REPORT, "untouched");
            assert!(!f.process().await);
            assert_eq!(f.report(), "untouched");
        }
    }

    #[tokio::test]
    async fn config_rules_change_writes_new_report() {
        let mut f = Fixture::upload(&["INC *"]).await;
        f.box_has(&[("1", &[])]);
        f.write("a.txt", "a");
        let old_key = f.activate("INC *.txt").await;
        assert!(!f.is_waiting().await);
        assert!(!f.process().await);
        assert!(f.report().starts_with("STATUS: ACTIVE"));

        f.set_config_rules(&["INC *", "EXC *.tmp"]);
        assert!(f.is_waiting().await);
        let file_before = f.read(FILTER);
        assert!(!f.process().await);
        assert_eq!(f.read(FILTER), file_before);
        let new_key = f.key("INC *.txt");
        assert_ne!(new_key, old_key);
        let report = f.report();
        assert!(report.starts_with("STATUS: NOT ACTIVE"), "{report}");
        assert!(report.contains(&format!("CNF {new_key}")), "{report}");
        // The root waits, so nothing goes on with the old confirmation.
        assert!(
            report.contains("Nothing is synced until you confirm these rules."),
            "{report}"
        );
        assert!(!report.contains("Syncing continues"), "{report}");
        assert!(f.is_waiting().await);

        f.write(FILTER, &format!("INC *.txt\nCNF {new_key}\n"));
        assert!(f.process().await);
        assert!(!f.is_waiting().await);
    }

    #[tokio::test]
    async fn box_folder_change_needs_a_new_confirmation() {
        let mut f = Fixture::upload(&["INC *"]).await;
        f.box_has(&[("1", &[]), ("2", &[("file", "3", "other.txt", 5)])]);
        f.write("a.txt", "a");
        let old_key = f.activate("INC a.txt").await;
        assert!(!f.is_waiting().await);

        f.engine.config.sync[0].box_folder_id = "2".into();
        assert!(f.is_waiting().await);
        let file_before = f.read(FILTER);
        assert!(!f.process().await);
        assert_eq!(f.read(FILTER), file_before);
        assert!(f.is_waiting().await);
        let new_key = f.key("INC a.txt");
        assert_ne!(new_key, old_key);
        let report = f.report();
        assert!(report.starts_with("STATUS: NOT ACTIVE"), "{report}");
        assert!(report.contains(&format!("CNF {new_key}")), "{report}");
        // It shows what the new folder would lose.
        let trash = report
            .lines()
            .find(|l| l.contains("Will be moved to the Box trash"))
            .unwrap();
        assert!(trash.contains("1 file    5 B"), "{trash}");
    }

    #[tokio::test]
    async fn direction_change_needs_a_new_confirmation() {
        for (from, to) in [
            (Direction::Both, Direction::Upload),
            (Direction::Upload, Direction::Both),
        ] {
            let mut f = Fixture::new(FILTER).await;
            f.box_has(&[("1", &[])]);
            f.set_direction(from);
            f.write("a.txt", "a");
            f.activate("INC a.txt").await;
            assert!(!f.is_waiting().await);
            f.set_direction(to);
            assert!(f.is_waiting().await, "{from:?} to {to:?}");
            assert!(!f.process().await);
            let report = f.report();
            assert!(report.starts_with("STATUS: NOT ACTIVE"), "{report}");
            assert!(report.contains(&f.key("INC a.txt")), "{report}");
        }
    }

    #[tokio::test]
    async fn report_notes_a_header_of_the_other_direction() {
        for (from, to) in [
            (Direction::Both, Direction::Upload),
            (Direction::Upload, Direction::Both),
        ] {
            let hint = "The comments at the top of the filter file";
            let mut f = Fixture::new(FILTER).await;
            f.box_has(&[("1", &[])]);
            // An upload-only root gets no filter file while it is empty.
            f.write("a.txt", "a");
            f.set_direction(from);
            assert!(!f.process().await);
            assert!(!f.report().contains(hint), "{}", f.report());
            let file = f.read(FILTER);
            f.set_direction(to);
            assert!(!f.process().await);
            assert!(f.report().contains(hint), "{}", f.report());
            assert_eq!(f.read(FILTER), file);
        }
    }

    #[tokio::test]
    async fn upload_report_without_box_is_built_again() {
        let f = Fixture::upload(&["INC *"]).await;
        f.write("a.txt", "a");
        f.write(FILTER, "INC a.txt\n");
        assert!(!f.process().await);
        let key = f.key("INC a.txt");
        let report = f.report();
        assert!(report.contains("Box could not be reached"), "{report}");
        assert!(!report.contains(&key), "{report}");
        let st = f.state().await.unwrap();
        assert_eq!((st.reported_key, st.source_sha256), (None, None));

        // The key is known to somebody, but no report has shown it.
        f.write(FILTER, &format!("INC a.txt\nCNF {key}\n"));
        assert!(!f.process().await);
        assert!(f.is_waiting().await);
        assert!(f.report().contains("Delete the CNF line"));

        // Box answers again: a report with the key follows by itself, and
        // the CNF line that was there before it does not count.
        f.box_has(&[("1", &[])]);
        assert!(!f.process().await);
        assert!(f.is_waiting().await);
        let report = f.report();
        assert!(report.contains(&format!("CNF {key}")), "{report}");
        assert!(report.contains("Delete the CNF line"), "{report}");

        // Doing what the report says works.
        f.write(FILTER, "INC a.txt\n");
        assert!(!f.process().await);
        f.write(FILTER, &format!("INC a.txt\nCNF {key}\n"));
        assert!(f.process().await);
        assert!(!f.is_waiting().await);
    }

    #[tokio::test]
    async fn upload_confirmation_counts_while_box_is_away() {
        let f = Fixture::upload(&["INC *"]).await;
        f.box_has(&[("1", &[])]);
        f.write("a.txt", "a");
        f.write(FILTER, "INC a.txt\n");
        assert!(!f.process().await);
        let key = f.key("INC a.txt");
        assert!(f.report().contains(&key));

        // The confirmed report had Box data.
        f.box_goes_away();
        f.write(FILTER, &format!("INC a.txt\nCNF {key}\n"));
        assert!(f.process().await);
        assert!(!f.is_waiting().await);
        assert!(f.report().starts_with("STATUS: ACTIVE"));
        assert_eq!(f.state().await.unwrap().source_sha256, None);

        f.box_has(&[("1", &[])]);
        assert!(!f.process().await);
        let report = f.report();
        assert!(report.starts_with("STATUS: ACTIVE"), "{report}");
        assert!(!report.contains("could not be reached"), "{report}");
        assert!(!f.is_waiting().await);
        assert!(f.state().await.unwrap().source_sha256.is_some());
    }

    #[tokio::test]
    async fn upload_report_shows_what_a_pass_trashes() {
        let f = Fixture::upload(&["EXC **", "INC /DAK", "INC /Docs"]).await;
        std::fs::create_dir(f.path("DAK")).unwrap();
        f.write("DAK/a.txt", "a");
        f.box_has(&[
            (
                "1",
                &[
                    ("folder", "10", "DAK", 0),
                    ("folder", "20", "Old", 0),
                    ("file", "3", "top.txt", 100),
                    ("file", "4", "00-BOXYNCD-ALERT.txt", 7000),
                ],
            ),
            (
                "10",
                &[
                    ("file", "11", "a.txt", 1),
                    ("file", "12", "extra.txt", 200),
                    ("file", "13", "x.tmp", 400),
                    ("web_link", "14", "link", 0),
                ],
            ),
            (
                "20",
                &[("folder", "21", "sub", 0), ("file", "22", "b", 800)],
            ),
            ("21", &[("file", "23", "c", 1600)]),
        ]);
        let key = f.activate("INC **\nEXC *.tmp").await;
        let report = f.report();
        let line = |start: &str| {
            report
                .lines()
                .find(|l| l.trim_start().starts_with(start) && l.contains("Box trash"))
                .unwrap_or_else(|| panic!("no line {start}: {report}"))
        };
        assert!(report.starts_with("STATUS: ACTIVE"), "{key}: {report}");
        assert!(line("Will be moved").contains("6 files   3.0 KiB (3100 bytes)"));
        assert!(line("DAK").contains("3 files   600 B"));
        assert!(line("Old").contains("2 files   2.3 KiB (2400 bytes)"));
        assert!(line("(top level)").contains("1 file    100 B"));

        // The pass that follows moves just these.
        let crate::sync::DryRunPlan::Actions { actions, .. } =
            f.engine.dry_run().await.remove(0).1.unwrap()
        else {
            panic!("the filter is confirmed");
        };
        let mut trashed: Vec<(&str, RemoteKind)> = actions
            .iter()
            .filter_map(|a| match a {
                SyncAction::TrashRemote {
                    relative_path,
                    kind,
                    ..
                } => Some((relative_path.as_str(), *kind)),
                SyncAction::DeleteRemote { relative_path, .. } => {
                    Some((relative_path.as_str(), RemoteKind::File))
                }
                _ => None,
            })
            .collect();
        trashed.sort_by_key(|(p, _)| *p);
        assert_eq!(
            trashed,
            [
                ("DAK/extra.txt", RemoteKind::File),
                ("DAK/link", RemoteKind::WebLink),
                ("DAK/x.tmp", RemoteKind::File),
                ("Old", RemoteKind::Folder),
                ("top.txt", RemoteKind::File),
            ]
        );
    }

    #[tokio::test]
    async fn failing_walk_of_a_skipped_folder_withholds_the_key() {
        let f = Fixture::upload(&["EXC **", "INC /a.txt"]).await;
        f.write("a.txt", "a");
        // The content of folder 20 cannot be listed.
        f.box_has(&[("1", &[("folder", "20", "Old", 0)])]);
        f.write(FILTER, "INC **\n");
        assert!(!f.process().await);
        let report = f.report();
        assert!(report.contains("Box could not be reached"), "{report}");
        assert_eq!(f.state().await.unwrap().reported_key, None);

        // A two-way root does not look into it.
        let mut f = f;
        f.set_direction(Direction::Both);
        assert!(!f.process().await);
        let report = f.report();
        assert!(!report.contains("Box could not be reached"), "{report}");
    }

    #[tokio::test]
    async fn upload_report_says_when_no_file_matches() {
        let f = Fixture::upload(&["INC *"]).await;
        f.box_has(&[("1", &[("file", "2", "b.txt", 5)])]);
        let hint = "No file or folder here matches these rules";
        f.write(FILTER, "INC a.txt\n");
        assert!(!f.process().await);
        assert!(f.report().contains(hint), "{}", f.report());
        f.write("a.txt", "a");
        f.write(FILTER, "# edited\nINC a.txt\n");
        assert!(!f.process().await);
        assert!(!f.report().contains(hint), "{}", f.report());
    }

    #[test]
    fn scheduler_waits_for_quiet() {
        let t = Instant::now();
        let mut s = FilterScheduler::new();
        s.mark(0, t);
        assert!(s.due(t + Duration::from_secs(9)).is_empty());
        assert_eq!(s.due(t + FILTER_QUIET), vec![0]);

        // Every further mark restarts the quiet time.
        s.finished(0);
        s.mark(1, t);
        s.mark(1, t + Duration::from_secs(5));
        assert!(s.due(t + FILTER_QUIET).is_empty());
        assert_eq!(s.due(t + Duration::from_secs(15)), vec![1]);
    }

    #[test]
    fn scheduler_runs_one_at_a_time() {
        let t = Instant::now();
        let mut s = FilterScheduler::new();
        s.mark(0, t);
        assert_eq!(s.due(t + FILTER_QUIET), vec![0]);
        s.mark(0, t + FILTER_QUIET);
        let later = t + 3 * FILTER_QUIET;
        assert!(s.due(later).is_empty());
        s.finished(0);
        assert_eq!(s.due(later), vec![0]);
        assert!(s.due(later).is_empty());
    }
}
