//! Numbers and text for the report written next to a filter file.
//!
//! Everything here is pure: the caller walks both trees and hands the
//! entries in, and writes the returned text to disk.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::path::Path;

use chrono::{DateTime, Utc};

use crate::config::Direction;
use crate::sync::filter::{FilterRules, LineError, PathFilter, Rule};
use crate::sync::reconciler::{
    self, LocalEntry, RemoteEntry, RemoteKind, SkippedRemote, SyncAction, in_folder_of,
};
use crate::sync::state::SyncEntry;

/// Most paths listed in a report.
const MAX_LISTED_PATHS: usize = 2000;

/// Top-level label for files directly in the root.
const TOP_LEVEL: &str = "(top level)";

/// A number of files and their total size.
#[derive(Default, Clone, Copy, PartialEq, Debug)]
pub struct Counts {
    pub files: u64,
    pub bytes: u64,
}

impl Counts {
    fn add(&mut self, bytes: u64) {
        self.files += 1;
        self.bytes += bytes;
    }
}

/// What the rules in a filter file would do, computed without transfers.
#[derive(Default, Clone, PartialEq, Debug)]
pub struct ReportData {
    pub total: Counts,
    pub identical: Counts,
    pub upload: Counts,
    pub download: Counts,
    pub differ: Counts,
    pub delete_on_box: Counts,
    pub delete_locally: Counts,
    pub stops_syncing: Counts,
    pub per_top: BTreeMap<String, Counts>,
    pub paths: Vec<String>,
    pub box_reachable: bool,
    /// Upload-only roots: what a sync moves to the Box trash. A web link
    /// counts as a file without size.
    pub trash: Counts,
    pub trash_by_top: BTreeMap<String, Counts>,
    /// Upload-only roots: nothing in the local folder matches the rules, and
    /// a root without content is not synced.
    pub waits_for_content: bool,
}

fn top_folder(path: &str) -> String {
    match path.split_once('/') {
        Some((top, _)) => top.to_string(),
        None => TOP_LEVEL.to_string(),
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Identical,
    Upload,
    Download,
    Differ,
    DeleteOnBox,
    DeleteLocally,
}

/// Whether a file is the same on both sides as far as is known: by content,
/// or by size when a hash is missing.
fn looks_same(l: &LocalEntry, r: &RemoteEntry) -> bool {
    match (&l.sha1, &r.sha1) {
        (Some(a), Some(b)) => a == b,
        _ => l.size == r.size,
    }
}

/// Sort every file into what a sync would do with it. `local` and `remote`
/// are already walked with `candidate`; `remote` is `None` when Box could
/// not be reached. `skipped` and `unreadable` come from the same walks;
/// `skipped` only counts for an upload-only root.
pub fn classify(
    local: &[LocalEntry],
    remote: Option<&[RemoteEntry]>,
    db: &[SyncEntry],
    candidate: &PathFilter,
    direction: Direction,
    skipped: &[SkippedRemote],
    unreadable: &HashSet<String>,
) -> ReportData {
    let mut data = ReportData {
        box_reachable: remote.is_some(),
        ..ReportData::default()
    };
    let db_files: HashMap<&str, &SyncEntry> = db
        .iter()
        .filter(|e| e.entry_type == "file")
        .map(|e| (e.relative_path.as_str(), e))
        .collect();

    for e in db_files.values() {
        if !candidate.allows(&e.relative_path, false) {
            data.stops_syncing
                .add(e.local_size.unwrap_or(0).max(0) as u64);
        }
    }

    let locals: BTreeMap<&str, &LocalEntry> = local
        .iter()
        .filter(|e| !e.is_dir)
        .map(|e| (e.relative_path.as_str(), e))
        .collect();

    let Some(remote) = remote else {
        for (path, l) in &locals {
            data.total.add(l.size);
            data.per_top
                .entry(top_folder(path))
                .or_default()
                .add(l.size);
            data.paths.push((*path).to_string());
        }
        return data;
    };

    if direction == Direction::Upload {
        count_uploads(&mut data, &locals, remote);
        let own = |path: &str| candidate.is_control_file(path);
        let mut actions = reconciler::trash_actions(skipped, true, own);
        actions.extend(reconciler::reconcile(local, remote, db, direction));
        let actions = reconciler::keep_unreadable(actions, unreadable, db);
        count_trash(&mut data, &actions, remote, skipped);
        return data;
    }

    let remotes: BTreeMap<&str, &RemoteEntry> = remote
        .iter()
        .filter(|e| !e.is_dir)
        .map(|e| (e.relative_path.as_str(), e))
        .collect();

    let mut all: Vec<&str> = locals.keys().chain(remotes.keys()).copied().collect();
    all.sort_unstable();
    all.dedup();

    for path in all {
        let known = db_files.get(path);
        let (kind, bytes) = match (locals.get(path), remotes.get(path)) {
            (Some(l), Some(r)) => {
                let kind = match known.filter(|_| l.sha1.is_some()) {
                    Some(d) => {
                        let local_changed = l.sha1.as_deref() != d.local_sha1.as_deref();
                        let remote_changed = r.sha1.as_deref() != d.remote_sha1.as_deref();
                        match (local_changed, remote_changed) {
                            (false, false) => Kind::Identical,
                            (true, false) => Kind::Upload,
                            (false, true) => Kind::Download,
                            (true, true) if l.sha1 == r.sha1 => Kind::Identical,
                            (true, true) => Kind::Differ,
                        }
                    }
                    None => {
                        if looks_same(l, r) {
                            Kind::Identical
                        } else {
                            Kind::Differ
                        }
                    }
                };
                // A download is measured on the Box side.
                let bytes = if kind == Kind::Download {
                    r.size
                } else {
                    l.size
                };
                (kind, bytes)
            }
            (Some(l), None) if known.is_some() => (Kind::DeleteLocally, l.size),
            (Some(l), None) => (Kind::Upload, l.size),
            // Not absent locally, so a sync does nothing with it.
            (None, Some(_)) if reconciler::touches_unreadable(path, unreadable) => continue,
            (None, Some(r)) if known.is_some() => (Kind::DeleteOnBox, r.size),
            (None, Some(r)) => (Kind::Download, r.size),
            (None, None) => continue,
        };
        let bucket = match kind {
            Kind::Identical => &mut data.identical,
            Kind::Upload => &mut data.upload,
            Kind::Download => &mut data.download,
            Kind::Differ => &mut data.differ,
            Kind::DeleteOnBox => &mut data.delete_on_box,
            Kind::DeleteLocally => &mut data.delete_locally,
        };
        bucket.add(bytes);
        // The two delete outcomes are not part of what will be synced.
        if !matches!(kind, Kind::DeleteOnBox | Kind::DeleteLocally) {
            data.total.add(bytes);
            data.per_top.entry(top_folder(path)).or_default().add(bytes);
            data.paths.push(path.to_string());
        }
    }
    data
}

/// Upload-only: every local file is synced, and sent unless Box has the same.
fn count_uploads(
    data: &mut ReportData,
    locals: &BTreeMap<&str, &LocalEntry>,
    remote: &[RemoteEntry],
) {
    let remotes: HashMap<&str, &RemoteEntry> = remote
        .iter()
        .filter(|e| !e.is_dir)
        .map(|e| (e.relative_path.as_str(), e))
        .collect();
    for (path, l) in locals {
        let bucket = if remotes.get(path).is_some_and(|r| looks_same(l, r)) {
            &mut data.identical
        } else {
            &mut data.upload
        };
        bucket.add(l.size);
        data.total.add(l.size);
        data.per_top
            .entry(top_folder(path))
            .or_default()
            .add(l.size);
        data.paths.push((*path).to_string());
    }
}

/// Upload-only: the files that `actions`, the ones of a sync pass, move to
/// the Box trash. A trashed folder counts with every file below it.
fn count_trash(
    data: &mut ReportData,
    actions: &[SyncAction],
    remote: &[RemoteEntry],
    skipped: &[SkippedRemote],
) {
    let mut deleted: HashSet<&str> = HashSet::new();
    let mut trashed: HashSet<&str> = HashSet::new();
    for action in actions {
        match action {
            SyncAction::DeleteRemote { relative_path, .. } => {
                deleted.insert(relative_path);
            }
            SyncAction::TrashRemote { relative_path, .. } => {
                trashed.insert(relative_path);
            }
            _ => {}
        }
    }
    let synced = remote
        .iter()
        .filter(|e| !e.is_dir && deleted.contains(e.relative_path.as_str()))
        .map(|e| (e.relative_path.as_str(), e.size));
    let left_out = skipped
        .iter()
        .filter(|s| s.kind != RemoteKind::Folder)
        .filter(|s| {
            trashed.contains(s.relative_path.as_str()) || in_folder_of(&s.relative_path, &trashed)
        })
        .map(|s| (s.relative_path.as_str(), s.size));
    for (path, size) in synced.chain(left_out) {
        data.trash.add(size);
        data.trash_by_top
            .entry(top_folder(path))
            .or_default()
            .add(size);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportStatus {
    Active,
    NotActive,
    Errors,
}

pub struct ReportInput<'a> {
    pub status: ReportStatus,
    pub direction: Direction,
    pub generated_at: DateTime<Utc>,
    pub root: &'a Path,
    pub filter_rel: &'a str,
    pub data: Option<&'a ReportData>,
    /// Why `data` is missing although the file has no errors.
    pub data_error: Option<&'a str>,
    pub rules: &'a FilterRules,
    pub errors: &'a [LineError],
    /// The key that confirms these rules; `None` when the file has errors or,
    /// for an upload-only root, when Box could not be reached.
    pub key: Option<&'a str>,
    /// The filter file already held a CNF line when this report was built.
    pub cnf_was_present: bool,
    /// The CNF line in the file is a key that expired.
    pub stale: bool,
    /// Rules were confirmed at some earlier time, so syncing goes on with them.
    pub has_confirmed: bool,
    /// The filter file still carries the comments of boxyncd 0.10 or older.
    pub old_header: bool,
    /// The comments in the filter file describe the other direction.
    pub wrong_header: bool,
}

/// Binary units with one decimal, followed by the exact byte count.
pub fn human_bytes(n: u64) -> String {
    const UNITS: [&str; 5] = ["KiB", "MiB", "GiB", "TiB", "PiB"];
    if n < 1024 {
        return format!("{n} B ({n} bytes)");
    }
    let mut value = n as f64;
    let mut unit = "B";
    for u in UNITS {
        value /= 1024.0;
        unit = u;
        // Compare the rounded value so 1048575 B renders as 1.0 MiB, not 1024.0 KiB.
        if (value * 10.0).round() / 10.0 < 1024.0 {
            break;
        }
    }
    format!("{value:.1} {unit} ({n} bytes)")
}

fn counts_line(out: &mut String, label: &str, c: &Counts) {
    let unit = if c.files == 1 { "file " } else { "files" };
    let _ = writeln!(
        out,
        "  {label:<40}{:>9} {unit}   {}",
        c.files,
        human_bytes(c.bytes)
    );
}

/// The amounts for an upload-only root.
fn render_upload_amounts(out: &mut String, d: &ReportData) {
    counts_line(out, "Files that will be synced", &d.total);
    if d.box_reachable {
        counts_line(out, "  already the same on both sides", &d.identical);
        counts_line(out, "  will be uploaded to Box", &d.upload);
    }
    let _ = writeln!(
        out,
        "\nFiles on Box that are missing here or that the rules leave out:"
    );
    if d.box_reachable {
        counts_line(out, "Will be moved to the Box trash", &d.trash);
        for (top, c) in &d.trash_by_top {
            counts_line(out, &format!("  {top}, to the Box trash"), c);
        }
    } else {
        let _ = writeln!(
            out,
            "  They will be moved to the Box trash. How many is not known until Box can be reached."
        );
    }
    let _ = writeln!(out, "  Files in this folder are never changed or deleted.");
    if d.waits_for_content {
        let _ = writeln!(
            out,
            "  No file or folder here matches these rules. As long as that is so, nothing is sent\n  \
             to Box and nothing is moved to the Box trash."
        );
    }
    let _ = writeln!(out, "\nNo longer synced with these rules:");
    counts_line(out, "Stop syncing", &d.stops_syncing);
    let _ = writeln!(
        out,
        "  (they stay here; their copies on Box are moved to the Box trash)"
    );
}

/// The amounts for a two-way root.
fn render_two_way_amounts(out: &mut String, d: &ReportData) {
    counts_line(out, "Files that will be synced", &d.total);
    if d.box_reachable {
        counts_line(out, "  already the same on both sides", &d.identical);
        counts_line(out, "  will be uploaded to Box", &d.upload);
        counts_line(out, "  will be downloaded from Box", &d.download);
        counts_line(out, "  differ on both sides (copy is kept)", &d.differ);
        let _ = writeln!(out, "\nDeleted since the last sync:");
        counts_line(out, "Will be deleted on Box", &d.delete_on_box);
        counts_line(out, "Will be deleted on this computer", &d.delete_locally);
    }
    let _ = writeln!(out, "\nNo longer synced with these rules:");
    counts_line(out, "Stop syncing", &d.stops_syncing);
    let _ = writeln!(out, "  (they stay on Box and here; nothing is deleted)");
}

/// The report as plain text for a person, not a developer.
pub fn render(input: &ReportInput) -> String {
    let mut out = String::new();

    // 1. Status
    let status = match input.status {
        ReportStatus::Active => "STATUS: ACTIVE",
        ReportStatus::NotActive => "STATUS: NOT ACTIVE (waiting for confirmation)",
        ReportStatus::Errors => "STATUS: ERRORS",
    };
    let _ = writeln!(out, "{status}");
    let _ = writeln!(
        out,
        "Report time: {}",
        input.generated_at.format("%Y-%m-%d %H:%M:%S UTC")
    );
    let _ = writeln!(out, "Sync folder: {}", input.root.display());
    let _ = writeln!(out, "Filter file: {}", input.filter_rel);
    match input.status {
        ReportStatus::Active => {
            let _ = writeln!(out, "These rules are in use.");
        }
        ReportStatus::NotActive => {
            let _ = if input.has_confirmed {
                writeln!(
                    out,
                    "These rules are not in use yet. Syncing continues with the last confirmed rules."
                )
            } else {
                writeln!(out, "Nothing is synced until you confirm these rules.")
            };
        }
        ReportStatus::Errors => {
            let _ = if input.has_confirmed {
                writeln!(
                    out,
                    "The file has errors and is not in use. Syncing continues with the last confirmed rules."
                )
            } else {
                writeln!(
                    out,
                    "The file has errors and is not in use. Nothing is synced until you confirm working rules."
                )
            };
        }
    }

    // 2. Amount of data
    let _ = writeln!(out, "\nAMOUNT OF DATA (for the rules in the file)");
    match input.data {
        Some(d) => {
            if !d.box_reachable {
                let _ = writeln!(
                    out,
                    "Box could not be reached: the numbers show the local side only."
                );
            }
            match input.direction {
                Direction::Both => render_two_way_amounts(&mut out, d),
                Direction::Upload => render_upload_amounts(&mut out, d),
            }

            // 3. Per top-level folder
            let _ = writeln!(out, "\nBY TOP-LEVEL FOLDER");
            if d.per_top.is_empty() {
                let _ = writeln!(out, "  (none)");
            }
            for (top, c) in &d.per_top {
                counts_line(&mut out, top, c);
            }
        }
        None => match input.data_error {
            Some(err) => {
                let _ = writeln!(out, "  The amounts of data could not be computed: {err}");
                if let Some(key) = input.key {
                    let _ = writeln!(
                        out,
                        "  Rules confirmed with key {key} at {}.",
                        input.generated_at.format("%Y-%m-%d %H:%M:%S UTC")
                    );
                }
            }
            None => {
                let _ = writeln!(out, "  No numbers: the file has errors.");
            }
        },
    }

    // 4. Rules and errors
    let _ = writeln!(out, "\nRULES AS READ");
    let _ = writeln!(
        out,
        "  Lines are read from top to bottom; the last line that matches a path decides."
    );
    if input.old_header {
        let _ = writeln!(
            out,
            "  The comments at the top of the filter file come from boxyncd 0.10 or older\n  \
             and say that the order of the lines does not matter. That is no longer true."
        );
    }
    if input.wrong_header {
        let _ = match input.direction {
            Direction::Upload => writeln!(
                out,
                "  The comments at the top of the filter file say that nothing is ever deleted\n  \
                 because of it. That is no longer true for this folder:\n  \
                 Box files that the rules leave out are moved to the Box trash.\n  \
                 Files in this folder are never changed or deleted."
            ),
            Direction::Both => writeln!(
                out,
                "  The comments at the top of the filter file say that paths the rules leave out\n  \
                 are moved to the Box trash. That is no longer true: this folder now\n  \
                 syncs in both directions, and such paths are left alone on both sides."
            ),
        };
    }
    if input.rules.rules.is_empty() {
        let _ = writeln!(out, "  (no rules)");
    }
    for r in &input.rules.rules {
        match r {
            Rule::Inc(v) => {
                let _ = writeln!(out, "  INC {v}");
            }
            Rule::Exc(v) => {
                let _ = writeln!(out, "  EXC {v}");
            }
        }
    }
    if !input.rules.rules.iter().any(|r| matches!(r, Rule::Inc(_))) {
        let _ = writeln!(out, "  There is no INC line, so nothing is synced.");
    }
    if !input.errors.is_empty() {
        let _ = writeln!(out, "\nERRORS");
        for e in input.errors {
            let _ = writeln!(out, "  line {}: {}", e.line, e.message);
        }
    }

    // 5. Paths
    if let Some(d) = input.data {
        let _ = writeln!(out, "\nPATHS THAT WILL BE SYNCED");
        for p in d.paths.iter().take(MAX_LISTED_PATHS) {
            let _ = writeln!(out, "  {p}");
        }
        if d.paths.len() > MAX_LISTED_PATHS {
            let _ = writeln!(
                out,
                "  ... and {} more paths not listed",
                d.paths.len() - MAX_LISTED_PATHS
            );
        }
    }

    // 6. Key
    let _ = writeln!(out, "\nHOW TO CONFIRM");
    match (input.status, input.key) {
        (ReportStatus::Active, _) => {
            let _ = writeln!(
                out,
                "Nothing to do. To change the rules, edit the INC and EXC lines and save; a new report with a new key follows."
            );
        }
        // Only an upload-only root: its key waits for the Box side.
        (ReportStatus::NotActive, None) => {
            let _ = writeln!(
                out,
                "There is no key yet, because Box could not be reached and this report cannot show what would be moved to the Box trash. A new report with the key follows once Box can be reached."
            );
            if input.cnf_was_present {
                let _ = writeln!(
                    out,
                    "The CNF line that is in the file now will not count. Delete the CNF line, save, wait for the report with the key, then add its CNF line."
                );
            }
        }
        (ReportStatus::Errors, _) => {
            let _ = writeln!(
                out,
                "Fix the errors above and save the file. A new report follows; it carries the key."
            );
        }
        (ReportStatus::NotActive, Some(key)) => {
            let _ = writeln!(
                out,
                "Check the numbers above. If they are what you want, the key for these rules is:\n\n  CNF {key}\n"
            );
            if input.stale {
                let _ = writeln!(
                    out,
                    "The old key expired after 7 days. Delete the old CNF line, save, wait for the new report, then add the line above."
                );
            } else if input.cnf_was_present {
                let _ = writeln!(
                    out,
                    "The file already had a CNF line when this report was built. The key must be added after you have read this report. Delete the CNF line, save, wait for the new report, then add its CNF line again."
                );
            } else {
                let _ = writeln!(
                    out,
                    "Add the line above to the filter file and save. The rules then take effect."
                );
            }
            let _ = writeln!(
                out,
                "The key only works for these exact INC and EXC lines. Change them and you need a new key."
            );
            if input.direction == Direction::Upload {
                let _ = writeln!(
                    out,
                    "You also need a new key when the Box folder or the rules for this folder change in the configuration of boxyncd."
                );
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SyncRoot;
    use crate::sync::filter::Side;
    use crate::sync::reconciler::{ALERT_FILENAME, RemoteKind};

    fn filter(exclude: &[&str]) -> PathFilter {
        let mut r: SyncRoot = toml::from_str("local_path='/s'\nbox_folder_id='1'").unwrap();
        r.exclude = exclude.iter().map(|s| s.to_string()).collect();
        PathFilter::new(&r, Side::Local)
    }

    fn l(path: &str, sha: Option<&str>, size: u64) -> LocalEntry {
        LocalEntry {
            relative_path: path.into(),
            is_dir: false,
            sha1: sha.map(Into::into),
            size,
            modified_at: String::new(),
            seen: None,
        }
    }

    fn r(path: &str, sha: Option<&str>, size: u64) -> RemoteEntry {
        RemoteEntry {
            relative_path: path.into(),
            is_dir: false,
            box_id: "1".into(),
            parent_id: "0".into(),
            sha1: sha.map(Into::into),
            etag: None,
            size,
            modified_at: None,
        }
    }

    fn d(path: &str, local: Option<&str>, remote: Option<&str>, size: i64) -> SyncEntry {
        SyncEntry {
            id: 0,
            sync_root_index: 0,
            box_id: None,
            box_parent_id: None,
            entry_type: "file".into(),
            relative_path: path.into(),
            local_sha1: local.map(Into::into),
            remote_sha1: remote.map(Into::into),
            remote_etag: None,
            remote_version_id: None,
            remote_modified_at: None,
            local_modified_at: None,
            local_size: Some(size),
            sync_status: "synced".into(),
            last_sync_at: None,
            last_error: None,
            retry_count: 0,
            trashed_at: None,
            trash_path: None,
        }
    }

    fn c(files: u64, bytes: u64) -> Counts {
        Counts { files, bytes }
    }

    fn classify_both(
        local: &[LocalEntry],
        remote: Option<&[RemoteEntry]>,
        db: &[SyncEntry],
        candidate: &PathFilter,
    ) -> ReportData {
        classify(
            local,
            remote,
            db,
            candidate,
            Direction::Both,
            &[],
            &HashSet::new(),
        )
    }

    fn classify_upload_only(
        local: &[LocalEntry],
        remote: &[RemoteEntry],
        db: &[SyncEntry],
        skipped: &[SkippedRemote],
        unreadable: &[&str],
    ) -> ReportData {
        classify(
            local,
            Some(remote),
            db,
            &filter(&[]),
            Direction::Upload,
            skipped,
            &unreadable.iter().map(|s| s.to_string()).collect(),
        )
    }

    fn skipped(path: &str, kind: RemoteKind, size: u64, outside_rules: bool) -> SkippedRemote {
        SkippedRemote {
            relative_path: path.into(),
            box_id: format!("id-{path}"),
            kind,
            size,
            outside_rules,
        }
    }

    #[test]
    fn classify_upload_has_no_download_or_local_delete() {
        let local = [
            l("changed.txt", Some("a"), 1),
            l("gone-box.txt", Some("g"), 2),
            l("same.txt", Some("s"), 4),
        ];
        let remote = [
            r("changed.txt", Some("other"), 10),
            r("Docs/new-on-box.txt", Some("n"), 20),
            r("same.txt", Some("s"), 4),
        ];
        let db = [
            d("changed.txt", Some("a"), Some("a"), 1),
            d("gone-box.txt", Some("g"), Some("g"), 2),
        ];
        let data = classify_upload_only(&local, &remote, &db, &[], &[]);
        assert_eq!(data.download, c(0, 0));
        assert_eq!(data.delete_locally, c(0, 0));
        assert_eq!(data.delete_on_box, c(0, 0));
        assert_eq!(data.differ, c(0, 0));
        assert_eq!(data.identical, c(1, 4));
        assert_eq!(data.upload, c(2, 3));
        assert_eq!(data.total, c(3, 7));
        assert_eq!(data.trash, c(1, 20));
        assert_eq!(data.trash_by_top["Docs"], c(1, 20));
        assert_eq!(data.paths, ["changed.txt", "gone-box.txt", "same.txt"]);
    }

    #[test]
    fn classify_upload_counts_a_locally_deleted_file_as_trash() {
        let remote = [r("a.txt", Some("a"), 5)];
        let db = [d("a.txt", Some("a"), Some("a"), 5)];
        let data = classify_upload_only(&[], &remote, &db, &[], &[]);
        assert_eq!(data.trash, c(1, 5));
        assert_eq!(data.delete_on_box, c(0, 0));
    }

    #[test]
    fn classify_upload_counts_skipped_items_once() {
        let list = [
            skipped("Old", RemoteKind::Folder, 999, true),
            skipped("Old/a.txt", RemoteKind::File, 1, true),
            skipped("Old/sub", RemoteKind::Folder, 999, true),
            skipped("Old/sub/b.txt", RemoteKind::File, 2, true),
            skipped("Old/sub/link", RemoteKind::WebLink, 0, true),
            skipped("Older.txt", RemoteKind::File, 4, true),
            skipped("Docs/link", RemoteKind::WebLink, 0, false),
        ];
        let data = classify_upload_only(&[], &[], &[], &list, &[]);
        assert_eq!(data.trash, c(5, 7));
        assert_eq!(data.trash_by_top["Old"], c(3, 3));
        assert_eq!(data.trash_by_top[TOP_LEVEL], c(1, 4));
        assert_eq!(data.trash_by_top["Docs"], c(1, 0));
        assert_eq!(data.total, c(0, 0));
    }

    #[test]
    fn classify_upload_leaves_own_files_out() {
        let mut root: SyncRoot =
            toml::from_str("local_path='/s'\nbox_folder_id='1'\nfilter_file='filter.txt'").unwrap();
        root.direction_raw = Some("upload".into());
        let list = [
            skipped(ALERT_FILENAME, RemoteKind::File, 1, true),
            skipped("filter.txt", RemoteKind::File, 2, true),
            skipped("filter-report.txt", RemoteKind::File, 4, true),
            // Goes with its folder.
            skipped("Old", RemoteKind::Folder, 0, true),
            skipped(&format!("Old/{ALERT_FILENAME}"), RemoteKind::File, 8, true),
        ];
        let data = classify(
            &[],
            Some(&[]),
            &[],
            &PathFilter::new(&root, Side::Local),
            Direction::Upload,
            &list,
            &HashSet::new(),
        );
        assert_eq!(data.trash, c(1, 8));
    }

    #[test]
    fn classify_upload_type_mismatch_trashes_the_box_file() {
        // A local folder where Box has a file, and the other way round.
        let mut dir = l("x", None, 0);
        dir.is_dir = true;
        let local = [dir, l("x/a.txt", Some("a"), 1), l("y", Some("y"), 2)];
        let mut box_dir = r("y", None, 0);
        box_dir.is_dir = true;
        let remote = [r("x", Some("x"), 10), box_dir, r("y/b.txt", Some("b"), 20)];
        let data = classify_upload_only(&local, &remote, &[], &[], &[]);
        assert_eq!(data.trash, c(2, 30));
        assert_eq!(data.upload, c(2, 3));
    }

    #[test]
    fn classify_upload_keeps_the_box_copy_of_an_unreadable_file() {
        let remote = [r("a.txt", Some("a"), 5), r("b.txt", Some("b"), 6)];
        let data = classify_upload_only(&[], &remote, &[], &[], &["a.txt"]);
        assert_eq!(data.trash, c(1, 6));
    }

    #[test]
    fn classify_two_way_leaves_out_an_unreadable_path() {
        let remote = [r("d/a.txt", Some("a"), 5), r("b.txt", Some("b"), 6)];
        let data = classify(
            &[],
            Some(&remote),
            &[],
            &filter(&[]),
            Direction::Both,
            &[],
            &["d".to_string()].into(),
        );
        assert_eq!(data.download, c(1, 6));
        assert_eq!(data.paths, ["b.txt"]);
    }

    #[test]
    fn classify_splits_by_action() {
        let local = vec![
            l("same.txt", Some("a"), 1),
            l("A/up.txt", Some("new"), 2),
            l("down.txt", Some("old"), 4),
            l("both.txt", Some("x"), 8),
            l("fresh.txt", Some("f"), 16),
            l("gone-box.txt", Some("g"), 32),
            l("nodb-same.txt", Some("s"), 64),
            l("nodb-diff.txt", Some("p"), 128),
            l("nosha-same.txt", None, 5),
            l("nosha-diff.txt", None, 6),
            l("in-sync-both-changed.txt", Some("z"), 7),
        ];
        let remote = vec![
            r("same.txt", Some("a"), 1),
            r("A/up.txt", Some("old"), 2),
            r("down.txt", Some("newer"), 40),
            r("both.txt", Some("y"), 8),
            r("new-on-box.txt", Some("n"), 256),
            r("gone-local.txt", Some("h"), 512),
            r("nodb-same.txt", Some("s"), 64),
            r("nodb-diff.txt", Some("q"), 128),
            r("nosha-same.txt", None, 5),
            r("nosha-diff.txt", None, 60),
            r("in-sync-both-changed.txt", Some("z"), 7),
        ];
        let db = vec![
            d("same.txt", Some("a"), Some("a"), 1),
            d("A/up.txt", Some("old"), Some("old"), 2),
            d("down.txt", Some("old"), Some("old"), 4),
            d("both.txt", Some("o"), Some("o"), 8),
            d("gone-box.txt", Some("g"), Some("g"), 32),
            d("gone-local.txt", Some("h"), Some("h"), 512),
            d("in-sync-both-changed.txt", Some("o"), Some("o"), 7),
        ];
        let data = classify_both(&local, Some(&remote), &db, &filter(&[]));
        assert!(data.box_reachable);
        // same, nodb-same, nosha-same, in-sync-both-changed
        assert_eq!(data.identical, c(4, 1 + 64 + 5 + 7));
        // A/up, fresh (local only, no db)
        assert_eq!(data.upload, c(2, 2 + 16));
        // down (remote size), new-on-box
        assert_eq!(data.download, c(2, 40 + 256));
        // both, nodb-diff, nosha-diff
        assert_eq!(data.differ, c(3, 8 + 128 + 6));
        assert_eq!(data.delete_locally, c(1, 32));
        assert_eq!(data.delete_on_box, c(1, 512));
        assert_eq!(data.total.files, 11);
        assert_eq!(data.paths.len(), 11);
        assert!(data.paths.windows(2).all(|w| w[0] <= w[1]));
        assert_eq!(data.per_top["A"], c(1, 2));
        assert_eq!(data.per_top[TOP_LEVEL].files, 10);
        assert_eq!(data.stops_syncing, c(0, 0));
    }

    #[test]
    fn classify_without_box_counts_local_only() {
        let local = vec![l("A/x", Some("a"), 3), l("y", Some("b"), 4)];
        let data = classify_both(&local, None, &[], &filter(&[]));
        assert!(!data.box_reachable);
        assert_eq!(data.total, c(2, 7));
        assert_eq!(data.upload, c(0, 0));
        assert_eq!(data.per_top["A"], c(1, 3));
        assert_eq!(data.per_top[TOP_LEVEL], c(1, 4));
        assert_eq!(data.paths, vec!["A/x".to_string(), "y".to_string()]);
    }

    #[test]
    fn classify_counts_stops_syncing() {
        let db = vec![
            d("keep.txt", Some("a"), Some("a"), 10),
            d("drop.tmp", Some("b"), Some("b"), 20),
            d("also.tmp", Some("c"), Some("c"), 30),
        ];
        let data = classify_both(&[], Some(&[]), &db, &filter(&["*.tmp"]));
        assert_eq!(data.stops_syncing, c(2, 50));
    }

    fn sample<'a>(
        status: ReportStatus,
        data: Option<&'a ReportData>,
        rules: &'a FilterRules,
        errors: &'a [LineError],
        key: Option<&'a str>,
    ) -> ReportInput<'a> {
        ReportInput {
            status,
            direction: Direction::Both,
            generated_at: DateTime::from_timestamp(0, 0).unwrap(),
            root: Path::new("/s"),
            filter_rel: "filter.txt",
            data_error: None,
            data,
            rules,
            errors,
            key,
            cnf_was_present: false,
            stale: false,
            has_confirmed: true,
            old_header: false,
            wrong_header: false,
        }
    }

    fn some_data() -> ReportData {
        ReportData {
            box_reachable: true,
            ..ReportData::default()
        }
    }

    #[test]
    fn render_notes_old_header() {
        let rules = FilterRules {
            rules: vec![Rule::Inc("Projects".into())],
        };
        let data = some_data();
        let mut input = sample(
            ReportStatus::NotActive,
            Some(&data),
            &rules,
            &[],
            Some("k1"),
        );
        assert!(!render(&input).contains("0.10 or older"));
        input.old_header = true;
        let text = render(&input);
        assert!(text.contains("0.10 or older"), "{text}");
    }

    #[test]
    fn render_notes_header_of_the_other_direction() {
        let rules = FilterRules::default();
        let data = some_data();
        let mut input = sample(
            ReportStatus::NotActive,
            Some(&data),
            &rules,
            &[],
            Some("k1"),
        );
        assert!(!render(&input).contains("comments at the top"));
        input.wrong_header = true;
        let two_way = render(&input);
        assert!(two_way.contains("syncs in both directions"), "{two_way}");
        input.direction = Direction::Upload;
        let upload = render(&input);
        for part in [
            "say that nothing is ever deleted",
            "no longer true for this folder",
            "Box files that the rules leave out are moved to the Box trash",
            "Files in this folder are never",
        ] {
            assert!(upload.contains(part), "{part}: {upload}");
        }
        input.wrong_header = false;
        assert!(!render(&input).contains("comments at the top"));
    }

    #[test]
    fn render_explains_rule_order() {
        let rules = FilterRules {
            rules: vec![Rule::Inc("Projects".into())],
        };
        let data = some_data();
        let text = render(&sample(
            ReportStatus::NotActive,
            Some(&data),
            &rules,
            &[],
            Some("k1"),
        ));
        assert!(
            text.contains(
                "Lines are read from top to bottom; the last line that matches a path decides."
            ),
            "{text}"
        );
    }

    #[test]
    fn render_puts_amount_before_rules() {
        let rules = FilterRules {
            rules: vec![Rule::Inc("Projects".into())],
        };
        let data = some_data();
        let text = render(&sample(
            ReportStatus::NotActive,
            Some(&data),
            &rules,
            &[],
            Some("k1"),
        ));
        assert!(text.starts_with("STATUS: NOT ACTIVE (waiting for confirmation)\n"));
        let amount = text.find("will be synced").unwrap();
        let rule = text.find("  INC Projects").unwrap();
        assert!(amount < rule);
    }

    #[test]
    fn render_caps_path_list() {
        let mut data = some_data();
        data.paths = (0..2001).map(|i| format!("p{i:05}")).collect();
        let rules = FilterRules::default();
        let text = render(&sample(
            ReportStatus::Active,
            Some(&data),
            &rules,
            &[],
            None,
        ));
        assert!(text.contains("... and 1 more paths not listed"));
        assert!(text.contains("p01999"));
        assert!(!text.contains("p02000"));
    }

    #[test]
    fn render_shows_cnf_line_only_when_not_active() {
        let rules = FilterRules::default();
        let data = some_data();
        let not_active = render(&sample(
            ReportStatus::NotActive,
            Some(&data),
            &rules,
            &[],
            Some("abc123"),
        ));
        assert!(not_active.contains("CNF abc123"));
        let active = render(&sample(
            ReportStatus::Active,
            Some(&data),
            &rules,
            &[],
            Some("abc123"),
        ));
        assert!(!active.contains("CNF abc123"));

        let mut input = sample(
            ReportStatus::NotActive,
            Some(&data),
            &rules,
            &[],
            Some("abc123"),
        );
        input.cnf_was_present = true;
        assert!(render(&input).contains("already had a CNF line when this report was built"));
        assert!(render(&input).contains("Delete the CNF line, save, wait for the new report"));
        input.stale = true;
        assert!(render(&input).contains("expired after 7 days"));
    }

    #[test]
    fn render_uses_singular_for_one_file() {
        let rules = FilterRules::default();
        let mut data = some_data();
        data.total = c(1, 5);
        data.upload = c(2, 5);
        data.per_top.insert("Docs".into(), c(1, 5));
        let text = render(&sample(
            ReportStatus::Active,
            Some(&data),
            &rules,
            &[],
            None,
        ));
        let total = text
            .lines()
            .find(|l| l.contains("Files that will be synced"))
            .unwrap();
        let up = text
            .lines()
            .find(|l| l.contains("will be uploaded"))
            .unwrap();
        assert!(total.contains("1 file "), "{total}");
        assert!(!total.contains("1 files"), "{total}");
        assert!(up.contains("2 files"), "{up}");
        let docs = text
            .lines()
            .find(|l| l.trim_start().starts_with("Docs"))
            .unwrap();
        assert!(docs.contains("1 file "), "{docs}");
        // Both forms keep the byte count in the same column.
        assert_eq!(total.find("5 B"), up.find("5 B"));
    }

    #[test]
    fn render_without_confirmed_rules_says_nothing_is_synced() {
        let rules = FilterRules::default();
        let data = some_data();
        let mut input = sample(ReportStatus::NotActive, Some(&data), &rules, &[], Some("k"));
        input.has_confirmed = false;
        let text = render(&input);
        assert!(
            text.contains("Nothing is synced until you confirm these rules."),
            "{text}"
        );
        assert!(!text.contains("Syncing continues"), "{text}");
        input.has_confirmed = true;
        let text = render(&input);
        assert!(
            text.contains("Syncing continues with the last confirmed rules."),
            "{text}"
        );
    }

    #[test]
    fn render_errors_has_no_key() {
        let rules = FilterRules::default();
        let errors = vec![LineError {
            line: 3,
            message: "unknown keyword".into(),
        }];
        let text = render(&sample(ReportStatus::Errors, None, &rules, &errors, None));
        assert!(text.starts_with("STATUS: ERRORS\n"));
        assert!(text.contains("line 3: unknown keyword"));
        assert!(!text.contains("CNF "));
    }

    #[test]
    fn render_two_way_amounts_text() {
        let rules = FilterRules::default();
        let mut data = some_data();
        data.total = c(4, 10);
        data.identical = c(1, 1);
        data.upload = c(1, 2);
        data.download = c(1, 3);
        data.differ = c(1, 4);
        data.delete_on_box = c(1, 5);
        data.delete_locally = c(1, 6);
        data.stops_syncing = c(1, 7);
        // Never shown for a two-way root.
        data.trash = c(9, 9);
        data.waits_for_content = true;
        let text = render(&sample(
            ReportStatus::Active,
            Some(&data),
            &rules,
            &[],
            None,
        ));
        let expected = "
AMOUNT OF DATA (for the rules in the file)
  Files that will be synced                       4 files   10 B (10 bytes)
    already the same on both sides                1 file    1 B (1 bytes)
    will be uploaded to Box                       1 file    2 B (2 bytes)
    will be downloaded from Box                   1 file    3 B (3 bytes)
    differ on both sides (copy is kept)           1 file    4 B (4 bytes)

Deleted since the last sync:
  Will be deleted on Box                          1 file    5 B (5 bytes)
  Will be deleted on this computer                1 file    6 B (6 bytes)

No longer synced with these rules:
  Stop syncing                                    1 file    7 B (7 bytes)
  (they stay on Box and here; nothing is deleted)

BY TOP-LEVEL FOLDER
";
        assert!(text.contains(expected), "{text}");
        assert!(!text.contains("trash"), "{text}");
    }

    #[test]
    fn render_upload_trash_counts() {
        let rules = FilterRules::default();
        let mut data = some_data();
        data.trash = c(3, 2048 + 5);
        data.trash_by_top.insert("Docs".into(), c(2, 2048));
        data.trash_by_top.insert(TOP_LEVEL.into(), c(1, 5));
        let mut input = sample(
            ReportStatus::NotActive,
            Some(&data),
            &rules,
            &[],
            Some("k1"),
        );
        input.direction = Direction::Upload;
        let text = render(&input);
        let line = |start: &str| {
            text.lines()
                .find(|l| l.trim_start().starts_with(start) && l.contains("Box trash"))
                .unwrap_or_else(|| panic!("no line {start}: {text}"))
        };
        assert!(line("Will be moved").contains("3 files   2.0 KiB (2053 bytes)"));
        assert!(line("Docs").contains("2 files   2.0 KiB (2048 bytes)"));
        assert!(line(TOP_LEVEL).contains("1 file    5 B (5 bytes)"));
        assert!(text.contains("CNF k1"), "{text}");
        assert!(
            text.contains("Files in this folder are never changed or deleted."),
            "{text}"
        );
        for wrong in [
            "nothing is deleted",
            "downloaded",
            "on this computer",
            "copy is kept",
        ] {
            assert!(!text.contains(wrong), "{wrong}: {text}");
        }
    }

    #[test]
    fn render_upload_without_box_has_no_key() {
        let rules = FilterRules::default();
        let data = ReportData::default();
        let mut input = sample(ReportStatus::NotActive, Some(&data), &rules, &[], None);
        input.direction = Direction::Upload;
        let text = render(&input);
        assert!(text.contains("Box could not be reached"), "{text}");
        assert!(text.contains("There is no key yet"), "{text}");
        assert!(!text.contains("CNF"), "{text}");
        assert!(!text.contains("Fix the errors"), "{text}");
        // A line already in the file will not count: say what to do.
        input.cnf_was_present = true;
        let text = render(&input);
        assert!(text.contains("Delete the CNF line"), "{text}");
    }

    #[test]
    fn render_upload_says_when_nothing_here_matches() {
        let rules = FilterRules::default();
        let mut data = some_data();
        let hint = "nothing is moved to the Box trash";
        for waits in [false, true] {
            data.waits_for_content = waits;
            let mut input = sample(
                ReportStatus::NotActive,
                Some(&data),
                &rules,
                &[],
                Some("k1"),
            );
            input.direction = Direction::Upload;
            assert_eq!(render(&input).contains(hint), waits);
        }
    }

    #[test]
    fn render_says_when_box_was_not_reached() {
        let rules = FilterRules::default();
        let data = ReportData::default();
        let text = render(&sample(
            ReportStatus::Active,
            Some(&data),
            &rules,
            &[],
            None,
        ));
        assert!(text.contains("Box could not be reached: the numbers show the local side only."));
    }

    #[test]
    fn human_bytes_examples() {
        assert_eq!(human_bytes(512), "512 B (512 bytes)");
        assert_eq!(human_bytes(1610612736), "1.5 GiB (1610612736 bytes)");
        assert_eq!(human_bytes(1024), "1.0 KiB (1024 bytes)");
        assert_eq!(human_bytes(0), "0 B (0 bytes)");
        assert_eq!(human_bytes(1023), "1023 B (1023 bytes)");
        assert_eq!(human_bytes(1048575), "1.0 MiB (1048575 bytes)");
        assert_eq!(human_bytes(1048576), "1.0 MiB (1048576 bytes)");
    }
}
