use std::collections::{BTreeMap, HashMap, HashSet};

use super::observed::Seen;
use super::state::SyncEntry;
use crate::config::Direction;

/// Name of the breadcrumb file boxyncd writes when a root is suspended.
/// Treated as an implicit exclude so it never syncs and never counts as content.
pub const ALERT_FILENAME: &str = "00-BOXYNCD-ALERT.txt";

/// Outcome of the vanished-root health check for a single root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RootGuard {
    /// Safe to sync this root.
    Ok,
    /// Do not sync; suspend with this reason.
    Suspend(String),
    /// Do not sync now and change nothing; the next pass checks again.
    Wait(String),
}

/// Decide whether a root is safe to sync.
///
/// - `db_count`: number of tracked sync entries for the root, without the
///   folders that lead to its filter file.
/// - `already_suspended`: whether the root is already marked suspended.
/// - `has_content`: whether the local root has ≥1 non-excluded, non-alert child.
///
/// A root that was synced before (`db_count > 0`) but now has no content is
/// presumed vanished/unmounted and is suspended. Never auto-resumes.
///
/// An upload-only root without content that tracks nothing waits: either its
/// share is not mounted or the DB was lost, and syncing would empty Box.
pub fn evaluate_root_guard(
    db_count: u64,
    already_suspended: bool,
    has_content: bool,
    direction: Direction,
) -> RootGuard {
    if already_suspended {
        return RootGuard::Suspend("root is suspended".to_string());
    }
    if db_count == 0 {
        return match direction {
            Direction::Upload if !has_content => RootGuard::Wait(
                "local folder of an upload-only root is empty or missing".to_string(),
            ),
            // Never synced: allow initial create + pull.
            Direction::Both | Direction::Upload => RootGuard::Ok,
        };
    }
    if !has_content {
        return RootGuard::Suspend(format!(
            "local sync root is empty or missing while {db_count} entries are tracked on Box"
        ));
    }
    RootGuard::Ok
}

/// True if the final path component is the alert breadcrumb file.
pub fn is_alert_path(path: &str) -> bool {
    path.rsplit('/').next() == Some(ALERT_FILENAME)
}

/// Snapshot of a locally-observed file or directory.
#[derive(Debug, Clone)]
pub struct LocalEntry {
    pub relative_path: String,
    pub is_dir: bool,
    /// SHA-1 hex digest (None for directories).
    pub sha1: Option<String>,
    pub size: u64,
    /// ISO 8601 mtime string.
    pub modified_at: String,
    /// When the content of a file was read (None for directories).
    pub seen: Option<Seen>,
}

/// Snapshot of a remotely-observed file or directory from Box.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct RemoteEntry {
    pub relative_path: String,
    pub is_dir: bool,
    pub box_id: String,
    pub parent_id: String,
    pub sha1: Option<String>,
    pub etag: Option<String>,
    pub size: u64,
    pub modified_at: Option<String>,
}

/// An action the sync engine should execute.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncAction {
    /// Upload a new file to Box.
    Upload {
        relative_path: String,
        parent_id: String,
    },
    /// Upload a new version of an existing file.
    UploadVersion {
        relative_path: String,
        file_id: String,
        etag: Option<String>,
    },
    /// Download a file from Box to local disk.
    Download {
        relative_path: String,
        box_id: String,
    },
    /// Delete a local file/folder.
    DeleteLocal { relative_path: String },
    /// Delete a remote file/folder on Box.
    DeleteRemote {
        relative_path: String,
        box_id: String,
        etag: Option<String>,
        is_dir: bool,
    },
    /// Create a directory locally.
    CreateLocalDir { relative_path: String },
    /// Create a directory on Box.
    CreateRemoteDir {
        relative_path: String,
        parent_id: String,
    },
    /// Both sides changed — create a conflicted copy.
    Conflict {
        relative_path: String,
        box_id: String,
    },
    /// Remove a DB entry that no longer exists on either side.
    RemoveDbEntry { entry_id: i64 },
    /// Record the current state to DB without any transfer (already in sync).
    RecordSynced { relative_path: String },
    /// Move an item that never syncs to the Box trash (upload-only roots),
    /// a folder together with its content.
    TrashRemote {
        relative_path: String,
        box_id: String,
        kind: RemoteKind,
    },
}

/// What an item on Box is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteKind {
    File,
    Folder,
    WebLink,
}

/// A Box item the tree walk found but that is not synced.
#[derive(Debug, Clone)]
pub struct SkippedRemote {
    pub relative_path: String,
    pub box_id: String,
    pub kind: RemoteKind,
    pub size: u64,
    /// Left out by the rules, or inside a folder that is; false for a web
    /// link the rules select.
    pub outside_rules: bool,
}

/// The actions that move skipped Box items of an upload-only root to the Box
/// trash, in path order. An item inside a skipped folder goes with the
/// folder. Without `trash_outside_rules` only web links inside the rules go.
/// boxyncd's own files (`is_control`, alert files) stay, but one inside a
/// skipped folder goes with that folder.
pub fn trash_actions(
    skipped: &[SkippedRemote],
    trash_outside_rules: bool,
    is_control: impl Fn(&str) -> bool,
) -> Vec<SyncAction> {
    let mut items: Vec<&SkippedRemote> = skipped
        .iter()
        .filter(|s| trash_outside_rules || !s.outside_rules)
        .filter(|s| !is_alert_path(&s.relative_path) && !is_control(&s.relative_path))
        .collect();
    items.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
    let folders: HashSet<&str> = items
        .iter()
        .filter(|s| s.kind == RemoteKind::Folder)
        .map(|s| s.relative_path.as_str())
        .collect();
    items
        .iter()
        .filter(|s| !in_folder_of(&s.relative_path, &folders))
        .map(|s| SyncAction::TrashRemote {
            relative_path: s.relative_path.clone(),
            box_id: s.box_id.clone(),
            kind: s.kind,
        })
        .collect()
}

/// Whether the root's direction forbids `action` because it writes into the
/// local folder.
pub fn refuses_local_write(direction: Direction, action: &SyncAction) -> bool {
    // No catch-all arm: a new action must be decided here.
    let writes_locally = match action {
        SyncAction::Download { .. }
        | SyncAction::DeleteLocal { .. }
        | SyncAction::CreateLocalDir { .. }
        | SyncAction::Conflict { .. } => true,
        SyncAction::Upload { .. }
        | SyncAction::UploadVersion { .. }
        | SyncAction::DeleteRemote { .. }
        | SyncAction::TrashRemote { .. }
        | SyncAction::CreateRemoteDir { .. }
        | SyncAction::RemoveDbEntry { .. }
        | SyncAction::RecordSynced { .. } => false,
    };
    writes_locally && direction == Direction::Upload
}

/// Whether `action` moves an item that never syncs to the Box trash although
/// the root is not upload-only.
pub fn refuses_box_trash(direction: Direction, action: &SyncAction) -> bool {
    matches!(action, SyncAction::TrashRemote { .. }) && direction != Direction::Upload
}

/// The pairs of roots whose Box folders are the same or lie one inside the
/// other, where at least one root is upload-only; that one comes first. Per
/// root: its index, whether it is upload-only, and the folder ids from the
/// top of Box down to its own folder.
pub fn overlap_conflicts(roots: &[(usize, bool, Vec<String>)]) -> Vec<(usize, usize)> {
    // A root without any folder id counts as overlapping: nothing shows that
    // it does not.
    let holds = |above: &[String], own: &[String]| own.last().is_none_or(|id| above.contains(id));
    let mut conflicts = Vec::new();
    for (pos, (a, a_upload, a_ids)) in roots.iter().enumerate() {
        for (b, b_upload, b_ids) in &roots[pos + 1..] {
            if !(holds(a_ids, b_ids) || holds(b_ids, a_ids)) {
                continue;
            }
            if *a_upload {
                conflicts.push((*a, *b));
            } else if *b_upload {
                conflicts.push((*b, *a));
            }
        }
    }
    conflicts
}

/// Drop the actions that treat an unreadable local path as absent (or one with
/// a link in the place of the synced item): everything
/// that deletes or overwrites on either side, and the removal of a DB entry,
/// at such a path, at anything below it and at the folders above it.
///
/// A folder whose local delete is dropped keeps its DB row, and with it the ID
/// of a Box folder that is no longer in the root. New items below it wait too:
/// they would go into that Box folder.
pub fn keep_unreadable(
    actions: Vec<SyncAction>,
    unreadable: &HashSet<String>,
    db_entries: &[SyncEntry],
) -> Vec<SyncAction> {
    if unreadable.is_empty() {
        return actions;
    }
    let affected = |path: &str| touches_unreadable(path, unreadable);
    let kept: HashSet<String> = actions
        .iter()
        .filter_map(|action| match action {
            SyncAction::DeleteLocal { relative_path } if affected(relative_path) => {
                Some(relative_path.clone())
            }
            _ => None,
        })
        .collect();
    let kept: HashSet<&str> = kept.iter().map(String::as_str).collect();
    actions
        .into_iter()
        // No catch-all arm: a new action must be decided here.
        .filter(|action| match action {
            SyncAction::DeleteRemote { relative_path, .. }
            | SyncAction::TrashRemote { relative_path, .. }
            | SyncAction::UploadVersion { relative_path, .. }
            | SyncAction::DeleteLocal { relative_path }
            | SyncAction::CreateLocalDir { relative_path }
            | SyncAction::Download { relative_path, .. }
            | SyncAction::Conflict { relative_path, .. } => !affected(relative_path),
            SyncAction::RemoveDbEntry { entry_id } => !db_entries
                .iter()
                .any(|e| e.id == *entry_id && affected(&e.relative_path)),
            SyncAction::Upload { relative_path, .. }
            | SyncAction::CreateRemoteDir { relative_path, .. } => {
                let waits = in_folder_of(relative_path, &kept);
                if waits {
                    tracing::warn!(
                        path = %relative_path,
                        "not sent to Box yet: its folder is gone from its place there, \
                         and a local path in the folder is a link or cannot be read"
                    );
                }
                !waits
            }
            SyncAction::RecordSynced { .. } => true,
        })
        .collect()
}

/// Whether `path` is one of the `unreadable` paths, lies below one or is a
/// folder above one.
pub fn touches_unreadable(path: &str, unreadable: &HashSet<String>) -> bool {
    let below = |path: &str, folder: &str| {
        path.strip_prefix(folder)
            .is_some_and(|rest| rest.starts_with('/'))
    };
    unreadable
        .iter()
        .any(|u| u == path || below(path, u) || below(u, path))
}

/// Run the three-way reconciliation algorithm.
///
/// Compares the current local tree, current remote tree, and the DB baseline
/// to produce a list of actions needed to bring both sides into sync, or, for
/// an upload-only root, to make Box match the local tree.
pub fn reconcile(
    local_tree: &[LocalEntry],
    remote_tree: &[RemoteEntry],
    db_entries: &[SyncEntry],
    direction: Direction,
) -> Vec<SyncAction> {
    let local_map: BTreeMap<&str, &LocalEntry> = local_tree
        .iter()
        .map(|e| (e.relative_path.as_str(), e))
        .collect();
    let remote_map: BTreeMap<&str, &RemoteEntry> = remote_tree
        .iter()
        .map(|e| (e.relative_path.as_str(), e))
        .collect();
    let db_map: BTreeMap<&str, &SyncEntry> = db_entries
        .iter()
        .map(|e| (e.relative_path.as_str(), e))
        .collect();

    // Collect all known paths
    let mut all_paths: HashSet<&str> = HashSet::new();
    all_paths.extend(local_map.keys());
    all_paths.extend(remote_map.keys());
    all_paths.extend(db_map.keys());

    // Sort paths for deterministic ordering: directories before files (breadth-first).
    let mut sorted_paths: Vec<&str> = all_paths.into_iter().collect();
    sorted_paths.sort_by(|a, b| {
        let a_depth = a.matches('/').count();
        let b_depth = b.matches('/').count();
        a_depth.cmp(&b_depth).then(a.cmp(b))
    });

    let mut actions = Vec::new();
    // Deletes run after everything else and deepest first, so a folder is
    // only removed after the entries inside it.
    let mut deletes: Vec<(&str, SyncAction)> = Vec::new();
    // Re-uploads of files deleted on Box run after the deletes: when their
    // folder was deleted on Box too, its delete drops the folder's DB entry
    // first, so the upload creates the folder anew instead of targeting the
    // deleted one. A new file or folder in such a folder waits for the same
    // reason. Path order keeps a folder before its content.
    let mut after_deletes: Vec<SyncAction> = Vec::new();
    // Paths deleted on Box (their DeleteLocal is queued). Parents sort
    // before their children, so a folder is in here before its files.
    let mut deleted_on_box: HashSet<&str> = HashSet::new();
    // Paths that are a folder on one side and a file on the other, with the
    // Box item about to be deleted (upload-only). Nothing below them can go
    // to Box in this pass: the folder is not there yet.
    let mut mismatched: HashSet<&str> = HashSet::new();

    for path in sorted_paths {
        if is_alert_path(path) {
            continue;
        }
        let local = local_map.get(path).copied();
        let remote = remote_map.get(path).copied();
        let db = db_map.get(path).copied();

        match reconcile_entry(path, local, remote, db, direction) {
            // The next pass sees these as "local only" and sends them.
            Some(SyncAction::Upload { .. } | SyncAction::CreateRemoteDir { .. })
                if in_folder_of(path, &mismatched) => {}
            Some(a @ (SyncAction::DeleteLocal { .. } | SyncAction::DeleteRemote { .. })) => {
                if matches!(a, SyncAction::DeleteLocal { .. }) {
                    deleted_on_box.insert(path);
                } else if local.is_some() {
                    // Box is only told to delete what also exists locally
                    // when the two differ in type.
                    mismatched.insert(path);
                }
                deletes.push((path, a));
            }
            Some(a @ SyncAction::Upload { .. }) if db.is_some() => after_deletes.push(a),
            Some(a @ (SyncAction::Upload { .. } | SyncAction::CreateRemoteDir { .. }))
                if in_folder_of(path, &deleted_on_box) =>
            {
                after_deletes.push(a)
            }
            Some(a) => actions.push(a),
            None => {}
        }
    }

    // Stable sort: equal depths keep their path order.
    deletes.sort_by_key(|(path, _)| std::cmp::Reverse(path.matches('/').count()));
    actions.extend(deletes.into_iter().map(|(_, a)| a));
    actions.extend(after_deletes);
    actions
}

/// Whether an ancestor folder of `path` is in `folders`.
pub fn in_folder_of(path: &str, folders: &HashSet<&str>) -> bool {
    path.match_indices('/')
        .any(|(i, _)| folders.contains(&path[..i]))
}

/// Drop folders that exist on one side only, are not tracked, and hold only
/// files boxyncd does not sync. `local_unsynced` and `remote_unsynced` name
/// the folders in which the tree walk skipped something (an `exclude` match,
/// a symlink, a Box web link).
///
/// Such a folder is one boxyncd kept after it was deleted on the other side,
/// or one that never held anything to sync: creating it on the other side
/// would only make an empty folder there. A folder that is empty on its side
/// is still created, as is one that holds anything boxyncd syncs.
pub fn prune_unsynced_only_dirs(
    local: &mut Vec<LocalEntry>,
    remote: &mut Vec<RemoteEntry>,
    db: &[SyncEntry],
    local_unsynced: &HashSet<String>,
    remote_unsynced: &HashSet<String>,
) {
    let db_paths: HashSet<&str> = db.iter().map(|e| e.relative_path.as_str()).collect();
    let local_items: Vec<(&str, bool)> = local
        .iter()
        .map(|e| (e.relative_path.as_str(), e.is_dir))
        .collect();
    let remote_items: Vec<(&str, bool)> = remote
        .iter()
        .map(|e| (e.relative_path.as_str(), e.is_dir))
        .collect();
    let local_paths: HashSet<&str> = local_items.iter().map(|(p, _)| *p).collect();
    let remote_paths: HashSet<&str> = remote_items.iter().map(|(p, _)| *p).collect();
    let drop_local = unsynced_only_dirs(&local_items, &remote_paths, &db_paths, local_unsynced);
    let drop_remote = unsynced_only_dirs(&remote_items, &local_paths, &db_paths, remote_unsynced);
    for path in drop_local.iter().chain(&drop_remote) {
        tracing::debug!(path = %path, "folder not synced: it holds only files boxyncd does not sync");
    }
    local.retain(|e| !drop_local.contains(&e.relative_path));
    remote.retain(|e| !drop_remote.contains(&e.relative_path));
}

/// The one-sided, untracked folders of `items` whose subtree holds nothing
/// but folders and something the walk skipped.
fn unsynced_only_dirs(
    items: &[(&str, bool)],
    other_side: &HashSet<&str>,
    db: &HashSet<&str>,
    unsynced: &HashSet<String>,
) -> HashSet<String> {
    let mut children: HashMap<&str, Vec<(&str, bool)>> = HashMap::new();
    for &(path, is_dir) in items {
        if let Some((parent, _)) = path.rsplit_once('/') {
            children.entry(parent).or_default().push((path, is_dir));
        }
    }
    let mut dirs: Vec<&str> = items
        .iter()
        .filter(|(_, is_dir)| *is_dir)
        .map(|(p, _)| *p)
        .collect();
    // Deepest first, so a folder sees the verdict on its subfolders.
    dirs.sort_by_key(|p| std::cmp::Reverse(p.matches('/').count()));

    let mut dropped: HashSet<String> = HashSet::new();
    for dir in dirs {
        if other_side.contains(dir) || db.contains(dir) {
            continue;
        }
        let kids = children.get(dir).map(Vec::as_slice).unwrap_or_default();
        let keeps_something = kids
            .iter()
            .any(|(p, is_dir)| !is_dir || !dropped.contains(*p));
        if keeps_something || (kids.is_empty() && !unsynced.contains(dir)) {
            continue;
        }
        dropped.insert(dir.to_string());
    }
    dropped
}

/// Reconcile a single path across local, remote, and DB.
pub fn reconcile_entry(
    path: &str,
    local: Option<&LocalEntry>,
    remote: Option<&RemoteEntry>,
    db: Option<&SyncEntry>,
    direction: Direction,
) -> Option<SyncAction> {
    match direction {
        Direction::Both => reconcile_entry_both(path, local, remote, db),
        Direction::Upload => reconcile_entry_upload(path, local, remote, db),
    }
}

/// The table of a two-way root: changes on either side go to the other.
fn reconcile_entry_both(
    path: &str,
    local: Option<&LocalEntry>,
    remote: Option<&RemoteEntry>,
    db: Option<&SyncEntry>,
) -> Option<SyncAction> {
    match (local, remote, db) {
        // --- Exists in all three: check for changes ---
        (Some(l), Some(r), Some(d)) => reconcile_three_way(path, l, r, d),

        // --- Not in DB (initial sync or new on both sides) ---
        (Some(l), Some(r), None) => {
            // Both sides have it but DB doesn't know about it yet.
            if l.is_dir && r.is_dir {
                // Both are directories — just record.
                Some(SyncAction::RecordSynced {
                    relative_path: path.to_string(),
                })
            } else if !l.is_dir && !r.is_dir && l.sha1 == r.sha1 {
                // Same content — just record.
                Some(SyncAction::RecordSynced {
                    relative_path: path.to_string(),
                })
            } else {
                // Different content on both sides — conflict.
                Some(SyncAction::Conflict {
                    relative_path: path.to_string(),
                    box_id: r.box_id.clone(),
                })
            }
        }

        // --- Exists only locally (new local file) ---
        (Some(l), None, None) => {
            if l.is_dir {
                // Need to find the parent folder's Box ID.
                // The sync engine will resolve this using the DB.
                Some(SyncAction::CreateRemoteDir {
                    relative_path: path.to_string(),
                    parent_id: String::new(), // resolved by sync engine
                })
            } else {
                Some(SyncAction::Upload {
                    relative_path: path.to_string(),
                    parent_id: String::new(), // resolved by sync engine
                })
            }
        }

        // --- Exists only remotely (new remote file) ---
        (None, Some(r), None) => {
            if r.is_dir {
                Some(SyncAction::CreateLocalDir {
                    relative_path: path.to_string(),
                })
            } else {
                Some(SyncAction::Download {
                    relative_path: path.to_string(),
                    box_id: r.box_id.clone(),
                })
            }
        }

        // --- In DB but deleted locally ---
        (None, Some(r), Some(_d)) => {
            // Deleted locally, still on remote.
            // Check if remote changed since last sync.
            // For simplicity: if remote SHA1 changed, download (remote wins over local delete).
            // Otherwise, delete on remote.
            if !r.is_dir && r.sha1.as_deref() != _d.remote_sha1.as_deref() {
                // Remote was modified — remote wins, re-download.
                Some(SyncAction::Download {
                    relative_path: path.to_string(),
                    box_id: r.box_id.clone(),
                })
            } else {
                // Remote unchanged — propagate the delete.
                Some(delete_remote(path, r))
            }
        }

        // --- In DB but deleted remotely ---
        (Some(l), None, Some(d)) => {
            // Deleted remotely, still local.
            if !l.is_dir && l.sha1.as_deref() != d.local_sha1.as_deref() {
                // Local was modified — local wins, re-upload. The parent is
                // resolved when the upload runs: the Box folder recorded in
                // the DB may have been deleted along with the file.
                Some(SyncAction::Upload {
                    relative_path: path.to_string(),
                    parent_id: String::new(),
                })
            } else {
                // Local unchanged — propagate the delete.
                Some(SyncAction::DeleteLocal {
                    relative_path: path.to_string(),
                })
            }
        }

        // --- In DB but deleted on both sides ---
        (None, None, Some(d)) => Some(SyncAction::RemoveDbEntry { entry_id: d.id }),

        // --- No info at all (shouldn't happen) ---
        (None, None, None) => None,
    }
}

/// The table of an upload-only root: the local side is the master, so Box is
/// made to match it and no action writes locally.
fn reconcile_entry_upload(
    path: &str,
    local: Option<&LocalEntry>,
    remote: Option<&RemoteEntry>,
    db: Option<&SyncEntry>,
) -> Option<SyncAction> {
    let relative_path = || path.to_string();
    let record = || SyncAction::RecordSynced {
        relative_path: relative_path(),
    };
    match (local, remote) {
        // A file cannot become a folder: the Box item goes first, and the
        // next pass sends the local one.
        (Some(l), Some(r)) if l.is_dir != r.is_dir => Some(delete_remote(path, r)),
        (Some(l), Some(r)) => {
            // A row of another Box item, or of the other type, is stale:
            // later deletes and uploads would address the wrong item.
            let entry_type = if l.is_dir { "folder" } else { "file" };
            let row = db.filter(|d| {
                d.entry_type == entry_type && d.box_id.as_deref() == Some(r.box_id.as_str())
            });
            if l.is_dir {
                return row.is_none().then(record);
            }
            // Equal content is only recorded, once; uploading it would repeat
            // on every pass.
            if l.sha1 == r.sha1 {
                let recorded =
                    row.is_some_and(|d| l.sha1 == d.local_sha1 && r.sha1 == d.remote_sha1);
                return (!recorded).then(record);
            }
            // Differing content is sent whatever the DB says: a two-way
            // conflict records both sides as they are.
            // The Box file's current id and etag, not the recorded ones: the
            // upload sends If-Match.
            Some(SyncAction::UploadVersion {
                relative_path: relative_path(),
                file_id: r.box_id.clone(),
                etag: r.etag.clone(),
            })
        }
        // New, or deleted on Box: send it (again).
        (Some(l), None) if l.is_dir => Some(SyncAction::CreateRemoteDir {
            relative_path: relative_path(),
            parent_id: String::new(), // resolved by sync engine
        }),
        (Some(_), None) => Some(SyncAction::Upload {
            relative_path: relative_path(),
            parent_id: String::new(), // resolved by sync engine
        }),
        // New on Box, or deleted locally.
        (None, Some(r)) => Some(delete_remote(path, r)),
        (None, None) => db.map(|d| SyncAction::RemoveDbEntry { entry_id: d.id }),
    }
}

fn delete_remote(path: &str, remote: &RemoteEntry) -> SyncAction {
    SyncAction::DeleteRemote {
        relative_path: path.to_string(),
        box_id: remote.box_id.clone(),
        etag: remote.etag.clone(),
        is_dir: remote.is_dir,
    }
}

/// Three-way comparison: entry exists in local, remote, AND DB.
fn reconcile_three_way(
    path: &str,
    local: &LocalEntry,
    remote: &RemoteEntry,
    db: &SyncEntry,
) -> Option<SyncAction> {
    // Directories don't have content to compare — just ensure they exist.
    if local.is_dir && remote.is_dir {
        return None; // Both exist, nothing to do.
    }

    let local_changed = local.sha1.as_deref() != db.local_sha1.as_deref();
    let remote_changed = remote.sha1.as_deref() != db.remote_sha1.as_deref();

    match (local_changed, remote_changed) {
        // The user took the Box version of a conflict: the conflict is over.
        // An upload that failed before turned its status into "error".
        (false, false)
            if matches!(db.sync_status.as_str(), "conflict" | "error")
                && !local.is_dir
                && local.sha1 == remote.sha1 =>
        {
            Some(SyncAction::RecordSynced {
                relative_path: path.to_string(),
            })
        }

        // Neither changed — in sync.
        (false, false) => None,

        // Only local changed — upload.
        (true, false) => Some(SyncAction::UploadVersion {
            relative_path: path.to_string(),
            file_id: remote.box_id.clone(),
            etag: remote.etag.clone(),
        }),

        // Only remote changed — download.
        (false, true) => Some(SyncAction::Download {
            relative_path: path.to_string(),
            box_id: remote.box_id.clone(),
        }),

        // Both changed — conflict.
        (true, true) => {
            // If they happen to have the same content now, no conflict.
            if local.sha1 == remote.sha1 {
                Some(SyncAction::RecordSynced {
                    relative_path: path.to_string(),
                })
            } else {
                Some(SyncAction::Conflict {
                    relative_path: path.to_string(),
                    box_id: remote.box_id.clone(),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn local_file(path: &str, sha1: &str) -> LocalEntry {
        LocalEntry {
            relative_path: path.to_string(),
            is_dir: false,
            sha1: Some(sha1.to_string()),
            size: 100,
            modified_at: "2025-01-01T00:00:00Z".to_string(),
            seen: None,
        }
    }

    fn remote_file(path: &str, sha1: &str, box_id: &str) -> RemoteEntry {
        RemoteEntry {
            relative_path: path.to_string(),
            is_dir: false,
            box_id: box_id.to_string(),
            parent_id: "0".to_string(),
            sha1: Some(sha1.to_string()),
            etag: Some("etag1".to_string()),
            size: 100,
            modified_at: Some("2025-01-01T00:00:00Z".to_string()),
        }
    }

    fn db_entry(path: &str, local_sha1: &str, remote_sha1: &str, box_id: &str) -> SyncEntry {
        SyncEntry {
            id: 1,
            sync_root_index: 0,
            box_id: Some(box_id.to_string()),
            box_parent_id: Some("0".to_string()),
            entry_type: "file".to_string(),
            relative_path: path.to_string(),
            local_sha1: Some(local_sha1.to_string()),
            remote_sha1: Some(remote_sha1.to_string()),
            remote_etag: Some("etag1".to_string()),
            remote_version_id: None,
            remote_modified_at: None,
            local_modified_at: None,
            local_size: Some(100),
            sync_status: "synced".to_string(),
            last_sync_at: None,
            last_error: None,
            retry_count: 0,
            trashed_at: None,
            trash_path: None,
        }
    }

    #[test]
    fn test_no_changes() {
        let local = vec![local_file("a.txt", "aaa")];
        let remote = vec![remote_file("a.txt", "aaa", "f1")];
        let db = vec![db_entry("a.txt", "aaa", "aaa", "f1")];

        let actions = reconcile(&local, &remote, &db, Direction::Both);
        assert!(actions.is_empty(), "expected no actions, got: {actions:?}");
    }

    #[test]
    fn test_local_modified() {
        let local = vec![local_file("a.txt", "bbb")];
        let remote = vec![remote_file("a.txt", "aaa", "f1")];
        let db = vec![db_entry("a.txt", "aaa", "aaa", "f1")];

        let actions = reconcile(&local, &remote, &db, Direction::Both);
        assert_eq!(actions.len(), 1);
        assert!(
            matches!(&actions[0], SyncAction::UploadVersion { relative_path, .. } if relative_path == "a.txt")
        );
    }

    #[test]
    fn test_remote_modified() {
        let local = vec![local_file("a.txt", "aaa")];
        let remote = vec![remote_file("a.txt", "ccc", "f1")];
        let db = vec![db_entry("a.txt", "aaa", "aaa", "f1")];

        let actions = reconcile(&local, &remote, &db, Direction::Both);
        assert_eq!(actions.len(), 1);
        assert!(
            matches!(&actions[0], SyncAction::Download { relative_path, .. } if relative_path == "a.txt")
        );
    }

    #[test]
    fn test_conflict() {
        let local = vec![local_file("a.txt", "bbb")];
        let remote = vec![remote_file("a.txt", "ccc", "f1")];
        let db = vec![db_entry("a.txt", "aaa", "aaa", "f1")];

        let actions = reconcile(&local, &remote, &db, Direction::Both);
        assert_eq!(actions.len(), 1);
        assert!(
            matches!(&actions[0], SyncAction::Conflict { relative_path, .. } if relative_path == "a.txt")
        );
    }

    #[test]
    fn test_conflict_same_content() {
        // Both sides changed to the same content — no conflict.
        let local = vec![local_file("a.txt", "bbb")];
        let remote = vec![remote_file("a.txt", "bbb", "f1")];
        let db = vec![db_entry("a.txt", "aaa", "aaa", "f1")];

        let actions = reconcile(&local, &remote, &db, Direction::Both);
        assert_eq!(actions.len(), 1);
        assert!(matches!(&actions[0], SyncAction::RecordSynced { .. }));
    }

    #[test]
    fn test_new_local_file() {
        let local = vec![local_file("new.txt", "xxx")];
        let remote = vec![];
        let db = vec![];

        let actions = reconcile(&local, &remote, &db, Direction::Both);
        assert_eq!(actions.len(), 1);
        assert!(
            matches!(&actions[0], SyncAction::Upload { relative_path, .. } if relative_path == "new.txt")
        );
    }

    #[test]
    fn test_new_remote_file() {
        let local = vec![];
        let remote = vec![remote_file("new.txt", "xxx", "f2")];
        let db = vec![];

        let actions = reconcile(&local, &remote, &db, Direction::Both);
        assert_eq!(actions.len(), 1);
        assert!(
            matches!(&actions[0], SyncAction::Download { relative_path, .. } if relative_path == "new.txt")
        );
    }

    #[test]
    fn test_deleted_locally_remote_unchanged() {
        let local = vec![];
        let remote = vec![remote_file("a.txt", "aaa", "f1")];
        let db = vec![db_entry("a.txt", "aaa", "aaa", "f1")];

        let actions = reconcile(&local, &remote, &db, Direction::Both);
        assert_eq!(actions.len(), 1);
        assert!(matches!(&actions[0], SyncAction::DeleteRemote { .. }));
    }

    #[test]
    fn test_deleted_locally_remote_changed() {
        // Local deleted, but remote was updated — remote wins.
        let local = vec![];
        let remote = vec![remote_file("a.txt", "ccc", "f1")];
        let db = vec![db_entry("a.txt", "aaa", "aaa", "f1")];

        let actions = reconcile(&local, &remote, &db, Direction::Both);
        assert_eq!(actions.len(), 1);
        assert!(matches!(&actions[0], SyncAction::Download { .. }));
    }

    #[test]
    fn test_deleted_remotely_local_unchanged() {
        let local = vec![local_file("a.txt", "aaa")];
        let remote = vec![];
        let db = vec![db_entry("a.txt", "aaa", "aaa", "f1")];

        let actions = reconcile(&local, &remote, &db, Direction::Both);
        assert_eq!(actions.len(), 1);
        assert!(matches!(&actions[0], SyncAction::DeleteLocal { .. }));
    }

    #[test]
    fn test_deleted_remotely_local_changed() {
        // Remote deleted, but local was modified — local wins.
        let local = vec![local_file("a.txt", "bbb")];
        let remote = vec![];
        let db = vec![db_entry("a.txt", "aaa", "aaa", "f1")];

        let actions = reconcile(&local, &remote, &db, Direction::Both);
        assert_eq!(actions.len(), 1);
        assert!(matches!(&actions[0], SyncAction::Upload { .. }));
    }

    #[test]
    fn test_deleted_both_sides() {
        let local = vec![];
        let remote = vec![];
        let db = vec![db_entry("a.txt", "aaa", "aaa", "f1")];

        let actions = reconcile(&local, &remote, &db, Direction::Both);
        assert_eq!(actions.len(), 1);
        assert!(matches!(
            &actions[0],
            SyncAction::RemoveDbEntry { entry_id: 1 }
        ));
    }

    #[test]
    fn guard_never_synced_is_ok() {
        assert!(matches!(
            evaluate_root_guard(0, false, false, Direction::Both),
            RootGuard::Ok
        ));
        assert!(matches!(
            evaluate_root_guard(0, false, true, Direction::Both),
            RootGuard::Ok
        ));
    }

    #[test]
    fn guard_synced_with_content_is_ok() {
        assert!(matches!(
            evaluate_root_guard(10, false, true, Direction::Both),
            RootGuard::Ok
        ));
    }

    #[test]
    fn guard_synced_without_content_suspends() {
        assert!(matches!(
            evaluate_root_guard(10, false, false, Direction::Both),
            RootGuard::Suspend(_)
        ));
    }

    #[test]
    fn guard_already_suspended_stays_suspended() {
        // Even with content present, an already-suspended root does not self-heal.
        assert!(matches!(
            evaluate_root_guard(10, true, true, Direction::Both),
            RootGuard::Suspend(_)
        ));
    }

    #[test]
    fn guard_upload_empty_never_synced_waits() {
        assert!(matches!(
            evaluate_root_guard(0, false, false, Direction::Upload),
            RootGuard::Wait(_)
        ));
    }

    #[test]
    fn guard_upload_empty_synced_suspends() {
        assert!(matches!(
            evaluate_root_guard(5, false, false, Direction::Upload),
            RootGuard::Suspend(_)
        ));
    }

    #[test]
    fn guard_upload_content_ok() {
        assert_eq!(
            evaluate_root_guard(0, false, true, Direction::Upload),
            RootGuard::Ok
        );
    }

    #[test]
    fn guard_both_unchanged() {
        assert_eq!(
            evaluate_root_guard(0, false, false, Direction::Both),
            RootGuard::Ok
        );
        assert!(matches!(
            evaluate_root_guard(5, false, false, Direction::Both),
            RootGuard::Suspend(_)
        ));
    }

    #[test]
    fn refuses_local_write_table() {
        let path = || "a".to_string();
        let id = || "f1".to_string();
        let writes_locally = [
            SyncAction::Download {
                relative_path: path(),
                box_id: id(),
            },
            SyncAction::DeleteLocal {
                relative_path: path(),
            },
            SyncAction::CreateLocalDir {
                relative_path: path(),
            },
            SyncAction::Conflict {
                relative_path: path(),
                box_id: id(),
            },
        ];
        let others = [
            SyncAction::Upload {
                relative_path: path(),
                parent_id: id(),
            },
            SyncAction::UploadVersion {
                relative_path: path(),
                file_id: id(),
                etag: None,
            },
            delete_remote("a", &remote_file("a", "aaa", "f1")),
            SyncAction::CreateRemoteDir {
                relative_path: path(),
                parent_id: id(),
            },
            SyncAction::RemoveDbEntry { entry_id: 1 },
            SyncAction::RecordSynced {
                relative_path: path(),
            },
            trash_remote("a", RemoteKind::Folder),
        ];
        for a in &writes_locally {
            assert!(refuses_local_write(Direction::Upload, a), "{a:?}");
            assert!(!refuses_local_write(Direction::Both, a), "{a:?}");
        }
        for a in &others {
            assert!(!refuses_local_write(Direction::Upload, a), "{a:?}");
            assert!(!refuses_local_write(Direction::Both, a), "{a:?}");
        }
    }

    #[test]
    fn refuses_box_trash_table() {
        for kind in [RemoteKind::File, RemoteKind::Folder, RemoteKind::WebLink] {
            let a = trash_remote("a", kind);
            assert!(refuses_box_trash(Direction::Both, &a), "{a:?}");
            assert!(!refuses_box_trash(Direction::Upload, &a), "{a:?}");
        }
        // A two-way root still deletes on Box what was deleted locally.
        let delete = delete_remote("a", &remote_file("a", "aaa", "f1"));
        assert!(!refuses_box_trash(Direction::Both, &delete));
    }

    /// The conflicts of roots given as `(is_upload_only, folder ids)`.
    fn overlaps(roots: &[(bool, &[&str])]) -> Vec<(usize, usize)> {
        let roots: Vec<_> = roots
            .iter()
            .enumerate()
            .map(|(i, (upload, ids))| (i, *upload, ids.iter().map(|s| s.to_string()).collect()))
            .collect();
        overlap_conflicts(&roots)
    }

    #[test]
    fn overlap_same_folder() {
        assert_eq!(
            overlaps(&[(true, &["0", "5"]), (false, &["0", "5"])]),
            [(0, 1)]
        );
    }

    #[test]
    fn overlap_upload_contains_other() {
        assert_eq!(
            overlaps(&[(true, &["0", "5"]), (false, &["0", "5", "7"])]),
            [(0, 1)]
        );
    }

    #[test]
    fn overlap_upload_inside_other() {
        assert_eq!(
            overlaps(&[(true, &["0", "5", "7"]), (false, &["0", "5"])]),
            [(0, 1)]
        );
    }

    #[test]
    fn overlap_siblings_ok() {
        assert_eq!(overlaps(&[(true, &["0", "5"]), (false, &["0", "6"])]), []);
    }

    #[test]
    fn overlap_two_way_only_ignored() {
        assert_eq!(
            overlaps(&[(false, &["0", "5"]), (false, &["0", "5", "7"])]),
            []
        );
    }

    #[test]
    fn overlap_names_the_upload_only_root_first() {
        assert_eq!(
            overlaps(&[(false, &["0", "5"]), (true, &["0", "5", "7"])]),
            [(1, 0)]
        );
    }

    #[test]
    fn overlap_lists_every_pair_once() {
        assert_eq!(
            overlaps(&[
                (true, &["0"]),
                (true, &["0", "5"]),
                (false, &["0", "6"]),
                (false, &["0", "6", "8"]),
            ]),
            [(0, 1), (0, 2), (0, 3)]
        );
    }

    fn unreadable(paths: &[&str]) -> HashSet<String> {
        paths.iter().map(|p| p.to_string()).collect()
    }

    /// The paths of the Box deletes left after `keep_unreadable`.
    fn deletes_left(delete: &[&str], unreadable_paths: &[&str]) -> Vec<String> {
        let actions = delete
            .iter()
            .map(|p| delete_remote(p, &remote_file(p, "aaa", "f1")))
            .collect();
        keep_unreadable(actions, &unreadable(unreadable_paths), &[])
            .into_iter()
            .map(|a| match a {
                SyncAction::DeleteRemote { relative_path, .. } => relative_path,
                other => panic!("unexpected {other:?}"),
            })
            .collect()
    }

    #[test]
    fn keep_unreadable_same_path() {
        assert!(deletes_left(&["d/a.txt"], &["d/a.txt"]).is_empty());
    }

    #[test]
    fn keep_unreadable_below() {
        assert!(deletes_left(&["d/sub/a.txt", "d/sub"], &["d"]).is_empty());
    }

    #[test]
    fn keep_unreadable_folder_above() {
        assert!(deletes_left(&["d/sub", "d"], &["d/sub/a.txt"]).is_empty());
    }

    #[test]
    fn keep_unreadable_leaves_siblings() {
        let siblings = ["d/b.txt", "d/a.txt.bak", "d/a", "e"];
        assert_eq!(deletes_left(&siblings, &["d/a.txt"]), siblings);
    }

    #[test]
    fn keep_unreadable_keeps_the_db_entry() {
        let mut gone = db_entry("gone.txt", "aaa", "aaa", "f2");
        gone.id = 2;
        let db = [db_entry("a.txt", "aaa", "aaa", "f1"), gone];
        let actions = vec![
            SyncAction::RemoveDbEntry { entry_id: 1 },
            SyncAction::RemoveDbEntry { entry_id: 2 },
        ];
        assert_eq!(
            keep_unreadable(actions, &unreadable(&["a.txt"]), &db),
            [SyncAction::RemoveDbEntry { entry_id: 2 }]
        );
    }

    #[test]
    fn keep_unreadable_leaves_other_actions() {
        let actions = vec![
            SyncAction::CreateRemoteDir {
                relative_path: "d".into(),
                parent_id: String::new(),
            },
            SyncAction::Upload {
                relative_path: "d/b.txt".into(),
                parent_id: String::new(),
            },
        ];
        assert_eq!(
            keep_unreadable(actions.clone(), &unreadable(&["d/a.txt"]), &[]),
            actions
        );
    }

    #[test]
    fn keep_unreadable_drops_what_writes_over_the_path() {
        let paths = ["d", "d/a.txt", "d/a.txt/x", "d/b.txt"];
        let actions_at = |p: &str| {
            let relative_path = p.to_string();
            let box_id = "f1".to_string();
            [
                SyncAction::Download {
                    relative_path: relative_path.clone(),
                    box_id: box_id.clone(),
                },
                SyncAction::Conflict {
                    relative_path: relative_path.clone(),
                    box_id: box_id.clone(),
                },
                SyncAction::DeleteLocal {
                    relative_path: relative_path.clone(),
                },
                SyncAction::CreateLocalDir {
                    relative_path: relative_path.clone(),
                },
                SyncAction::UploadVersion {
                    relative_path,
                    file_id: box_id,
                    etag: None,
                },
            ]
        };
        let actions = paths.iter().flat_map(|p| actions_at(p)).collect();
        assert_eq!(
            keep_unreadable(actions, &unreadable(&["d/a.txt"]), &[]),
            actions_at("d/b.txt")
        );
    }

    #[test]
    fn deletes_come_after_other_actions_and_deepest_first() {
        // DB tracks d, d/e, d/e/b.txt, d/a.txt, all on Box; local has none
        // of them; plus a new local file n.txt.
        let remote = vec![
            remote_dir("d", "d"),
            remote_dir("d/e", "e"),
            remote_file("d/e/b.txt", "bbb", "b"),
            remote_file("d/a.txt", "aaa", "a"),
        ];
        let db = vec![
            db_dir("d", "d"),
            db_dir("d/e", "e"),
            db_entry("d/e/b.txt", "bbb", "bbb", "b"),
            db_entry("d/a.txt", "aaa", "aaa", "a"),
        ];
        let actions = reconcile(&[local_file("n.txt", "1")], &remote, &db, Direction::Both);
        let pos = |id: &str| {
            actions
                .iter()
                .position(|a| matches!(a, SyncAction::DeleteRemote { box_id, .. } if box_id == id))
                .unwrap()
        };
        assert!(
            matches!(actions[0], SyncAction::Upload { .. }),
            "{actions:?}"
        );
        assert!(pos("b") < pos("e") && pos("e") < pos("d") && pos("a") < pos("d"));
    }

    #[test]
    fn changed_file_in_folder_deleted_on_box_uploads_after_the_folder_delete() {
        // Box deleted folder d; locally d/t.txt changed since the last sync.
        let local = vec![local_dir("d"), local_file("d/t.txt", "new")];
        let db = vec![
            SyncEntry {
                entry_type: "folder".to_string(),
                local_sha1: None,
                remote_sha1: None,
                ..db_entry("d", "", "", "fd")
            },
            SyncEntry {
                box_parent_id: Some("fd".to_string()),
                ..db_entry("d/t.txt", "old", "old", "ft")
            },
        ];
        let actions = reconcile(&local, &[], &db, Direction::Both);
        // The folder delete runs first and drops the entry of the deleted
        // folder; the upload then resolves its parent anew instead of using
        // the deleted Box folder "fd".
        assert_eq!(
            actions,
            [
                SyncAction::DeleteLocal {
                    relative_path: "d".into()
                },
                SyncAction::Upload {
                    relative_path: "d/t.txt".into(),
                    parent_id: String::new()
                },
            ]
        );
    }

    #[test]
    fn new_file_in_folder_deleted_on_box_uploads_after_the_folder_delete() {
        // Box deleted folder d; locally d/t.txt changed and d/n.txt is new.
        let local = vec![
            local_dir("d"),
            local_file("d/n.txt", "n"),
            local_file("d/t.txt", "new"),
        ];
        let db = vec![
            SyncEntry {
                entry_type: "folder".to_string(),
                local_sha1: None,
                remote_sha1: None,
                ..db_entry("d", "", "", "fd")
            },
            SyncEntry {
                box_parent_id: Some("fd".to_string()),
                ..db_entry("d/t.txt", "old", "old", "ft")
            },
        ];
        let actions = reconcile(&local, &[], &db, Direction::Both);
        assert_eq!(
            actions,
            [
                SyncAction::DeleteLocal {
                    relative_path: "d".into()
                },
                SyncAction::Upload {
                    relative_path: "d/n.txt".into(),
                    parent_id: String::new()
                },
                SyncAction::Upload {
                    relative_path: "d/t.txt".into(),
                    parent_id: String::new()
                },
            ]
        );
    }

    fn local_dir(path: &str) -> LocalEntry {
        LocalEntry {
            is_dir: true,
            sha1: None,
            ..local_file(path, "")
        }
    }

    fn unsynced(paths: &[&str]) -> HashSet<String> {
        paths.iter().map(|p| p.to_string()).collect()
    }

    fn local_paths(v: &[LocalEntry]) -> Vec<&str> {
        v.iter().map(|e| e.relative_path.as_str()).collect()
    }

    #[test]
    fn untracked_local_folder_with_only_unsynced_files_is_dropped() {
        // "k" and "k/sub" were kept after a delete on Box: they hold only
        // files boxyncd does not sync and are no longer tracked.
        let mut local = vec![local_dir("k"), local_dir("k/sub"), local_dir("new")];
        let mut remote = vec![];
        prune_unsynced_only_dirs(
            &mut local,
            &mut remote,
            &[],
            &unsynced(&["k/sub"]),
            &HashSet::new(),
        );
        // An empty new folder still goes to Box.
        assert_eq!(local_paths(&local), ["new"]);
        assert_eq!(
            reconcile(&local, &remote, &[], Direction::Both),
            [SyncAction::CreateRemoteDir {
                relative_path: "new".into(),
                parent_id: String::new()
            }]
        );
    }

    #[test]
    fn folder_with_synced_content_or_known_folder_stays() {
        let mut local = vec![
            local_dir("a"),
            local_file("a/f.txt", "1"),
            local_dir("b"),
            local_dir("c"),
        ];
        let mut remote = vec![RemoteEntry {
            is_dir: true,
            sha1: None,
            ..remote_file("c", "", "c")
        }];
        let db = vec![SyncEntry {
            entry_type: "folder".to_string(),
            ..db_entry("b", "", "", "b")
        }];
        prune_unsynced_only_dirs(
            &mut local,
            &mut remote,
            &db,
            &unsynced(&["a", "b", "c"]),
            &HashSet::new(),
        );
        assert_eq!(local_paths(&local), ["a", "a/f.txt", "b", "c"]);
        assert_eq!(remote.len(), 1);
    }

    #[test]
    fn untracked_remote_folder_with_only_unsynced_files_is_dropped() {
        let mut local = vec![];
        let mut remote = vec![
            RemoteEntry {
                is_dir: true,
                sha1: None,
                ..remote_file("k", "", "k")
            },
            RemoteEntry {
                is_dir: true,
                sha1: None,
                ..remote_file("e", "", "e")
            },
        ];
        prune_unsynced_only_dirs(
            &mut local,
            &mut remote,
            &[],
            &HashSet::new(),
            &unsynced(&["k"]),
        );
        let left: Vec<&str> = remote.iter().map(|e| e.relative_path.as_str()).collect();
        assert_eq!(left, ["e"]);
    }

    #[test]
    fn reconcile_ignores_alert_file() {
        // Local has only the alert file; DB/remote empty. No action for it.
        let local = vec![local_file(ALERT_FILENAME, "zzz")];
        let actions = reconcile(&local, &[], &[], Direction::Both);
        assert!(
            actions.is_empty(),
            "alert file must be ignored, got: {actions:?}"
        );
    }

    fn remote_dir(path: &str, box_id: &str) -> RemoteEntry {
        RemoteEntry {
            is_dir: true,
            sha1: None,
            ..remote_file(path, "", box_id)
        }
    }

    fn db_dir(path: &str, box_id: &str) -> SyncEntry {
        SyncEntry {
            entry_type: "folder".to_string(),
            local_sha1: None,
            remote_sha1: None,
            ..db_entry(path, "", "", box_id)
        }
    }

    fn upload_entry(
        local: Option<LocalEntry>,
        remote: Option<RemoteEntry>,
        db: Option<SyncEntry>,
    ) -> Option<SyncAction> {
        reconcile_entry(
            "a",
            local.as_ref(),
            remote.as_ref(),
            db.as_ref(),
            Direction::Upload,
        )
    }

    fn upload_version() -> Option<SyncAction> {
        Some(SyncAction::UploadVersion {
            relative_path: "a".into(),
            file_id: "f1".into(),
            etag: Some("etag1".into()),
        })
    }

    fn upload() -> Option<SyncAction> {
        Some(SyncAction::Upload {
            relative_path: "a".into(),
            parent_id: String::new(),
        })
    }

    fn create_remote_dir() -> Option<SyncAction> {
        Some(SyncAction::CreateRemoteDir {
            relative_path: "a".into(),
            parent_id: String::new(),
        })
    }

    fn record_synced() -> Option<SyncAction> {
        Some(SyncAction::RecordSynced {
            relative_path: "a".into(),
        })
    }

    fn trash(box_id: &str, is_dir: bool) -> Option<SyncAction> {
        Some(SyncAction::DeleteRemote {
            relative_path: "a".into(),
            box_id: box_id.into(),
            etag: Some("etag1".into()),
            is_dir,
        })
    }

    #[test]
    fn upload_box_changed_reuploads() {
        // The etag and id are those of the Box file as it is now: the upload
        // sends If-Match.
        let db = SyncEntry {
            remote_etag: Some("old-etag".into()),
            ..db_entry("a", "aaa", "aaa", "old-id")
        };
        let got = upload_entry(
            Some(local_file("a", "aaa")),
            Some(remote_file("a", "ccc", "f1")),
            Some(db),
        );
        assert_eq!(got, upload_version());
    }

    #[test]
    fn upload_both_changed_reuploads() {
        let got = upload_entry(
            Some(local_file("a", "bbb")),
            Some(remote_file("a", "ccc", "f1")),
            Some(db_entry("a", "aaa", "aaa", "f1")),
        );
        assert_eq!(got, upload_version());
    }

    #[test]
    fn upload_local_changed_uploads() {
        let got = upload_entry(
            Some(local_file("a", "bbb")),
            Some(remote_file("a", "aaa", "f1")),
            Some(db_entry("a", "aaa", "aaa", "f1")),
        );
        assert_eq!(got, upload_version());
    }

    #[test]
    fn upload_both_changed_same_content_records() {
        let got = upload_entry(
            Some(local_file("a", "bbb")),
            Some(remote_file("a", "bbb", "f1")),
            Some(db_entry("a", "aaa", "aaa", "f1")),
        );
        assert_eq!(got, record_synced());
    }

    #[test]
    fn upload_unchanged_does_nothing() {
        let got = upload_entry(
            Some(local_file("a", "aaa")),
            Some(remote_file("a", "aaa", "f1")),
            Some(db_entry("a", "aaa", "aaa", "f1")),
        );
        assert_eq!(got, None);
    }

    #[test]
    fn upload_two_way_conflict_row_reuploads() {
        // A two-way conflict records both differing sides; after the root is
        // switched to upload neither side has changed since, but they differ.
        let got = upload_entry(
            Some(local_file("a", "bbb")),
            Some(remote_file("a", "ccc", "f1")),
            Some(db_entry("a", "bbb", "ccc", "f1")),
        );
        assert_eq!(got, upload_version());
    }

    #[test]
    fn upload_folders_on_both_sides() {
        let local = || Some(local_dir("a"));
        let remote = || Some(remote_dir("a", "d1"));
        assert_eq!(
            upload_entry(local(), remote(), Some(db_dir("a", "d1"))),
            None
        );
        assert_eq!(upload_entry(local(), remote(), None), record_synced());
    }

    /// What the engine writes to the DB for `RecordSynced`.
    fn recorded(local: &LocalEntry, remote: &RemoteEntry) -> SyncEntry {
        SyncEntry {
            entry_type: if local.is_dir { "folder" } else { "file" }.to_string(),
            local_sha1: local.sha1.clone(),
            remote_sha1: remote.sha1.clone(),
            ..db_entry("a", "", "", &remote.box_id)
        }
    }

    #[test]
    fn upload_folder_with_stale_row_is_recorded_once() {
        let (local, remote) = (local_dir("a"), remote_dir("a", "d2"));
        for stale in [db_dir("a", "d1"), db_entry("a", "aaa", "aaa", "d2")] {
            let got = upload_entry(Some(local.clone()), Some(remote.clone()), Some(stale));
            assert_eq!(got, record_synced());
        }
        let row = recorded(&local, &remote);
        assert_eq!(upload_entry(Some(local), Some(remote), Some(row)), None);
    }

    #[test]
    fn upload_equal_file_with_stale_row_is_recorded_once() {
        let (local, remote) = (local_file("a", "aaa"), remote_file("a", "aaa", "f2"));
        let folder_row = SyncEntry {
            entry_type: "folder".to_string(),
            ..db_entry("a", "aaa", "aaa", "f2")
        };
        for stale in [db_entry("a", "aaa", "aaa", "f1"), folder_row] {
            let got = upload_entry(Some(local.clone()), Some(remote.clone()), Some(stale));
            assert_eq!(got, record_synced());
        }
        let row = recorded(&local, &remote);
        assert_eq!(upload_entry(Some(local), Some(remote), Some(row)), None);
    }

    #[test]
    fn upload_new_both_same_records() {
        let got = upload_entry(
            Some(local_file("a", "aaa")),
            Some(remote_file("a", "aaa", "f1")),
            None,
        );
        assert_eq!(got, record_synced());
    }

    #[test]
    fn upload_new_both_differ_reuploads() {
        let got = upload_entry(
            Some(local_file("a", "aaa")),
            Some(remote_file("a", "ccc", "f1")),
            None,
        );
        assert_eq!(got, upload_version());
    }

    #[test]
    fn upload_type_mismatch_no_db_trashes() {
        let got = upload_entry(
            Some(local_dir("a")),
            Some(remote_file("a", "ccc", "f1")),
            None,
        );
        assert_eq!(got, trash("f1", false));
    }

    #[test]
    fn upload_type_mismatch_with_db_trashes() {
        let got = upload_entry(
            Some(local_file("a", "aaa")),
            Some(RemoteEntry {
                etag: Some("etag1".into()),
                ..remote_dir("a", "d1")
            }),
            Some(db_entry("a", "aaa", "aaa", "f1")),
        );
        assert_eq!(got, trash("d1", true));
    }

    #[test]
    fn upload_local_only_uploads() {
        assert_eq!(
            upload_entry(Some(local_file("a", "aaa")), None, None),
            upload()
        );
        assert_eq!(
            upload_entry(Some(local_dir("a")), None, None),
            create_remote_dir()
        );
    }

    #[test]
    fn upload_box_only_trashes() {
        assert_eq!(
            upload_entry(None, Some(remote_file("a", "aaa", "f1")), None),
            trash("f1", false)
        );
        assert_eq!(
            upload_entry(None, Some(remote_dir("a", "d1")), None),
            trash("d1", true)
        );
    }

    #[test]
    fn upload_deleted_on_box_reuploads() {
        assert_eq!(
            upload_entry(
                Some(local_file("a", "aaa")),
                None,
                Some(db_entry("a", "aaa", "aaa", "f1"))
            ),
            upload()
        );
        assert_eq!(
            upload_entry(Some(local_dir("a")), None, Some(db_dir("a", "d1"))),
            create_remote_dir()
        );
    }

    #[test]
    fn upload_deleted_on_box_local_changed_reuploads() {
        let got = upload_entry(
            Some(local_file("a", "bbb")),
            None,
            Some(db_entry("a", "aaa", "aaa", "f1")),
        );
        assert_eq!(got, upload());
    }

    #[test]
    fn upload_deleted_locally_box_changed_trashes() {
        let got = upload_entry(
            None,
            Some(remote_file("a", "ccc", "f1")),
            Some(db_entry("a", "aaa", "aaa", "f1")),
        );
        assert_eq!(got, trash("f1", false));
    }

    #[test]
    fn upload_db_only_removes_entry() {
        let got = upload_entry(None, None, Some(db_entry("a", "aaa", "aaa", "f1")));
        assert_eq!(got, Some(SyncAction::RemoveDbEntry { entry_id: 1 }));
    }

    #[test]
    fn upload_never_returns_local_write() {
        let locals = [
            None,
            Some(local_dir("a")),
            Some(local_file("a", "old")),
            Some(local_file("a", "new-local")),
            Some(local_file("a", "new-box")),
        ];
        let remotes = [
            None,
            Some(remote_dir("a", "d1")),
            Some(remote_file("a", "old", "f1")),
            Some(remote_file("a", "new-local", "f1")),
            Some(remote_file("a", "new-box", "f1")),
        ];
        let mut dbs = vec![None, Some(db_dir("a", "d1"))];
        for local_sha in ["old", "new-local", "new-box"] {
            for remote_sha in ["old", "new-local", "new-box"] {
                dbs.push(Some(db_entry("a", local_sha, remote_sha, "f1")));
            }
        }
        for local in &locals {
            for remote in &remotes {
                for db in &dbs {
                    let got = upload_entry(local.clone(), remote.clone(), db.clone());
                    assert!(
                        !matches!(
                            got,
                            Some(
                                SyncAction::Download { .. }
                                    | SyncAction::DeleteLocal { .. }
                                    | SyncAction::CreateLocalDir { .. }
                                    | SyncAction::Conflict { .. }
                            )
                        ),
                        "{got:?} for {local:?} {remote:?} {db:?}"
                    );
                }
            }
        }
    }

    fn skipped(path: &str, kind: RemoteKind, outside_rules: bool) -> SkippedRemote {
        SkippedRemote {
            relative_path: path.into(),
            box_id: format!("id-{path}"),
            kind,
            size: 1,
            outside_rules,
        }
    }

    fn trash_remote(path: &str, kind: RemoteKind) -> SyncAction {
        SyncAction::TrashRemote {
            relative_path: path.into(),
            box_id: format!("id-{path}"),
            kind,
        }
    }

    #[test]
    fn trash_actions_topmost_only() {
        // In any order: the Box walk lists folders concurrently.
        let list = [
            skipped("x.lnk", RemoteKind::File, true),
            skipped("old/sub/b.exe", RemoteKind::File, true),
            skipped("old/sub", RemoteKind::Folder, true),
            skipped("old/a.exe", RemoteKind::File, true),
            skipped("old", RemoteKind::Folder, true),
            skipped("old-too", RemoteKind::File, true),
        ];
        assert_eq!(
            trash_actions(&list, true, |_| false),
            [
                trash_remote("old", RemoteKind::Folder),
                trash_remote("old-too", RemoteKind::File),
                trash_remote("x.lnk", RemoteKind::File),
            ]
        );
    }

    #[test]
    fn trash_actions_skip_alert_and_control() {
        let list = [
            skipped(ALERT_FILENAME, RemoteKind::File, true),
            skipped("filter.txt", RemoteKind::File, true),
        ];
        assert_eq!(trash_actions(&list, true, |p| p == "filter.txt"), []);
    }

    #[test]
    fn trash_actions_include_web_links() {
        let list = [skipped("d/link", RemoteKind::WebLink, false)];
        for outside in [true, false] {
            assert_eq!(
                trash_actions(&list, outside, |_| false),
                [trash_remote("d/link", RemoteKind::WebLink)]
            );
        }
    }

    #[test]
    fn trash_actions_no_filter_file_leaves_outside() {
        let list = [
            skipped("f", RemoteKind::File, true),
            skipped("d", RemoteKind::Folder, true),
            skipped("d/l", RemoteKind::WebLink, true),
            skipped("l", RemoteKind::WebLink, true),
            skipped("in", RemoteKind::WebLink, false),
        ];
        assert_eq!(
            trash_actions(&list, false, |_| false),
            [trash_remote("in", RemoteKind::WebLink)]
        );
    }

    #[test]
    fn pass_through_folder_not_trashed() {
        use crate::sync::filter::{PathFilter, Side, Verdict};
        let root: crate::config::SyncRoot = toml::from_str(
            "local_path='/s'\nbox_folder_id='1'\ndirection='upload'\nrules=['EXC **','INC a/b']",
        )
        .unwrap();
        let filter = PathFilter::new(&root, Side::Remote);
        assert_eq!(filter.verdict("a", true), Verdict::PassThrough);
        let list: Vec<SkippedRemote> = ["a", "a/b", "c"]
            .into_iter()
            .filter(|p| !filter.allows(p, true))
            .map(|p| skipped(p, RemoteKind::Folder, true))
            .collect();
        assert_eq!(
            trash_actions(&list, true, |p| filter.is_control_file(p)),
            [trash_remote("c", RemoteKind::Folder)]
        );
    }

    #[test]
    fn keep_unreadable_drops_the_trash_of_that_path() {
        let actions = vec![
            trash_remote("d", RemoteKind::WebLink),
            trash_remote("e", RemoteKind::Folder),
        ];
        assert_eq!(
            keep_unreadable(actions, &unreadable(&["d"]), &[]),
            [trash_remote("e", RemoteKind::Folder)]
        );
    }

    /// The position of the Box delete of `path`.
    fn trash_pos(actions: &[SyncAction], path: &str) -> usize {
        actions
            .iter()
            .position(|a| {
                matches!(a, SyncAction::DeleteRemote { relative_path, .. } if relative_path == path)
            })
            .unwrap_or_else(|| panic!("no DeleteRemote for {path}: {actions:?}"))
    }

    #[test]
    fn upload_mismatch_defers_children() {
        // "a" is a folder here and a file on Box.
        let local = [
            local_dir("a"),
            local_dir("a/s"),
            local_file("a/s/y", "2"),
            local_file("a/x", "1"),
        ];
        let remote = [remote_file("a", "ccc", "f1")];
        let actions = reconcile(&local, &remote, &[], Direction::Upload);
        // Nothing below "a" can go to Box before the folder exists there.
        assert_eq!(actions.len(), 1, "{actions:?}");
        assert_eq!(trash_pos(&actions, "a"), 0);
    }

    #[test]
    fn upload_mismatch_box_folder_is_emptied_first() {
        // "a" is a file here and a folder on Box.
        let local = [local_file("a", "1")];
        let remote = [remote_dir("a", "d1"), remote_file("a/x", "2", "f1")];
        let actions = reconcile(&local, &remote, &[], Direction::Upload);
        assert_eq!(actions.len(), 2, "{actions:?}");
        assert!(trash_pos(&actions, "a/x") < trash_pos(&actions, "a"));
    }

    #[test]
    fn upload_folders_deleted_on_box_are_created_top_down_before_their_files() {
        let local = [local_dir("a"), local_dir("a/b"), local_file("a/b/x", "1")];
        let db = [
            db_dir("a", "fa"),
            db_dir("a/b", "fb"),
            db_entry("a/b/x", "1", "1", "fx"),
        ];
        let actions = reconcile(&local, &[], &db, Direction::Upload);
        assert_eq!(
            actions,
            [
                SyncAction::CreateRemoteDir {
                    relative_path: "a".into(),
                    parent_id: String::new()
                },
                SyncAction::CreateRemoteDir {
                    relative_path: "a/b".into(),
                    parent_id: String::new()
                },
                SyncAction::Upload {
                    relative_path: "a/b/x".into(),
                    parent_id: String::new()
                },
            ]
        );
    }
}
