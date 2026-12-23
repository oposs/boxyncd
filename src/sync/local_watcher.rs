use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use notify::{EventKind, EventKindMask};
use notify_debouncer_full::{Config, DebounceEventResult, Debouncer, NoCache, new_debouncer_opt};
use tokio::sync::mpsc;

/// A change event from the local filesystem watcher.
#[derive(Debug, Clone)]
pub struct LocalChange {
    /// Which sync root this change belongs to (index into config.sync).
    pub root_index: usize,
    /// Absolute path of the changed file/directory.
    pub path: PathBuf,
    /// The watcher lost events for this root: only a full sync of the
    /// root finds the changes. `path` is the root itself.
    pub rescan: bool,
}

/// Whether an event can mean a change on disk. Reading a file or listing a
/// folder fires `Access` events (open, close without write); they change
/// nothing and must not start sync work. A close after writing is kept: it
/// marks the end of a write. The watcher does not ask for the others, but a
/// backend that filters in user space may still pass some through.
fn is_change(kind: &EventKind) -> bool {
    use notify::event::{AccessKind, AccessMode};
    match kind {
        EventKind::Access(AccessKind::Close(AccessMode::Write)) => true,
        EventKind::Access(_) => false,
        EventKind::Any
        | EventKind::Create(_)
        | EventKind::Modify(_)
        | EventKind::Remove(_)
        | EventKind::Other => true,
    }
}

/// Start watching all sync roots for local filesystem changes.
///
/// Returns a receiver that produces `LocalChange` events when files are
/// created, modified, or deleted. Events are debounced to coalesce
/// rapid-fire inotify bursts (e.g., editor save = truncate + write).
/// Reads do not produce events.
///
/// A root whose folder is missing is left out until
/// [`WatcherHandle::rewatch`] finds it.
///
/// The watcher runs until the returned `WatcherHandle` is dropped.
pub fn start_local_watchers(
    roots: &[(usize, PathBuf)],
    debounce_ms: u64,
) -> Result<(mpsc::UnboundedReceiver<LocalChange>, WatcherHandle)> {
    let (tx, rx) = mpsc::unbounded_channel();

    // Build a mapping from watched root paths to root indices,
    // so we can tag events with the correct root.
    let root_map: Vec<(usize, PathBuf)> = roots.to_vec();

    let tx_clone = tx.clone();
    let root_map_clone = root_map.clone();
    let unwatched: Arc<Mutex<BTreeSet<usize>>> = Arc::default();
    let unwatched_clone = unwatched.clone();

    // Without ACCESS_OPEN and ACCESS_CLOSE_NOWRITE, inotify is not even
    // asked for the events a read fires. NoCache: inotify pairs renames
    // itself; a file id cache would walk every sync root at start-up.
    let config = Config::default()
        .with_timeout(Duration::from_millis(debounce_ms))
        .with_notify_config(
            notify::Config::default()
                .with_event_kinds(EventKindMask::CORE | EventKindMask::ACCESS_CLOSE),
        );
    let mut debouncer = new_debouncer_opt(
        config,
        move |result: DebounceEventResult| match result {
            Ok(events) => {
                for event in events {
                    if let Some(root) = removed_root(&event, &root_map_clone) {
                        unwatched_clone.lock().unwrap().insert(root);
                    }
                    for change in changes_for(&event, &root_map_clone) {
                        let _ = tx_clone.send(change);
                    }
                }
            }
            Err(errors) => {
                for e in errors {
                    tracing::error!(error = %e, "local watcher error");
                }
            }
        },
        NoCache,
    )
    .context("Failed to create file watcher")?;

    // Watch each root recursively
    for (index, root_path) in &root_map {
        match debouncer.watch(root_path, notify::RecursiveMode::Recursive) {
            Ok(()) => tracing::info!(root = %root_path.display(), "watching for local changes"),
            // The other roots must still sync; `rewatch` picks this one up.
            Err(_) if is_missing(root_path) => {
                tracing::error!(
                    root = %root_path.display(),
                    "local folder is missing: its changes are not seen until a full sync \
                     finds the folder again"
                );
                unwatched.lock().unwrap().insert(*index);
            }
            Err(e) => {
                return Err(e).with_context(|| {
                    format!("Failed to watch root {}: {}", index, root_path.display())
                });
            }
        }
    }

    Ok((
        rx,
        WatcherHandle {
            debouncer,
            roots: root_map,
            unwatched,
        },
    ))
}

/// Whether there is nothing at `path`; false when that cannot be told.
fn is_missing(path: &Path) -> bool {
    std::fs::metadata(path).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
}

/// Handle that keeps the watcher alive. Drop to stop watching.
pub struct WatcherHandle {
    debouncer: Debouncer<notify::RecommendedWatcher, NoCache>,
    roots: Vec<(usize, PathBuf)>,
    /// Roots whose folder was missing at start, or was removed or unmounted
    /// later, which makes the kernel drop their watch.
    unwatched: Arc<Mutex<BTreeSet<usize>>>,
}

impl WatcherHandle {
    /// Watch the unwatched roots whose folder is there again. An empty folder
    /// is left alone: an unmounted mount point is an empty folder, and a
    /// watch on it would not see the file system mounted over it later.
    pub fn rewatch(&mut self) {
        let lost: Vec<usize> = self.unwatched.lock().unwrap().iter().copied().collect();
        for index in lost {
            let Some((_, path)) = self.roots.iter().find(|(i, _)| *i == index) else {
                continue;
            };
            let has_entries = std::fs::read_dir(path).is_ok_and(|mut d| d.next().is_some());
            if !has_entries {
                continue;
            }
            match self.debouncer.watch(path, notify::RecursiveMode::Recursive) {
                Ok(()) => {
                    self.unwatched.lock().unwrap().remove(&index);
                    tracing::info!(root = %path.display(), "watching for local changes again");
                }
                Err(e) => {
                    tracing::warn!(
                        root = %path.display(),
                        error = %e,
                        "cannot watch the sync root again"
                    );
                }
            }
        }
    }
}

/// The changes one debounced event stands for.
fn changes_for(event: &notify::Event, roots: &[(usize, PathBuf)]) -> Vec<LocalChange> {
    if event.need_rescan() {
        // Lost events: rescan the roots named by the event, all without one.
        let hit: Vec<usize> = event
            .paths
            .iter()
            .filter_map(|p| find_root_for_path(p, roots))
            .collect();
        tracing::warn!(roots = ?hit, "local watcher lost events, running a full sync");
        return roots
            .iter()
            .filter(|(i, _)| hit.is_empty() || hit.contains(i))
            .map(|(root_index, path)| LocalChange {
                root_index: *root_index,
                path: path.clone(),
                rescan: true,
            })
            .collect();
    }
    if let Some(root_index) = removed_root(event, roots) {
        // Only a full sync of the root trips the vanished-root guard.
        tracing::warn!(
            root_index,
            "sync root folder removed or unmounted, running a full sync"
        );
        return roots
            .iter()
            .filter(|(i, _)| *i == root_index)
            .map(|(i, path)| LocalChange {
                root_index: *i,
                path: path.clone(),
                rescan: true,
            })
            .collect();
    }
    if !is_change(&event.kind) {
        return Vec::new();
    }
    // A rename carries both the old and the new path.
    event
        .paths
        .iter()
        .filter_map(|path| {
            find_root_for_path(path, roots).map(|root_index| LocalChange {
                root_index,
                path: path.clone(),
                rescan: false,
            })
        })
        .collect()
}

/// The root whose own folder an event removes. notify 9 reports an
/// unmount as `Remove(Other)` with info "unmount" for each watch, and the
/// debouncer keeps only the event of the root; a deleted root folder gives
/// `Remove(Folder)`. Either way the watch of that root is gone.
fn removed_root(event: &notify::Event, roots: &[(usize, PathBuf)]) -> Option<usize> {
    if !matches!(event.kind, EventKind::Remove(_)) {
        return None;
    }
    roots
        .iter()
        .find(|(_, root_path)| event.paths.iter().any(|p| p == root_path))
        .map(|(index, _)| *index)
}

/// Find which sync root a given path belongs to.
fn find_root_for_path(path: &Path, roots: &[(usize, PathBuf)]) -> Option<usize> {
    roots
        .iter()
        .find(|(_, root_path)| path.starts_with(root_path))
        .map(|(index, _)| *index)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_are_not_changes() {
        use notify::event::{
            AccessKind, AccessMode, CreateKind, DataChange, MetadataKind, ModifyKind, RemoveKind,
            RenameMode,
        };
        // Reading a file or listing a folder.
        assert!(!is_change(&EventKind::Access(AccessKind::Open(
            AccessMode::Any
        ))));
        assert!(!is_change(&EventKind::Access(AccessKind::Close(
            AccessMode::Read
        ))));
        assert!(!is_change(&EventKind::Access(AccessKind::Read)));
        assert!(!is_change(&EventKind::Access(AccessKind::Any)));
        // Changes.
        assert!(is_change(&EventKind::Access(AccessKind::Close(
            AccessMode::Write
        ))));
        assert!(is_change(&EventKind::Create(CreateKind::File)));
        assert!(is_change(&EventKind::Modify(ModifyKind::Data(
            DataChange::Any
        ))));
        assert!(is_change(&EventKind::Modify(ModifyKind::Metadata(
            MetadataKind::Any
        ))));
        assert!(is_change(&EventKind::Modify(ModifyKind::Name(
            RenameMode::Both
        ))));
        assert!(is_change(&EventKind::Remove(RemoveKind::Folder)));
        assert!(is_change(&EventKind::Any));
        assert!(is_change(&EventKind::Other));
    }

    #[test]
    fn lost_events_ask_for_a_rescan_of_every_root() {
        let roots = vec![(0, PathBuf::from("/a")), (1, PathBuf::from("/b"))];
        let event = notify::Event::new(EventKind::Other).set_flag(notify::event::Flag::Rescan);
        let got: Vec<(usize, PathBuf, bool)> = changes_for(&event, &roots)
            .into_iter()
            .map(|c| (c.root_index, c.path, c.rescan))
            .collect();
        assert_eq!(
            got,
            [
                (0, PathBuf::from("/a"), true),
                (1, PathBuf::from("/b"), true)
            ]
        );

        // A rescan for a path inside one root concerns that root only.
        let event = notify::Event::new(EventKind::Other)
            .set_flag(notify::event::Flag::Rescan)
            .add_path(PathBuf::from("/b/x"));
        let got: Vec<usize> = changes_for(&event, &roots)
            .into_iter()
            .map(|c| c.root_index)
            .collect();
        assert_eq!(got, [1]);

        // A rename gives both paths.
        let event = notify::Event::new(EventKind::Modify(notify::event::ModifyKind::Name(
            notify::event::RenameMode::Both,
        )))
        .add_path(PathBuf::from("/a/x"))
        .add_path(PathBuf::from("/a/y"));
        let got: Vec<(PathBuf, bool)> = changes_for(&event, &roots)
            .into_iter()
            .map(|c| (c.path, c.rescan))
            .collect();
        assert_eq!(
            got,
            [
                (PathBuf::from("/a/x"), false),
                (PathBuf::from("/a/y"), false)
            ]
        );
    }

    #[test]
    fn removed_root_asks_for_a_rescan_of_that_root() {
        use notify::event::RemoveKind;
        let roots = vec![(0, PathBuf::from("/a")), (1, PathBuf::from("/b"))];
        // notify 9 reports an unmount as Remove(Other) with info "unmount".
        let unmount = notify::Event::new(EventKind::Remove(RemoveKind::Other))
            .set_info("unmount")
            .add_path(PathBuf::from("/b"));
        let deleted =
            notify::Event::new(EventKind::Remove(RemoveKind::Folder)).add_path(PathBuf::from("/b"));
        for event in [unmount, deleted] {
            let got: Vec<(usize, PathBuf, bool)> = changes_for(&event, &roots)
                .into_iter()
                .map(|c| (c.root_index, c.path, c.rescan))
                .collect();
            assert_eq!(got, [(1, PathBuf::from("/b"), true)], "{event:?}");
            assert_eq!(removed_root(&event, &roots), Some(1));
        }
        // A folder removed inside a root is an ordinary change.
        let inside = notify::Event::new(EventKind::Remove(RemoveKind::Folder))
            .add_path(PathBuf::from("/b/x"));
        let got: Vec<bool> = changes_for(&inside, &roots)
            .into_iter()
            .map(|c| c.rescan)
            .collect();
        assert_eq!(got, [false]);
        assert_eq!(removed_root(&inside, &roots), None);
    }

    /// Wait for a change of `want`, skipping others.
    async fn wait_for(rx: &mut mpsc::UnboundedReceiver<LocalChange>, want: &Path) -> LocalChange {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let change = tokio::time::timeout_at(deadline, rx.recv())
                .await
                .unwrap_or_else(|_| panic!("no event for {}", want.display()))
                .unwrap();
            if change.path == want {
                return change;
            }
        }
    }

    #[tokio::test]
    async fn removed_root_is_rescanned_and_watched_again_once_back() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap().join("r");
        std::fs::create_dir(&root).unwrap();
        let (mut rx, mut handle) = start_local_watchers(&[(0, root.clone())], 100).unwrap();

        std::fs::remove_dir(&root).unwrap();
        assert!(wait_for(&mut rx, &root).await.rescan);

        // Back as an empty folder (an unmounted mount point): not watched.
        std::fs::create_dir(&root).unwrap();
        handle.rewatch();
        assert!(handle.unwatched.lock().unwrap().contains(&0));

        // Back with content: watched again.
        std::fs::write(root.join("a.txt"), b"a").unwrap();
        handle.rewatch();
        assert!(handle.unwatched.lock().unwrap().is_empty());
        let b = root.join("b.txt");
        std::fs::write(&b, b"b").unwrap();
        assert!(!wait_for(&mut rx, &b).await.rescan);
    }

    #[tokio::test]
    async fn root_missing_at_start_is_watched_once_it_is_there() {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path().canonicalize().unwrap();
        let (missing, good) = (dir.join("missing"), dir.join("good"));
        std::fs::create_dir(&good).unwrap();
        let roots = [(0, missing.clone()), (1, good.clone())];
        let (mut rx, mut handle) = start_local_watchers(&roots, 100).unwrap();

        let a = good.join("a.txt");
        std::fs::write(&a, b"a").unwrap();
        assert_eq!(wait_for(&mut rx, &a).await.root_index, 1);

        std::fs::create_dir(&missing).unwrap();
        std::fs::write(missing.join("b.txt"), b"b").unwrap();
        handle.rewatch();
        assert!(handle.unwatched.lock().unwrap().is_empty());
        let c = missing.join("c.txt");
        std::fs::write(&c, b"c").unwrap();
        let change = wait_for(&mut rx, &c).await;
        assert_eq!((change.root_index, change.rescan), (0, false));
    }

    /// A folder that is there but cannot be watched is no missing one.
    #[tokio::test]
    async fn root_that_cannot_be_watched_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        std::fs::write(&file, b"x").unwrap();
        assert!(start_local_watchers(&[(0, file.join("root"))], 100).is_err());
    }

    #[tokio::test]
    async fn reading_fires_no_event_writing_does() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let read = root.join("read.txt");
        let written = root.join("written.txt");
        std::fs::write(&read, b"hello").unwrap();
        std::fs::create_dir(root.join("sub")).unwrap();

        let (mut rx, _handle) = start_local_watchers(&[(0, root.clone())], 100).unwrap();

        // Plain reads: open, read and close a file, list folders. Then a
        // write, whose event arrives in the same or a later batch.
        assert_eq!(std::fs::read(&read).unwrap(), b"hello");
        let _ = std::fs::read_dir(&root).unwrap().count();
        let _ = std::fs::read_dir(root.join("sub")).unwrap().count();
        std::fs::write(&written, b"new").unwrap();

        let mut seen = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        while !seen.contains(&written) {
            let change = tokio::time::timeout_at(deadline, rx.recv())
                .await
                .expect("no event for the write")
                .unwrap();
            assert_eq!(change.root_index, 0);
            assert!(!change.rescan);
            seen.push(change.path);
        }
        while let Ok(change) = rx.try_recv() {
            seen.push(change.path);
        }
        assert!(seen.iter().all(|p| p == &written), "a read fired: {seen:?}");
    }
}
