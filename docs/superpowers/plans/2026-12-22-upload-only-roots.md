# Upload-only Sync Roots Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A per-root `direction = "upload"` setting that makes the local folder the only source of truth: nothing on Box causes a local write, and Box changes are undone.

**Architecture:** The direction travels from `SyncRoot` into the reconciler, which picks actions from an upload-only table. Every safety rule (no local write, empty-root wait, overlap, trash of skipped Box items) is a small pure function with unit tests; the engine in `src/sync/mod.rs` calls them. The filter-file key of upload-only roots also covers the direction and the `config.toml` rules.

**Tech Stack:** Rust 2024, tokio, sqlx (SQLite), reqwest; tests are `#[cfg(test)]` modules next to the code (no HTTP mock; keep new logic pure and testable).

**Spec:** `docs/superpowers/specs/2026-12-22-upload-only-roots-design.md`

## Global Constraints

- Config key: `direction`, values `"both"` (default when missing) and `"upload"`; any other value is a config error naming the root.
- `remote_trash_path` together with `direction = "upload"` is a config error.
- Two-way roots behave exactly as today, including their filter keys (`rules_key` output unchanged for them).
- For an upload-only root the only local writes are boxyncd's control files (filter file template, filter report, local alert file).
- The existing `BoxClient::delete_folder` stays non-recursive; recursive trash is a new method.
- Build and test with at most 4 cores: `CARGO_BUILD_JOBS=4 cargo test -- --test-threads=4`.
- Before each commit: `cargo fmt`, `cargo clippy -- -D warnings` (zero warnings).
- User-visible text (CHANGES.md, docs) follows the house writing style; CHANGES.md entries under `## [Unreleased]` / `### New`.

## Review Focus

1. Local folder missing or empty on the first sync of an upload-only root (unmounted share): nothing on Box is trashed, the root waits and logs. Test: Task 3 `guard_upload_empty_never_synced_waits`.
2. Two roots whose Box folders overlap (same, parent, child), one of them upload-only: the upload-only root does not sync. Test: Task 7 `overlap_*`.
3. A Box web link: it is never downloaded; it is trashed inside the rules, and outside the rules only in a root with a filter file. Test: Task 5 `trash_actions_include_web_links`.
4. Admin edits `config.toml` rules of a confirmed upload-only root and restarts without touching the filter file: a new report with a new key appears and the root waits. Test: Task 6 `report_current_requires_same_key`.
5. A reconciler bug returns `Download` for an upload-only root: the action is refused before it touches the disk. Test: Task 3 `refuses_local_write_table`.

---

### Task 1: Config — `direction` per root

**Files:**
- Modify: `src/config.rs` (`SyncRoot` at ~126, `validate` at ~151, tests at ~437)
- Modify: `config/boxyncd.example.toml` (commented example line)

**Interfaces:**
- Produces: `pub enum Direction { Both, Upload }` in `src/config.rs`, `#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]`, `#[serde(rename_all = "lowercase")]`, `Both` is `#[default]`. Field `pub direction: Direction` on `SyncRoot` with `#[serde(default)]`. `impl SyncRoot { pub fn is_upload_only(&self) -> bool }`.

- [ ] **Step 1: Write the failing tests** in `src/config.rs` tests:
  - `direction_defaults_to_both`: a `[[sync]]` block without `direction` parses to `Direction::Both`.
  - `direction_upload_parses`: `direction = "upload"` parses to `Direction::Upload`, `is_upload_only()` is true.
  - `direction_unknown_value_is_error`: `direction = "down"` fails to load; the error text contains `direction`, `down` and the root's `local_path`.
  - `upload_with_remote_trash_path_is_error`: `direction = "upload"` plus `remote_trash_path = ".trash"` fails `validate()`; the error contains the root's `local_path` and `remote_trash_path`.
- [ ] **Step 2: Run** `CARGO_BUILD_JOBS=4 cargo test --lib config::tests::direction -- --test-threads=4` and `... config::tests::upload_with`. Expected: FAIL (no `Direction`).
- [ ] **Step 3: Implement** the enum, the field and the check in `validate()`. To name the root in the error, deserialize the field as `Option<String>` (`direction_raw`, `#[serde(rename = "direction")]`) and turn it into `Direction` in `validate()`, which bails with `sync root <local_path>: direction must be "both" or "upload", not "<value>"`; `SyncRoot::direction()` then returns the parsed value (so read `root.direction()` wherever later tasks say `root.direction`). Every place that builds a `SyncRoot` literal (tests, `src/sync/mod.rs` test helpers) gets `direction: Direction::Both` — let the compiler list them.
- [ ] **Step 4: Run** the four tests and the whole suite. Expected: PASS.
- [ ] **Step 5: Commit** `feat(config): direction per sync root`.

### Task 2: Reconciler — upload-only table

**Files:**
- Modify: `src/sync/reconciler.rs` (`SyncAction` ~74, `reconcile` ~121, `reconcile_entry` ~280, `reconcile_three_way` ~393, tests ~441)
- Modify: callers `src/sync/mod.rs` (~179, ~313, ~1413, ~1507, the `DeleteRemote` match arms ~840 and ~2265), `src/main.rs` (~1139)

**Interfaces:**
- Consumes: `Direction` (Task 1).
- Produces:
  - `SyncAction::DeleteRemote { relative_path: String, box_id: String, etag: Option<String>, is_dir: bool }` (new field `relative_path`, set in both directions).
  - `pub fn reconcile(local_tree: &[LocalEntry], remote_tree: &[RemoteEntry], db_entries: &[SyncEntry], direction: Direction) -> Vec<SyncAction>`
  - `pub fn reconcile_entry(path: &str, local: Option<&LocalEntry>, remote: Option<&RemoteEntry>, db: Option<&SyncEntry>, direction: Direction) -> Option<SyncAction>`
  - All four callers pass `root.direction`.

- [ ] **Step 1: Write the failing tests**, one per row of the spec table, named `upload_<case>`, each calling `reconcile_entry(..., Direction::Upload)` with the existing `local_file` / `remote_file` / `db_entry` helpers and asserting the exact variant:
  - `upload_box_changed_reuploads` → `UploadVersion`
  - `upload_both_changed_reuploads` → `UploadVersion`
  - `upload_local_changed_uploads` → `UploadVersion`
  - `upload_new_both_same_records` → `RecordSynced`
  - `upload_new_both_differ_reuploads` → `UploadVersion`
  - `upload_type_mismatch_no_db_trashes` (local dir, remote file) → `DeleteRemote { relative_path: "a", is_dir: false, .. }`
  - `upload_type_mismatch_with_db_trashes` (local file, remote dir, db file) → `DeleteRemote { is_dir: true, .. }`
  - `upload_local_only_uploads` → `Upload`; dir → `CreateRemoteDir`
  - `upload_box_only_trashes` (file) → `DeleteRemote`; dir → `DeleteRemote { is_dir: true }`
  - `upload_deleted_on_box_reuploads` (L unchanged vs D) → `Upload`; dir → `CreateRemoteDir`
  - `upload_deleted_on_box_local_changed_reuploads` (L changed vs D) → `Upload`
  - `upload_deleted_locally_box_changed_trashes` → `DeleteRemote`
  - `upload_mismatch_defers_children` (via `reconcile`): local dir `a` with file `a/x`, Box file `a`, no DB → `DeleteRemote` for `a` comes before `Upload` of `a/x` in the returned order (children of a mismatch path are queued like re-uploads).
  - `upload_db_only_removes_entry` → `RemoveDbEntry`
  - `upload_never_returns_local_write`: for every combination of (local: none/file/dir) × (remote: none/file/dir) × (db: none/same/changed), the result is never `Download`, `DeleteLocal`, `CreateLocalDir` or `Conflict`.
  - `both_direction_unchanged`: the existing tests pass `Direction::Both` and keep their assertions.
- [ ] **Step 2: Run** `CARGO_BUILD_JOBS=4 cargo test --lib reconciler::tests -- --test-threads=4`. Expected: FAIL (signature).
- [ ] **Step 3: Implement.** `reconcile_entry` dispatches on `direction`; the upload branch is a separate `fn reconcile_entry_upload(...) -> Option<SyncAction>`. `reconcile` passes the direction through; its ordering (deletes deepest first, re-uploads after deletes) is unchanged — in upload mode an `Upload` of a path with a DB entry is also queued as a re-upload. `dry-run` (`src/main.rs` ~1139) prints `relative_path` for `del-remote`. `action_path` (`src/sync/mod.rs` ~2260) returns `Some(relative_path)` for `DeleteRemote`, so a failed Box delete is recorded per path; test `action_path_delete_remote`. In upload mode, paths below a type-mismatch `DeleteRemote` are queued after the deletes, like `deleted_on_box` / `in_folder_of`.
- [ ] **Step 4: Run** the reconciler tests and the whole suite. Expected: PASS.
- [ ] **Step 5: Commit** `feat(sync): upload-only reconcile table`.

### Task 3: Guards — no local write, empty root, timestamps, resume

**Files:**
- Modify: `src/sync/reconciler.rs` (`RootGuard`, `evaluate_root_guard` ~26, tests)
- Modify: `src/sync/mod.rs` (`sync_root` ~224-282, `fixup_timestamps` ~345-430, `execute_action` ~695, `targeted_guard` ~1342, `resume_root_from_box`)

**Interfaces:**
- Consumes: `Direction`, `SyncAction` (Tasks 1-2).
- Produces:
  - `RootGuard::Wait(String)` (new variant).
  - `pub fn evaluate_root_guard(db_count: u64, already_suspended: bool, has_content: bool, direction: Direction) -> RootGuard`
  - `pub fn refuses_local_write(direction: Direction, action: &SyncAction) -> bool` in `reconciler.rs`.

- [ ] **Step 1: Write the failing tests** in `reconciler.rs`:
  - `guard_upload_empty_never_synced_waits`: `(0, false, false, Upload)` → `Wait(_)`.
  - `guard_upload_empty_synced_suspends`: `(5, false, false, Upload)` → `Suspend(_)`.
  - `guard_upload_content_ok`: `(0, false, true, Upload)` → `Ok`.
  - `guard_both_unchanged`: `(0, false, false, Both)` → `Ok`; `(5, false, false, Both)` → `Suspend(_)`.
  - `refuses_local_write_table`: true for `Download`, `DeleteLocal`, `CreateLocalDir`, `Conflict` with `Upload`; false for every other variant with `Upload`; false for all variants with `Both`.
- [ ] **Step 2: Run** `CARGO_BUILD_JOBS=4 cargo test --lib reconciler::tests::guard -- --test-threads=4` and `...::refuses_local_write`. Expected: FAIL.
- [ ] **Step 3: Implement** the two functions, then wire them in `mod.rs`:
  - `sync_root` and `targeted_guard` pass `root.direction`; on `Wait(reason)` they log `tracing::error!` with root and reason and return without suspending, without alert files, without syncing.
  - `sync_root` skips `create_dir_all(base_path)` for upload-only roots.
  - `execute_action` first checks `refuses_local_write`; if true it logs `tracing::error!(root, path, action = ..., "refused: upload-only root never writes locally")` and returns `Ok(SyncOutcome::default())`.
  - `fixup_timestamps`: for upload-only roots skip only the branch that sets the local mtime from Box (~394-413); the Box-side branch still runs.
  - `execute_action` → `RecordSynced` (~1035-1060): for upload-only roots never call `downloader::set_file_mtime` on the local file; set the Box time from the local file instead (as the Box-side branch of `fixup_timestamps` does).
  - Audit: `rg -n "set_file_mtime|fs::write|create_dir|remove_file|remove_dir|rename" src/sync` and list in the commit message every hit reachable for an upload-only root and why it is allowed (control files only) or now skipped.
  - `resume_root_from_box` (and `run_resume` in `src/main.rs` ~1077) refuses upload-only roots with the message `root <path> is upload-only; use resume without --from-box` and exit code 1.
- [ ] **Step 4: Write engine tests** in `src/sync/mod.rs` tests, next to the existing engine tests (~2628, ~3484; no HTTP needed because the refused paths never reach Box):
  - `upload_root_execute_actions_refuses_download`: `execute_actions` with a `Download` and a `CreateLocalDir` for an upload-only root on a temp dir → the temp dir holds no new entry.
  - `upload_root_single_action_refuses_download`: same through `execute_single_action`.
  - `upload_root_targeted_guard_waits_when_empty`: empty temp dir, `db_count == 0` → `targeted_guard` returns false, the root is not suspended, no alert file exists.
  - `upload_root_sync_root_does_not_create_local_path`: `local_path` does not exist → after `sync_root` it still does not exist.
- [ ] **Step 5: Run** the new tests and the whole suite. Expected: PASS.
- [ ] **Step 6: Commit** `feat(sync): upload-only roots never write locally`.

### Task 4: Box API — recursive trash, web-link trash, folder path

**Files:**
- Modify: `src/box_api/folders.rs` (~77 `get_folder_info`, after ~111)
- Modify: `src/box_api/types.rs` (`BoxFolder` ~89)
- Create: `src/box_api/web_links.rs` (register in `src/box_api/mod.rs`)

**Interfaces:**
- Produces:
  - `pub async fn delete_folder_recursive(&self, folder_id: &str) -> Result<()>` — `DELETE /folders/{id}?recursive=true`, same `delete_outcome` handling as `delete_folder`.
  - `pub async fn delete_web_link(&self, web_link_id: &str) -> Result<()>` — `DELETE /web_links/{id}`.
  - `BoxFolder.path_collection: Option<PathCollection>`, `pub struct PathCollection { pub entries: Vec<FolderMini> }`; `get_folder_info` requests the `path_collection` field.
  - `impl BoxFolder { pub fn ancestor_ids(&self) -> Vec<String> }` — ids from `path_collection` in order, then `self.id`.

- [ ] **Step 1: Write the failing test** `folder_ancestor_ids_from_json` in `types.rs`: parse `{"id":"3","name":"c","path_collection":{"total_count":2,"entries":[{"type":"folder","id":"0","name":"All Files"},{"type":"folder","id":"1","name":"a"}]}}` and assert `ancestor_ids() == ["0","1","3"]`; a folder JSON without `path_collection` gives `["3"]`.
- [ ] **Step 2: Run** `CARGO_BUILD_JOBS=4 cargo test --lib box_api -- --test-threads=4`. Expected: FAIL.
- [ ] **Step 3: Implement** the types and the three methods. The doc comment of `delete_folder` stays; `delete_folder_recursive`'s says it is only for upload-only roots.
- [ ] **Step 4: Run** the test and the whole suite. Expected: PASS.
- [ ] **Step 5: Commit** `feat(box_api): recursive folder trash, web-link trash, folder path`.

### Task 5: Trash Box items outside the rules and web links

**Files:**
- Modify: `src/sync/mod.rs` (`RemoteListing` ~2469, `list_remote_folder` ~2479, `walk_remote_tree` ~444, `dry_run` ~140-190, `sync_root` steps 1-4, `execute_action`, `action_path` ~2260)
- Modify: `src/sync/reconciler.rs` (new action, new pure fn, tests)

**Interfaces:**
- Consumes: Task 2 (`reconcile`), Task 4 (`delete_folder_recursive`, `delete_web_link`).
- Produces:
  - `pub enum RemoteKind { File, Folder, WebLink }` and `pub struct SkippedRemote { pub relative_path: String, pub box_id: String, pub kind: RemoteKind, pub size: u64, pub outside_rules: bool }` in `reconciler.rs`.
  - `SyncAction::TrashRemote { relative_path: String, box_id: String, kind: RemoteKind }` — executed with `delete_file` / `delete_folder_recursive` / `delete_web_link`; then DB rows at or below `relative_path` are removed.
  - `walk_remote_tree(&self, folder_id: &str, prefix: &str, filter: &PathFilter, collect_skipped: bool) -> Result<(Vec<RemoteEntry>, UnsyncedDirs, Vec<SkippedRemote>)>`. With `collect_skipped`, items the filter skips are returned as `SkippedRemote { outside_rules: true }` and skipped folders are walked into (their content also lands in the skipped list, for the report); web links inside the rules are returned with `outside_rules: false`. Without `collect_skipped` only web links inside the rules are returned (no walk into skipped folders). Without it, behaviour is as today and the list is empty.
  - `pub fn trash_actions(skipped: &[SkippedRemote], trash_outside_rules: bool, is_control: impl Fn(&str) -> bool) -> Vec<SyncAction>` — one `TrashRemote` per topmost skipped item (an item below a skipped folder in the list is covered by the folder); paths for which `is_control` or `is_alert_path` is true are never trashed; with `trash_outside_rules == false` only items with `outside_rules == false` (web links inside the rules) are returned.
  - `refuses_local_write` (Task 3) returns false for `TrashRemote`.

- [ ] **Step 1: Write the failing tests** in `reconciler.rs`:
  - `trash_actions_topmost_only`: skipped `old` (Folder), `old/a.exe` (File), `x.lnk` (File) → exactly two actions, for `old` (Folder) and `x.lnk`.
  - `trash_actions_skip_alert_and_control`: `00-BOXYNCD-ALERT.txt` and a path `is_control` accepts → no action.
  - `trash_actions_include_web_links`: a `WebLink` inside the rules is trashed with `trash_outside_rules` true and false.
  - `trash_actions_no_filter_file_leaves_outside`: `trash_outside_rules == false` → files, folders and a web link with `outside_rules: true` produce no action; a web link with `outside_rules: false` is trashed.
  - `trash_actions_before_deletes` (via the helper below): the `TrashRemote` actions come before the `DeleteRemote` actions of the same pass.
  - `pass_through_folder_not_trashed`: with rules `["EXC **","INC a/b"]`, the remote verdict of folder `a` is `PassThrough`, so the walk does not report it as skipped (test on `PathFilter::verdict` plus `trash_actions` input built from it).
- [ ] **Step 2: Run** `CARGO_BUILD_JOBS=4 cargo test --lib reconciler::tests::trash_actions -- --test-threads=4`. Expected: FAIL.
- [ ] **Step 3: Implement.** Factor walk, prune, reconcile and trash into one helper `async fn plan_root_actions(&self, root_index: i64, local_filter: &PathFilter, remote_filter: &PathFilter, db_entries: &[SyncEntry]) -> Result<(Vec<SyncAction>, Vec<LocalEntry>, Vec<RemoteEntry>)>`, used by both `sync_root` and `dry_run` (`src/sync/mod.rs` ~140-190). For upload-only roots it walks with `collect_skipped = root.filter_file.is_some()` and puts `trash_actions(&skipped, root.filter_file.is_some(), |p| remote_filter.is_control_file(p))` before the `DeleteRemote` actions of `reconcile` (so a folder holding skipped items is empty when its delete runs). Two-way roots get no trash actions. `dry-run` lists `TrashRemote` as `del-remote <path>`; `action_path` returns its `relative_path`.
- [ ] **Step 4: Run** the new tests and the whole suite. Expected: PASS.
- [ ] **Step 5: Commit** `feat(sync): upload-only roots trash Box items outside the rules`.

### Task 6: Filter key, report and texts for upload-only roots

**Files:**
- Modify: `src/sync/filter.rs` (`rules_key` ~133, `HEADER` ~151, `template_text`, `confirmed_file_text`, tests)
- Modify: `src/sync/filter_flow.rs` (early return ~249, key ~264, `report_data` ~395-420, `record_report` ~349, test helper ~551)
- Modify: `src/sync/filter_report.rs` (`ReportData`, `classify`, `render`)
- Modify: `src/sync/mod.rs` (`root_filter` ~129)

**Interfaces:**
- Consumes: Task 1, Task 5 (`SkippedRemote`, walk with `collect_skipped`).
- Produces:
  - `pub fn root_rules_key(root: &SyncRoot, rules: &FilterRules) -> String` in `filter.rs`: for `Direction::Both` returns `rules_key(&root.local_path, rules)` unchanged; for `Upload` hashes `b"rules-v2\n"`, `local_path`, `"direction=upload\n"`, the normalized `config.toml` rules of the root, and the normalized filter rules. All three key call sites use it.
  - `pub fn report_is_current(stored_sha: Option<&str>, file_sha: &str, report_exists: bool, reported_key: Option<&str>, current_key: &str) -> bool` in `filter_flow.rs`: true only when the stored sha equals the file sha, the report exists and the reported key equals `current_key`; the early return in `process_filter_file` uses it (parse first, then compute `current_key`). A report built without Box data stores no sha (`record_report` takes `source_sha256: Option<&str>`), so it is never current.
  - `template_text(local_path: &Path, direction: Direction) -> String` and `confirmed_file_text(local_path: &Path, rules: &FilterRules, key: &str, direction: Direction) -> String`; for `Upload` the header's last paragraph reads: "Paths these lines leave out are moved to the Box trash. Files in this folder are never changed or deleted because of this file."; for `Both` the text is as today.
  - `classify` gains `direction: Direction` and `skipped: &[SkippedRemote]`. In upload mode: Box-only files and (with a filter file) skipped items count as trash; Box-changed, differing and deleted-on-Box files count as upload; the download and local-delete buckets stay 0. `ReportData` gains `trash: Counts` and `trash_by_top: BTreeMap<String, Counts>` (per top folder, like the other per-folder counts). The existing `box_reachable` field is reused. For an upload-only root with `box_reachable == false` the report prints that Box could not be reached and that the key follows once it can, and prints no key; `record_report` stores no `source_sha256` and no key in that case.

- [ ] **Step 1: Write the failing tests:**
  - `root_rules_key_both_equals_rules_key` (filter.rs).
  - `root_rules_key_upload_changes_with_config_rules`: same filter rules, config rules `["EXC **","INC DAK"]` vs `["EXC **","INC DASY"]` → different keys; `Both` vs `Upload` with the same rules → different keys.
  - `template_upload_text`: `template_text(p, Upload)` contains "moved to the Box trash" and not "Nothing is ever deleted"; `Both` contains "Nothing is ever deleted".
  - `report_is_current_requires_same_key` (filter_flow.rs): same sha, report exists, `reported_key` `"aaaa"`, `current_key` `"bbbb"` → false; equal keys → true; stored sha `None` → false.
  - `classify_upload_has_no_download_or_local_delete` (filter_report.rs): upload mode with a Box-only file, a Box-changed file and a deleted-on-Box file → download and local-delete counts 0, trash 1, upload 2.
  - `render_upload_trash_counts` (filter_report.rs): `trash` and `trash_by_top` render a line per top folder naming the Box trash with count and `human_bytes` size; `box_reachable: false` for an upload root renders no `CNF` key.
  - `config_rules_change_writes_new_report` (filter_flow.rs, with the test helper ~551): a confirmed upload root; change its config rules; run `process_filter_file` without touching the filter file → a new report with a different key exists and the root is `Waiting`.
- [ ] **Step 2: Run** `CARGO_BUILD_JOBS=4 cargo test --lib sync::filter -- --test-threads=4`. Expected: FAIL.
- [ ] **Step 3: Implement.** `report_data` uses the walk with `collect_skipped` for upload roots and passes the skipped list to `classify`.
- [ ] **Step 4: Run** the new tests and the whole suite. Expected: PASS.
- [ ] **Step 5: Commit** `feat(filter): key, report and texts for upload-only roots`.

### Task 7: Overlap check on Box

**Files:**
- Modify: `src/sync/reconciler.rs` (pure fn + tests)
- Modify: `src/sync/mod.rs` (engine field, check before a root syncs, `sync_root`, `targeted_guard`)

**Interfaces:**
- Consumes: Task 4 (`get_folder_info`, `ancestor_ids`).
- Produces:
  - `pub fn overlap_conflicts(roots: &[(usize, bool, Vec<String>)]) -> Vec<(usize, usize)>` — input per root: index, `is_upload_only`, `ancestor_ids` (last element is the root's own folder id). Returns pairs `(upload_root, other_root)` where the two folder ids are equal or one is in the other's ancestor list, and at least one of the two is upload-only (the upload-only one first).
  - Engine field `overlap_ok: std::sync::Mutex<HashMap<i64, bool>>`. Before an upload-only root syncs (`sync_root`, `targeted_guard`), the engine runs the check once for all roots if this root has no entry; on a Box error it records nothing and the root does not sync this pass (log warn). A root in a conflict is recorded `false` and logs `tracing::error!` naming both `local_path`s and their Box folder ids on every pass; it never syncs until the config changes.

- [ ] **Step 1: Write the failing tests:**
  - `overlap_same_folder`: `[(0,true,["0","5"]),(1,false,["0","5"])]` → `[(0,1)]`.
  - `overlap_upload_contains_other`: `[(0,true,["0","5"]),(1,false,["0","5","7"])]` → `[(0,1)]`.
  - `overlap_upload_inside_other`: `[(0,true,["0","5","7"]),(1,false,["0","5"])]` → `[(0,1)]`.
  - `overlap_siblings_ok`: `[(0,true,["0","5"]),(1,false,["0","6"])]` → `[]`.
  - `overlap_two_way_only_ignored`: two nested two-way roots → `[]`.
- [ ] **Step 2: Run** `CARGO_BUILD_JOBS=4 cargo test --lib reconciler::tests::overlap -- --test-threads=4`. Expected: FAIL.
- [ ] **Step 3: Implement** the pure fn and the engine wiring.
- [ ] **Step 4: Run** the new tests and the whole suite. Expected: PASS.
- [ ] **Step 5: Commit** `feat(sync): refuse upload-only roots that overlap on Box`.

### Task 8: Docs and changelog

**Files:**
- Modify: `docs/manual.md` (config keys: `direction`; `resume --from-box` note), `docs/src/guide/configuration.md` (new section "Upload-only roots" after "Filter file": table of what happens to Box changes, the empty-root wait, the overlap rule, the confirmation of config-rule changes, renames on Box cost a re-upload, Viewer role recommended, a root without filter file leaves Box paths outside the rules alone), `docs/src/guide/usage.md` (filter-file section: upload-only text), `config/boxyncd.example.toml`, `CHANGES.md`.

- [ ] **Step 1: Write** the docs (load the `repo-infra:writing-style` skill first) and one CHANGES.md entry under `## [Unreleased]` / `### New`, e.g.: "New `direction = \"upload\"` per `[[sync]]` root: the local folder is the master, boxyncd never writes to it because of Box, and changes made on Box are undone (edited files are uploaded again, deleted ones restored, added ones moved to the Box trash)."
- [ ] **Step 2: Run** `make man` and `mdbook build docs` (if installed). Expected: no errors; `man/boxyncd.1` regenerated.
- [ ] **Step 3: Run** `cargo fmt && cargo clippy -- -D warnings && CARGO_BUILD_JOBS=4 cargo test -- --test-threads=4`. Expected: all green.
- [ ] **Step 4: Commit** `docs: upload-only roots`.
