# Upload-only sync roots — design

Date: 2026-12-22
Status: draft, for review
Branch: feat/upload-only-roots

## Why

boxyncd runs as root on the file server and syncs both ways. A Box user who may
only read a share on the file server can still change, add or delete files
there by changing them on Box, because boxyncd writes those changes as root.
First case: a file server that will publish parts of a share to a Box user who
may only read them.

The local folder must be the master. Box shows what the local side has, and
boxyncd undoes any change made on Box.

## Goals

- A per-root setting that makes the local folder the only source of truth.
- Nothing on Box can cause a local write in such a root: no download, no local
  delete, no local folder, no conflict copy, no local time stamp change.
- Box converges to the local selection: changes made on Box are undone on the
  next pass over the root.
- Two-way roots behave exactly as today.

## Non-goals

- A download-only mode (`direction = "download"`). The key leaves room for it.
- Enforcing Box permissions. Giving the Box user the Viewer role is a separate,
  manual step and stays recommended.
- Keeping old copies of what boxyncd removes on Box beyond the Box trash.

## Anti-goals

- Any code path that writes into a user file of an upload-only root because of
  something on Box. A bug in the decision logic must not reach the disk.
- An upload-only root that empties Box because the local folder is not mounted.

## Decisions (user, 2026-12-22)

1. Per-root mode in `config.toml`.
2. Box changes are undone ("mirror"), not ignored.
3. Approach A (below): the reconciler decides by mode, plus a guard where
   actions run.
4. Box paths that the rules (`config.toml` `rules` and the filter file) leave
   out are moved to the Box trash too. Reason: the Box user is a Viewer and
   cannot clean up after narrowing the filter.

## Approaches

- **A. Mode switch in the reconciler, plus an execution guard (chosen).**
  `reconcile()` gets the root's direction and uses the upload-only table. The
  code that runs actions refuses any action that writes locally for an
  upload-only root. Plain cases, each unit-testable; a bug in the table is
  stopped by the guard.
- **B. Translate the two-way actions afterwards.** Less code, but the
  translation loses why an action was chosen: `Download` means both "new on
  Box" (must be trashed) and "changed on Box" (must be overwritten). Rejected.
- **C. Feed the reconciler the last known Box state.** Box-only files stay
  invisible, so nothing gets undone. Rejected.

## Configuration

```toml
[[sync]]
local_path = "/share/lib-software"
box_folder_id = "123456789"
direction = "upload"        # "both" (default) or "upload"
rules = ["EXC **", "INC DAK", "EXC Thumbs.db"]
filter_file = "boxyncd-filter.txt"
```

- `direction` is optional; missing means `"both"`. Any other value is a config
  error naming the root.
- `remote_trash_path` together with `direction = "upload"` is a config error:
  an upload-only root never deletes locally, so the setting would do nothing.
  (Builder's call so far: reject rather than ignore, so the admin notices.)
- Changing `direction` of an existing root keeps its DB entries; the next pass
  applies the new table. (Builder's call.)

## Behaviour of an upload-only root

Per path, with L = local now, R = Box now, D = state at last sync (DB):

| Case | Two-way (today) | Upload-only |
|---|---|---|
| L, R, D; only Box changed | Download | UploadVersion (local content back) |
| L, R, D; both changed, contents differ | Conflict | UploadVersion |
| L, R, D; only local changed | UploadVersion | UploadVersion |
| L, R, no D; same content / both folders | RecordSynced | RecordSynced |
| L, R, no D; different content | Conflict | UploadVersion |
| L, R, no D; one is a folder, the other a file | Conflict | DeleteRemote, then Upload / CreateRemoteDir |
| L only, no D | Upload / CreateRemoteDir | same |
| R only, no D (new on Box) | Download / CreateLocalDir | DeleteRemote (Box trash) |
| L, D, no R (deleted on Box) | DeleteLocal, or Upload if L changed | Upload / CreateRemoteDir |
| R, D, no L (deleted locally) | DeleteRemote, or Download if R changed | DeleteRemote |
| D only | RemoveDbEntry | RemoveDbEntry |

The ordering rules of `reconcile()` stay: deletes deepest first after the
other actions, re-uploads after the deletes.

**Paths outside the rules.** In an upload-only root, a Box path that the rules
leave out is moved to the Box trash, file or folder, with these exceptions:

- folders that only lead to selected paths (pass-through folders, as
  `prune_pass_through` already computes) stay;
- boxyncd's own files: the alert file (`00-BOXYNCD-ALERT.txt`) and anything
  else `is_alert_path` covers. The filter file and report never reach Box.

Today the Box walk skips such paths and only remembers which folders hold some
(`UnsyncedDirs`). In upload-only mode it must return the skipped entries, so
the reconciler can trash them. How that is passed is the builder's call.

**First sync of a new upload-only root.** Same table: files that exist only on
Box go to the Box trash. `dry-run` lists them as `del-remote` with their path
(today it prints the Box id; print the path for these).

## No local writes

For an upload-only root, the only local writes allowed are boxyncd's control
files (filter file template, filter report, local alert file).

- The action executor refuses `Download`, `DeleteLocal`, `CreateLocalDir`
  and `Conflict` for such a root: it logs an error naming the root and the
  path, does not run the action, and the pass continues with the other
  actions. A test proves the guard holds even if the reconciler returns such
  an action.
- `fixup_timestamps` (local mtime from Box) does not run for such a root.
- `resume --from-box` is refused for such a root with a message; plain
  `resume` works as today.
- Any other place that writes below `local_path` from Box data (builder to
  check: e.g. moves/renames detected from Box events) follows the same rule.

## Safety

- The vanished-root guard runs before the reconciler, unchanged. It matters
  more here: an unmounted share must suspend the root, never trash Box.
- A filter file that is not confirmed still syncs nothing, so nothing is
  trashed while the user edits it.
- The filter report gains, for upload-only roots, a count and size of what
  would be moved to the Box trash because the rules leave it out or it exists
  only on Box, listed per top folder like the other counts. The user sees it
  before confirming the key.
- The filter file template and the report for upload-only roots must not say
  "Nothing is ever deleted because of this file". They say that paths the
  rules leave out are moved to the Box trash, and the local files are never
  touched.

## Docs and changelog

- `docs/manual.md` (config keys), `docs/src/guide/configuration.md`,
  `docs/src/guide/usage.md` (filter-file section), example config.
- `CHANGES.md` under Unreleased / New.

## Left to the builder

- How the direction reaches `reconcile()` (parameter or root struct).
- How skipped Box entries are returned from the walk.
- Log wording, test layout, the exact report text.
