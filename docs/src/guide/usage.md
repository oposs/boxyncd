# Usage

## Commands

### Authenticate

```bash
boxyncd auth
```

Opens your browser for Box.com OAuth authentication. Release builds include
built-in Box app credentials, so this works out of the box — no developer app
setup required. Tokens are stored locally at `~/.local/share/boxyncd/tokens.json`.

### Start Sync Daemon

```bash
boxyncd start
```

Starts the sync daemon in the foreground. It will:

1. Run an initial full sync
2. Watch for local filesystem changes (inotify)
3. Watch for remote changes (Box event stream)
4. Run periodic full syncs at the configured interval

Use `-v` for debug output or `-vv` for trace output:

```bash
boxyncd -v start
```

### Check Status

```bash
boxyncd status
```

Shows a summary of tracked files, sync roots, errors, and last sync times. A root with a `filter_file` also gets a line `filter: ACTIVE (key 7f3a9c21, confirmed 2026-12-11 09:30:00)` or `filter: WAITING for confirmation in <path>`.

### Trigger Immediate Sync

```bash
boxyncd sync-now
```

Runs a single full sync cycle and exits. It processes the filter files of the roots first, so a filter that was confirmed while the daemon was stopped takes effect in this run.

### Dry Run

```bash
boxyncd dry-run
```

Validates your setup without making any changes. In the preview, `del-remote` lines name the path of the item that would be deleted or moved to the trash on Box:

- Parses and validates the config file
- Checks that each sync root's local directory exists and is writable (for an upload-only root: readable)
- Verifies the auth token can be loaded
- Tests Box API connectivity (calls `/users/me`)
- Checks access to each configured Box folder
- Previews what sync actions would be taken (walks both trees and runs the reconciler read-only)
- Prints a `skipped` line for each symbolic link in the place of a Box folder: a sync downloads nothing behind it
- For a root that syncs both ways, prints a `skipped` line for each symbolic link or special file in the place of a synced file or folder: a sync changes nothing for it on either side
- For a root that waits for a confirmation of its filter file, prints that it waits and the path of the report

Exits with code 0 if everything passes and there is nothing to sync (or only shows pending actions), or code 1 if any check fails.

### Manage Systemd Service

```bash
boxyncd service install      # Install, enable, and start the user service
boxyncd service uninstall    # Stop, disable, and remove the user service
boxyncd service status       # Show systemctl status
boxyncd service log          # Tail service logs (journalctl -f)
```

The `install` command generates a systemd unit file using the path of the current binary and writes it to `~/.config/systemd/user/boxyncd.service`. The unit gets one `RequiresMountsFor=` line per `[[sync]]` `local_path` in the config file, so the service starts only after those file systems are mounted; run `boxyncd service install` again after changing the sync roots. On illumos the SMF manifest depends on `svc:/system/filesystem/local:default`. If lingering is not enabled for your user account, it will print a warning with the command to enable it.

### Recovering a Suspended Sync Folder

If a sync root's local folder disappears or is emptied while boxyncd still
tracks files in it — for example the folder was deleted by mistake, or a
disk/mount point isn't available — boxyncd refuses to treat that as "delete
everything on Box". Instead it **suspends** that sync root:

- Syncing pauses for that root only; other configured roots keep syncing normally.
- A `00-BOXYNCD-ALERT.txt` breadcrumb is written to the Box folder and the
  alert goes to the log.
- `boxyncd status` shows the root as `SUSPENDED (vanished local folder)`.
- A local copy of the alert is written only into a folder that still holds
  files of its own. A folder that is empty or missing gets no local copy, and
  boxyncd never re-creates a missing folder: a folder created on an unmounted
  mount point blocks the later mount.

A folder that holds only symbolic links, special files such as sockets, or
items outside the rules counts as empty.

Once suspended, no further deletions are sent to Box. For a root that syncs both
ways, the two recovery commands below do not delete Box content. For an
[upload-only root](configuration.md#upload-only-roots), the sync after every
`resume` moves Box items inside the rules that do not exist locally to the Box
trash, for example files added on Box in the meantime. With a `filter_file` it
also moves the items that the rules leave out.

To recover, restore the folder and run one of:

```bash
boxyncd resume              # after fully restoring the folder locally
boxyncd resume --from-box   # re-download everything from Box instead
```

`boxyncd resume` is for when you've put every tracked file back locally
(e.g. restored from a backup or trash). It's refused if any tracked file is
still missing, and lists the first ten missing paths and the total. A tracked
path also counts as missing when it or a folder above it, below the local folder
of the root, is now a symbolic link, or when a folder has taken the place of
a file or a file the place of a folder. The command is also refused when a
tracked path cannot be read.

For an [upload-only root](configuration.md#upload-only-roots) `resume --from-box` is refused, because such a root never takes files from Box. A new upload-only root whose folder is empty or missing is not suspended: it waits.

`boxyncd resume --from-box` is for when the local copy is gone or incomplete
and you'd rather boxyncd re-download it from Box. It's refused if a file that
*is* present locally has been modified since the last sync, so you don't
accidentally overwrite local edits — resolve those first, then retry. A symbolic
link in the place of a file is replaced by the file from Box, and the file it
points to stays. When the link is broken or that file has other content, or when
a folder has taken the place of the file, the path counts as modified: remove it
first. Remove a link in the place of a folder first: boxyncd downloads nothing
behind it, and each full sync logs `nothing is downloaded into this folder: it is a symbolic link`.

If files of an upload-only root were deleted locally on purpose, accept them as
deleted:

```bash
boxyncd resume --accept-missing /share/lib-software
```

**Warning:** check first that every file system mounted below the local folder is
mounted. boxyncd checks only the folder of the root as a whole, so the files of
an unmounted file system below it are accepted as deleted.

This prints how many tracked files and folders are missing and the first ten
paths, resumes the root and deletes the missing items that are inside the rules
on Box. Run `boxyncd resume /share/lib-software` first: while paths are missing, it
is refused, shows the same paths and changes nothing. When nothing is missing, it
resumes the root. The option needs the path or index of the root and is refused:

- while the local folder is missing or empty, for example because the share is not mounted. If all files were deleted on purpose, put one file that the rules select into the folder first
- while the filter file waits for confirmation
- when a tracked path cannot be read
- for a root that syncs both ways, where `resume --from-box` is the way

You can target a specific root by path or index (`boxyncd resume <path>`);
omit it to resume all suspended roots at once.

## Letting share users choose what syncs

On a shared folder, the people who know what belongs on Box often have no access to `config.toml`. With `filter_file` set on the root (see [Configuration](configuration.md#filter-file)), they choose in a text file inside the folder and check the result in a report next to it.

### The filter file

One rule per line. Blank lines and lines starting with `#` are ignored. Keywords can be written in any case.

```
# boxyncd sync filter for /share/sales
INC Projects/Alpha
INC Projects/Beta/Drawings/**
EXC */old/**
CNF 7f3a9c21
```

- `INC <pattern>`: The paths that match sync.
- `EXC <pattern>`: The paths that match do not sync.
- `CNF <key>`: The key from the report. One line at most.

The `INC` and `EXC` lines are read from top to bottom, and the last line that matches a path decides. A path that no line matches does not sync, so without any `INC` line nothing syncs. A later line can cut a hole into a folder an earlier line selected, and a line after that can add something back inside the hole:

```
EXC **
INC Projects
EXC Projects/Archive
INC Projects/Archive/2026
```

A pattern follows the rules in [Patterns](configuration.md#patterns), including that it is case-sensitive, and a pattern that matches a folder covers everything in it. Backslashes are read as `/`. Any other line is an error and is listed in the report with its line number. The file may use Windows line ends, a UTF-8 byte order mark, or Latin-1 text (read as `general.legacy_filename_charset`). UTF-16 is refused.

### The report

Ten seconds after the filter file was last saved, boxyncd writes the report. It does not transfer any file content. It shows, in this order:

1. The status: `ACTIVE`, `NOT ACTIVE (waiting for confirmation)` or `ERRORS`, the time and the folder.
2. The amount of data the rules in the file select, in files and bytes: the total, how much is already the same on both sides, how much will be uploaded, how much will be downloaded and how much differs on both sides.
3. Files deleted since the last sync that will be deleted on Box or on this computer.
4. The paths that stop syncing compared with the rules in use.
5. The data per top-level folder, the rules as read, the errors and the paths that will be synced (the first 2000).
6. The key, at the bottom.

If Box cannot be reached, the numbers cover the local side only and the report says so. The report is built again when it is deleted. If the filter file is deleted, boxyncd creates it again, with the confirmed rules and their `CNF` line, or the template when no rules are confirmed. It does not do so while the sync folder holds nothing but boxyncd's own files although boxyncd tracks files in it, as on a mount point whose file system is not mounted; the log then shows `not writing the filter file`. For an [upload-only root](configuration.md#upload-only-roots) the same holds when boxyncd tracks nothing in the folder yet.

### Confirming

1. Edit the `INC` and `EXC` lines and save the file.
2. Read the report. If the numbers are what you want, copy the line `CNF <key>` from its bottom into the filter file and save.
3. The rules take effect and the root syncs at once.

A key works only for the exact `INC` and `EXC` lines it was made for and for this `local_path` (in an upload-only folder also for the settings named below). It counts only if it comes from the latest report and the `CNF` line was added after that report was written. A key from a report older than 7 days is refused. The key stays the same for the same rules, so the report tells you to delete the `CNF` line, save, wait for the new report and add the line again. While the file has errors or an unconfirmed change, boxyncd keeps working with the last confirmed rules.

### What stops syncing

A path that the rules leave out is not synced any more. Nothing is deleted on Box or on this computer, and both copies stay where they are. Changing the rules to include the path again syncs it again.

In an [upload-only root](configuration.md#upload-only-roots) this is different, see below.

### Upload-only folders

When the administrator has set `direction = "upload"` for the folder, the local folder is the master: nothing that happens on Box changes it. **The rules then decide what stays on Box.**

- Every Box file and folder that the rules leave out is moved to the Box trash, even when the same file is in the local folder. The local file is not touched.
- A file or folder that exists only on Box is moved to the Box trash, whatever the rules say about it.
- This starts when the new rules are confirmed. While a changed file waits for confirmation, the last confirmed rules stay in use.
- Box items at the paths of the filter file and its report, and files named `00-BOXYNCD-ALERT.txt`, stay, except inside a folder that is moved to the trash as a whole.
- With a rule such as `INC DAK`, which matches at any depth, unrelated Box folders stay as empty folders. `INC /DAK` selects only the `DAK` at the top and avoids that.

The report of such a folder shows under `Files on Box that are missing here or that the rules leave out:` how many files and bytes `Will be moved to the Box trash`, in total and per top-level folder. Check these numbers before you add the `CNF` line. It shows no downloads and no deletions on this computer.

If Box cannot be reached, the report has no key. A `CNF` line that is in the file at that time never counts: delete it, save, wait for the report with the key, and add its `CNF` line.

The key of such a folder also changes when the administrator changes the direction, the Box folder or the rules in the configuration. The folder then stops syncing until the new key is added.

## How Sync Works

This section describes a root that syncs in both directions. For `direction = "upload"` see [Upload-only roots](configuration.md#upload-only-roots).

boxyncd uses a **three-way merge** algorithm:

1. **Local state** - Files on your local disk (SHA-1 hashed)
2. **Remote state** - Files on Box.com (SHA-1 from API)
3. **Baseline state** - Last known synced state (stored in SQLite)

By comparing all three, boxyncd determines the correct action for each file:

| Local | Remote | Baseline | Action |
|-------|--------|----------|--------|
| Changed | Unchanged | Known | Upload |
| Unchanged | Changed | Known | Download |
| Changed | Changed (different) | Known | Conflict |
| Changed | Changed (same) | Known | Record synced |
| New | Missing | Missing | Upload |
| Missing | New | Missing | Download |
| Deleted | Unchanged | Known | Trash remote |
| Deleted | Changed | Known | Download (remote wins) |
| Unchanged | Trashed / Deleted | Known | Delete local (or move to trash) |
| Changed | Trashed / Deleted | Known | Upload (local wins) |
| Deleted | Trashed / Deleted | Known | Remove from DB |

**Note:** "Trash remote" means the file is moved to the Box Trash Bin via the Box API — it is not permanently deleted. You can restore it from the Box Trash if needed. Similarly, "Trashed / Deleted" on the remote side means Box reports the file as trashed (e.g. deleted in the Box web UI or app).

### Local Trash Bin

When you delete a file in the Box web UI or app, Box moves it to its own Trash Bin (it is not permanently gone). boxyncd detects this trashed status and by default deletes the local copy. When `remote_trash_path` is configured on a sync root, the local copy is moved into the local trash directory instead of being permanently deleted. Files are kept for `remote_trash_days` (default 30) and then cleaned up automatically. See [Configuration](configuration.md#local-trash-bin) for details.

### Timestamp Syncing

boxyncd preserves file timestamps across both sides. Downloaded files keep the remote `content_modified_at` as their local modification time. On the first sync after upgrading to v0.6.0+, boxyncd consolidates timestamps: for each file it picks the older timestamp and pushes it to whichever side is newer, so both local and remote end up with a consistent modification time.

### Symbolic Links

boxyncd does not sync symbolic links and special files such as sockets. When one takes the place of a synced file or folder in a root that syncs both ways, boxyncd changes nothing for that item and everything below it, neither locally nor on Box. Each full sync logs `a symbolic link or special file is in the place of this synced item`.

- Remove the link, and the item counts as deleted locally: boxyncd deletes it on Box.
- Put the item back in place of the link, and it syncs as before.

In an [upload-only root](configuration.md#upload-only-roots) the item counts as deleted at once.

### Conflict Resolution

When both sides change a file differently, boxyncd keeps your local version under the original filename and downloads the remote version as a timestamped conflict copy, e.g.:

- `report.pdf` → `report (Conflicted Copy 2026-02-11 10-30-45).pdf`
- `Makefile` → `Makefile (Conflicted Copy 2026-02-11 10-30-45)`

A local file that is edited while boxyncd downloads a new version of it is not overwritten. The log shows `changed locally during the download, not overwritten`, and a later full sync compares both versions again.

If both sides happen to change to the same content (identical SHA-1), no conflict is raised.

The conflict copy is a new local file. boxyncd uploads it to Box under its own name and keeps it until you delete it. A copy whose name the rules leave out stays local. Your local version goes to Box under the original name with the next full sync, or earlier when the file changes on either side. If Box has a newer version by then, boxyncd saves that one as another conflict copy first.

You can resolve conflicts by comparing the two files and deleting the one you don't need. To keep the version from Box under the original name, save it there and delete the copy.
