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

Validates your setup without making any changes:

- Parses and validates the config file
- Checks that each sync root's local directory exists and is writable
- Verifies the auth token can be loaded
- Tests Box API connectivity (calls `/users/me`)
- Checks access to each configured Box folder
- Previews what sync actions would be taken (walks both trees and runs the reconciler read-only)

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

Once suspended, no further deletions are sent to Box, and neither recovery
command below can delete Box content — you always get to choose how to
recover.

To recover, restore the folder and run one of:

```bash
boxyncd resume              # after fully restoring the folder locally
boxyncd resume --from-box   # re-download everything from Box instead
```

`boxyncd resume` is for when you've put every tracked file back locally
(e.g. restored from a backup or trash). It's refused if any tracked file is
still missing.

`boxyncd resume --from-box` is for when the local copy is gone or incomplete
and you'd rather boxyncd re-download it from Box. It's refused if a file that
*is* present locally has been modified since the last sync, so you don't
accidentally overwrite local edits — resolve those first, then retry.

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

If Box cannot be reached, the numbers cover the local side only and the report says so. The report is built again when it is deleted. If the filter file is deleted, boxyncd creates it again, with the confirmed rules and their `CNF` line, or the template when no rules are confirmed. It does not do so while the sync folder holds nothing but boxyncd's own files although boxyncd tracks files in it, as on a mount point whose file system is not mounted; the log then shows `not writing the filter file`.

### Confirming

1. Edit the `INC` and `EXC` lines and save the file.
2. Read the report. If the numbers are what you want, copy the line `CNF <key>` from its bottom into the filter file and save.
3. The rules take effect and the root syncs at once.

A key works only for the exact `INC` and `EXC` lines it was made for and for this `local_path`. It counts only if it comes from the latest report and the `CNF` line was added after that report was written. A key from a report older than 7 days is refused. The key stays the same for the same rules, so the report tells you to delete the `CNF` line, save, wait for the new report and add the line again. While the file has errors or an unconfirmed change, boxyncd keeps working with the last confirmed rules.

### What stops syncing

A path that the rules leave out is not synced any more. Nothing is deleted on Box or on this computer, and both copies stay where they are. Changing the rules to include the path again syncs it again.

## How Sync Works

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

### Conflict Resolution

When both sides change a file differently, boxyncd keeps your local version under the original filename and downloads the remote version as a timestamped conflict copy, e.g.:

- `report.pdf` → `report (Conflicted Copy 2026-02-11 10-30-45).pdf`
- `Makefile` → `Makefile (Conflicted Copy 2026-02-11 10-30-45)`

If both sides happen to change to the same content (identical SHA-1), no conflict is raised.

You can resolve conflicts by comparing the two files and deleting the one you don't need. On the next sync cycle the remaining file will be uploaded to Box.
