# Configuration

boxyncd reads its configuration from `~/.config/boxyncd/config.toml`.

If no config file exists, boxyncd will offer to create one from a built-in template.

## Config File

The minimal config only needs sync roots — official release builds ship with
built-in Box app credentials, so the `[auth]` section is optional:

### Example

```toml
[general]
full_sync_interval_secs = 300
local_debounce_ms = 2000
max_concurrent_transfers = 4

[[sync]]
local_path = "/home/user/BoxSync"
box_folder_id = "0"
rules = ["INC *", "EXC *.tmp", "EXC .git", "EXC node_modules"]
remote_trash_path = ".trash"
remote_trash_days = 30
```

### Settings

| Setting | Default | Description |
|---------|---------|-------------|
| `general.full_sync_interval_secs` | 86400 | Full reconciliation safety net (seconds, default: 1 day) |
| `general.local_debounce_ms` | 2000 | Debounce delay for local filesystem events |
| `general.max_concurrent_transfers` | 4 | Maximum concurrent uploads/downloads |
| `general.db_path` | auto | Custom path for the SQLite database file |
| `general.legacy_filename_charset` | `latin1` | Charset of local file names that are not valid UTF-8 (see below) |
| `auth.client_id` | *built-in* | Box app client ID (optional with release builds) |
| `auth.client_secret` | *built-in* | Box app client secret (optional with release builds) |
| `auth.redirect_port` | 8080 | Local OAuth callback server port |
| `auth.token_path` | auto | Custom token storage path |

### Sync Roots

Each `[[sync]]` block maps a local directory to a Box folder:

- `local_path` - Absolute path to local directory
- `box_folder_id` - Box folder ID (`"0"` for account root)
- `rules` - Ordered list of `"INC <pattern>"` and `"EXC <pattern>"` lines that select the paths to sync (default `["INC *"]`, everything). See "Rules" below.
- `include`, `exclude` - Older form of `rules`: read as one `INC` line per `include` pattern (default `*`), then one `EXC` line per `exclude` pattern, which selects the same paths as before. A root sets either `rules` or these.
- `direction` - `"both"` (default) syncs in both directions, `"upload"` makes the local folder the master (see "Upload-only roots" below)
- `filter_file` - File below `local_path` in which the users of the folder choose what syncs (optional, see below)
- `remote_trash_path` - Directory for trashed files (optional, see below)
- `remote_trash_days` - Days to keep trashed files before permanent deletion (default: 30)

You can define multiple sync roots to sync different folder pairs.

### Rules

The lines of `rules` are read from top to bottom, and the last line that matches a path decides: `INC` syncs it, `EXC` does not. A path that no line matches is not synced. Because a line about a folder covers everything in it, a later line can cut a hole into a selected folder, and a line after that can add something back inside the hole:

```toml
rules = [
  "EXC **",                     # start from nothing
  "INC Projects",               # add all projects
  "EXC Projects/Archive",       # but not the archive
  "INC Projects/Archive/2026",  # except this year
]
```

### Patterns

Patterns in `rules`, `include` and `exclude` are matched against the path relative to the sync folder, with `/` as separator.

- A pattern without `/` matches at any depth, like `**/<pattern>`. A pattern with a `/` in it is anchored at the top of the sync folder. A leading `/` anchors too and is not part of the name; a trailing `/` is ignored.
- `*` and `?` match within one path segment and never cross a `/`.
- `**` as a whole segment matches zero or more segments.
- A pattern that matches a folder also matches everything below it.
- Patterns are case-sensitive: `*.TMP` does not match `a.tmp`.
- An empty pattern matches nothing.

Examples:

| Pattern | Matches |
|---------|----------|
| `node_modules` | every folder or file named `node_modules`, at any depth |
| `**/node_modules/**` | the same, written out |
| `/build` | `build` at the top of the sync folder only |
| `*.tmp` | every file ending in `.tmp`, at any depth |

### Filter file

`filter_file` names a file below `local_path`, for example `filter_file = "boxyncd-filter.txt"`. The path must be relative and must not leave `local_path`; boxyncd refuses a config with an absolute path or a `..`.

```toml
[[sync]]
local_path = "/share/sales"
box_folder_id = "123456789"
filter_file = "boxyncd-filter.txt"
```

- boxyncd creates the file from a template when it is missing, with the owner and group of the folder it sits in.
- boxyncd writes a report next to it, named like the filter file with `-report` before the extension (`boxyncd-filter-report.txt`).
- The root syncs nothing until the users of the folder have confirmed rules with the key from the report. `boxyncd status` shows `filter: WAITING for confirmation` until then.
- The `rules` (or `include` and `exclude`) of `config.toml` are the outer limit. The filter file can only narrow them.
- The filter file, the report and `00-BOXYNCD-ALERT.txt` never sync.
- Paths that the filter leaves stop syncing. Nothing is deleted on Box or locally. An [upload-only root](#upload-only-roots) moves them to the Box trash.

Changing `local_path` or `filter_file` of a root drops its confirmed rules, and the root waits for a new confirmation.

After an upgrade from 0.10 or older every filter file must be confirmed again, because its lines are now read in order. Until then the root syncs nothing.

**Warning:** removing `filter_file` from the config makes the root sync by the `config.toml` patterns alone, with no report. The rules the users confirmed are dropped. Everything the patterns allow, including the folders the filter had left out, syncs on the next run.

See [Letting share users choose what syncs](usage.md#letting-share-users-choose-what-syncs) for the file format and the confirmation steps.

### Upload-only roots

With `direction = "upload"` the local folder is the master. Box shows what the local folder holds, and boxyncd undoes changes made on Box. It never changes or deletes a local file, a local folder or a local time stamp because of Box. The only files it writes into the folder are the filter file, its report and `00-BOXYNCD-ALERT.txt`.

```toml
[[sync]]
local_path = "/share/lib-software"
box_folder_id = "123456789"
direction = "upload"                 # "both" is the default
filter_file = "boxyncd-filter.txt"   # optional
```

`direction` takes `"both"` or `"upload"`. boxyncd refuses a config with another value, and a root that sets `direction = "upload"` together with `remote_trash_path`.

It also refuses a config in which the `local_path` of an upload-only root is the same as, contains, or lies inside the `local_path` of a root that syncs both ways, because that root would write Box changes into the upload-only folder. The same applies to the `remote_trash_path` of a root that syncs both ways: boxyncd moves files into that folder and removes empty folders from it. Symbolic links are resolved for this check. The message names both paths.

If the root had a `remote_trash_path` inside `local_path` before, that folder is no longer left out, and the old files in it are uploaded to Box. Move the folder away, or add an `EXC` line for it.

**Warning:** boxyncd moves items on Box to the Box trash. Check `local_path` and `box_folder_id` before the first start.

#### What happens to changes made on Box

| On Box | What boxyncd does |
|--------|-------------------|
| A file is edited | Uploads the local file as a new version |
| A file or folder is deleted | Uploads or creates it again |
| A file or folder is added | Moves it to the Box trash. Without a `filter_file`, an item outside the rules stays |
| A file or folder is renamed or moved | Uploads the old one again, which costs a full upload, and moves the item under the new name to the Box trash. That item stays when it was moved out of the folder of the root, or, without a `filter_file`, renamed to a name outside the rules |
| A web link is added | Moves it to the Box trash. Without a `filter_file`, a web link outside the rules stays |

The same applies on the first sync: a file inside the rules that exists only on Box goes to the Box trash, and a file that differs gets the local content. A file or folder deleted locally is deleted on Box. Where one side has a file and the other a folder of the same name, boxyncd moves the Box item to the trash and uploads the local one in the next pass. Symbolic links are not synced, so a Box item inside the rules at the path of a local symbolic link goes to the Box trash.

#### When it happens

- An edited, deleted or added file in a folder that boxyncd already syncs is handled when Box reports the change.
- A new folder on Box, everything in it, renames, moves, web links and items outside the rules wait for the next full sync (`general.full_sync_interval_secs`, default one day).
- A change to an item that was moved or renamed on Box, or to the content of a folder that was moved or renamed there, also waits for the next full sync. The same holds while Box does not tell where the item is.
- `boxyncd sync-now` runs a full sync at once.

Give the Box users the Viewer role on the folder. They can then read the files but not change them, which avoids the uploads that undo their changes.

#### Paths the rules leave out

With a `filter_file`, boxyncd moves every Box item that the rules (`config.toml` and filter file) leave out to the Box trash, even when the same file exists locally. A folder that is left out as a whole goes in one step, with its content. Box items at the paths of the filter file and its report, and files named `00-BOXYNCD-ALERT.txt`, stay, except inside a folder that goes as a whole. The report shows the amount before the rules are confirmed.

Without a `filter_file`, Box items outside the `config.toml` rules stay as they are. A folder that exists only on Box and holds nothing but such items stays too. Web links inside the rules still go to the Box trash.

With a `filter_file`, note that a pattern without `/` matches at any depth. With `EXC **` and `INC DAK`, boxyncd has to look into every folder for a `DAK`, so unrelated Box folders stay on Box as empty folders while their files go to the trash. `INC /DAK` selects only the `DAK` at the top, and the other folders go to the trash as a whole.

A Box folder that exists only on Box and holds only items outside the rules goes to the trash one full sync after its content. `boxyncd dry-run` does not list that folder itself.

#### Confirmation

With a `filter_file`, the root syncs nothing, and so moves nothing to the trash, until the key from the report is confirmed. A new confirmation is needed after a change of the `INC` and `EXC` lines, `direction`, `box_folder_id`, `local_path`, `filter_file` or the `config.toml` rules of the root.

Without a `filter_file` there is no report and nobody confirms anything. **A wrong `box_folder_id` then makes boxyncd work on the wrong folder at once:** every item inside the rules that does not exist locally goes to the Box trash, and a file with the same path gets the local content. Run `boxyncd dry-run` first. It lists each `del-remote` action with its path. (For a root that waits for a confirmation, `dry-run` lists no actions and prints the path of the report.)

If Box cannot be reached, the report has no key. A `CNF` line that is in the file at that time never counts: delete it, save, wait for the report with the key, and add the new `CNF` line.

#### Missing or empty local folder

A folder counts as empty when nothing in it matches the rules. Symbolic links and special files such as sockets never sync, so they do not count.

- A root that has never synced anything waits. Each pass logs `not syncing: waiting for the local folder` with the reason `local folder of an upload-only root is empty or missing`, and nothing changes on Box. boxyncd does not create the folder.
- With a `filter_file`, boxyncd writes the missing filter file only once the folder holds something other than its own files. In a root that has synced before, it must be a file or folder that the rules in `config.toml` select. Until then the log shows `not writing the filter file`.
- A root that has synced before is suspended. `boxyncd resume` works only when every tracked file and folder is back. If files were deleted on purpose, `boxyncd resume --accept-missing <path>` releases the root and deletes them on Box, see [Recovering a Suspended Sync Folder](usage.md#recovering-a-suspended-sync-folder). `boxyncd resume --from-box` is refused.

**Warning:** boxyncd checks only the folder of the root as a whole. If a file system mounted *below* `local_path` is not mounted, its files look deleted and go to the Box trash. Use one root per file system. The same holds for `boxyncd resume --accept-missing`: check that every file system is mounted before you run it.

If you mount a share after boxyncd has started, restart boxyncd. Without a restart:

- If the folder was missing at start, the log shows `local folder is missing`. The next full sync that finds the folder with content syncs it (a suspended root only after `boxyncd resume`), and local changes are seen from then on.
- If the folder was there as an empty mount point, local changes are seen only by full syncs.

This applies to roots that sync both ways too.

`boxyncd dry-run` shows `FAIL` for a missing folder, and for an empty one `FAIL` in the sync preview, or `SUSPENDED` once the root is suspended. A root that still waits for its filter confirmation is not checked for an empty folder.

#### Unreadable files

If boxyncd cannot read a local file, it keeps the copy on Box and logs `cannot read the local path, it and its copy on Box are left as they are`. A folder whose content cannot be listed stops each full sync of the root with `Failed to read dir` in the log. When that folder is `local_path` itself, it counts as empty or missing, and a root that has synced before is suspended. Both apply to roots that sync both ways too.

In a root that syncs both ways, a folder that was deleted or moved away on Box stays while something in it cannot be read or deleted. New files and folders in it are not sent to Box until then, and the log shows `not sent to Box yet`.

#### Overlapping Box folders

An upload-only root does not sync while its Box folder is the same as, contains, or lies inside the Box folder of another root, also of a two-way root. Each full sync checks this. The log then shows `not syncing: upload-only root … overlaps on Box with …`, and `boxyncd dry-run` shows `FAIL`. Change the config and restart boxyncd, or move the folder on Box. If Box cannot tell where one of the folders is, the root waits and logs `not syncing yet: cannot check whether the Box folder of this upload-only root overlaps the one of another root`. Two-way roots keep syncing.

boxyncd sees a folder that was moved on Box only at the next full sync.

### Local Trash Bin

When a file is moved to the Box.com Trash Bin (i.e. deleted in the Box web UI or app), boxyncd normally deletes the local copy too (an upload-only root uploads it again instead, and cannot set `remote_trash_path`). By setting `remote_trash_path`, you can have boxyncd move those files into a local trash directory instead. This mirrors Box.com's own Trash Bin but on the local side.

- Only **remote-initiated deletions** are affected — files you delete locally still propagate to Box normally.
- The path can be absolute or relative to `local_path`. When it falls inside the sync tree, it is automatically excluded from syncing.
- Trashed files are organized in date-stamped subdirectories (e.g. `.trash/2026-02-19/report.pdf`).
- A file restored from the Box Trash Bin is downloaded again. When it comes back at the same path, the old copy in the local trash stays there and is not removed after `remote_trash_days`.
- After `remote_trash_days` (default 30), trashed files are permanently deleted at the end of the next sync cycle.

### Non-UTF-8 file names

Box stores file names in UTF-8. A local name that is not valid UTF-8 (for
example `T\334V.pdf`, written in Latin-1 by a Samba server with
`unix charset = ISO-8859-15`) is read in the charset set by
`general.legacy_filename_charset` and uploaded under its UTF-8 form
(`TÜV.pdf`). The local file keeps its original name, and later changes,
downloads and deletions apply to that same file.

- `latin1`: ISO-8859-1 (default).
- `iso-8859-15`: Latin-9, which has `€`, `Š`, `š`, `Ž`, `ž`, `Œ`, `œ` and `Ÿ` in place of eight Latin-1 symbols.
- `windows-1252`: Windows Western European.

Files that boxyncd downloads from Box are always written with UTF-8 names. If a
folder holds the same name both in UTF-8 and in the legacy charset, boxyncd
syncs the UTF-8 one, skips the other, and logs a warning.

### Custom Box App (optional)

If you want to use your own Box developer app instead of the built-in one:

1. Go to [Box Developer Console](https://app.box.com/developers/console)
2. Create a new **Custom App** with **User Authentication (OAuth 2.0)**
3. Under **Configuration**, add redirect URI: `http://127.0.0.1:8080/callback`
4. Add an `[auth]` section to your config with your Client ID and Client Secret
