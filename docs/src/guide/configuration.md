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
- Paths that the filter leaves stop syncing. Nothing is deleted on Box or locally.

Changing `local_path` or `filter_file` of a root drops its confirmed rules, and the root waits for a new confirmation.

After an upgrade from 0.10 or older every filter file must be confirmed again, because its lines are now read in order. Until then the root syncs nothing.

**Warning:** removing `filter_file` from the config makes the root sync by the `config.toml` patterns alone, with no report. The rules the users confirmed are dropped. Everything the patterns allow, including the folders the filter had left out, syncs on the next run.

See [Letting share users choose what syncs](usage.md#letting-share-users-choose-what-syncs) for the file format and the confirmation steps.

### Local Trash Bin

When a file is moved to the Box.com Trash Bin (i.e. deleted in the Box web UI or app), boxyncd normally deletes the local copy too. By setting `remote_trash_path`, you can have boxyncd move those files into a local trash directory instead. This mirrors Box.com's own Trash Bin but on the local side.

- Only **remote-initiated deletions** are affected — files you delete locally still propagate to Box normally.
- The path can be absolute or relative to `local_path`. When it falls inside the sync tree, it is automatically excluded from syncing.
- Trashed files are organized in date-stamped subdirectories (e.g. `.trash/2026-02-19/report.pdf`).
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
