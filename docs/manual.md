---
title: BOXYNCD
section: 1
header: boxyncd manual
footer: boxyncd
date: 2026-12-23
---

# NAME

boxyncd - bidirectional Box.com file sync daemon

# SYNOPSIS

**boxyncd** [**-c** *config*] [**-v**...] *command*

**boxyncd** **resume** [**--from-box**] [*target*]

**boxyncd** **resume** **--accept-missing** *target*

**boxyncd** **service** **install**|**uninstall**|**status**|**log**

# DESCRIPTION

**boxyncd** keeps local folders in sync with folders on Box.com.
A sync root syncs in both directions, or is upload-only, see **UPLOAD-ONLY ROOTS**.
For a root that syncs both ways it compares each file on the local side and on Box with the state of the last sync, stored in an SQLite database, and uploads, downloads, deletes or creates a conflict copy accordingly.

While running, it watches the local folders for changes and reads the Box event stream.
A full sync of every root runs at start and then every `full_sync_interval_secs`.

When both sides changed a file differently, the local file keeps its name and the Box version is saved next to it as `<name> (Conflicted Copy <date> <time>)<ext>`.
The copy is a new local file: it is uploaded under its own name when the rules select that name, and stays until it is deleted.
The local version is uploaded under the original name by the next full sync, or earlier when the file changes on either side.
When Box has a newer version by then, that is a new conflict with a new copy.

A sync root whose local folder vanishes or is emptied while files are tracked in it is suspended.
A folder counts as empty when nothing in it matches the rules; symbolic links and special files do not count.
A suspended root sends no deletions to Box.
The alert goes to the log, to `boxyncd status` and to `00-BOXYNCD-ALERT.txt` in the Box folder, until **boxyncd resume** releases the root.

A local path that cannot be read counts neither as deleted nor as changed.
It and its copy on Box stay as they are, and a warning is logged.
In a root that syncs both ways, a folder that was deleted or moved away on Box stays while something in it cannot be read or deleted or is replaced by a symbolic link, and new files and folders in it are not sent to Box until then.
A folder whose content cannot be listed stops each full sync of its root with an error in the log until it can be listed again.
When it is `local_path` itself, it counts as empty or missing.

Symbolic links and special files, such as sockets, below `local_path` are not synced.
In a root that syncs both ways, a synced file or folder that is replaced by one stays as it is on Box, with everything below it, and nothing is downloaded for it.
Each full sync logs one warning for it.
When the link or special file is removed, the item counts as deleted locally; when the item is back in its place, it syncs as before.
In an upload-only root such an item counts as deleted.
Nothing behind a linked folder is uploaded, written or deleted.
Downloads into a linked folder that is not synced yet are left out; each full sync logs one warning per link.
`local_path` itself may be a symbolic link.

A local folder that is missing at start does not stop the other roots.
Its local changes are watched from the first full sync that finds the folder with content.
When a file system is mounted over an existing empty folder after the start, its local changes wait for full syncs until **boxyncd** is restarted.

# COMMANDS

- `auth`: Open the browser for the Box.com OAuth login and store the tokens.
- `start`: Run the sync daemon in the foreground.
- `status`: Print the tracked files, the sync roots, their state, errors and the last sync times. A root with a `filter_file` shows `filter: ACTIVE (key …, confirmed …)` or `filter: WAITING for confirmation in <path>`.
- `sync-now`: Process the filter files, run one full sync of every root and exit.
- `dry-run`: Check the config, the tokens, the connection to Box and the access to each Box folder, and list the actions a sync would take, without changing anything. Each `del-remote` line names the path of the item, and each `skipped` line a symbolic link in the place of a folder that exists on Box, or a symbolic link or special file in the place of a synced item. For a root that waits for a confirmation of its filter file it prints that the root waits and the path of the report, and lists no actions.
- `resume [--from-box] [target]`: Resume a suspended root, selected by local path or index; without *target*, every suspended root. Without `--from-box` every tracked file must be back locally. With `--from-box` missing files are downloaded again; this is refused while a present file has local edits, and always for an upload-only root. A refusal for missing files lists the first ten missing paths and the total. A path that is or lies behind a symbolic link below `local_path`, or that changed between file and folder, counts as missing, and a tracked path that cannot be read is a reason for refusal. `--from-box` replaces a symbolic link in the place of a file by the file, is refused when that link is broken or leads to other content or when a folder has taken the place of a file, and downloads nothing behind a link in the place of a folder. The sync after the resume of an upload-only root moves Box items as described under **UPLOAD-ONLY ROOTS**.
- `resume --accept-missing <target>`: Resume a suspended upload-only root and take the tracked files that are missing locally for deleted. It prints their number and the first ten paths, and the sync that follows deletes those inside the rules on Box. It is refused while the local folder is missing or empty, while the filter file waits for confirmation, when a tracked path cannot be read, and for a root that syncs both ways.
- `service install`: Write a systemd user unit to `~/.config/systemd/user/boxyncd.service` (an SMF manifest on illumos), enable it and start it. The unit carries one `RequiresMountsFor=` line per `local_path`.
- `service uninstall`: Stop and remove the service.
- `service status`: Show the state of the service.
- `service log`: Follow the log of the service.

The `service` commands exist on Linux and illumos only; elsewhere they fail with `boxyncd service is not supported on <os>`.

# OPTIONS

- `-c, --config <path>`: Read the configuration from *path* instead of `~/.config/boxyncd/config.toml`.
- `-v, --verbose`: Log at debug level; `-vv` logs at trace level.
- `-h, --help`: Print a usage summary and exit.
- `-V, --version`: Print the version and the build date and exit.

# CONFIGURATION

The configuration is a TOML file.
When it does not exist, **boxyncd** offers to write one from a template.

## [general]

- `full_sync_interval_secs`: Seconds between full syncs. Default 86400.
- `local_debounce_ms`: Milliseconds to wait after a local change before syncing it. Default 2000.
- `max_concurrent_transfers`: Uploads and downloads that run at the same time. Default 4.
- `db_path`: The SQLite database. Default `~/.local/share/boxyncd/sync.db`.
- `legacy_filename_charset`: Charset of local file names that are not valid UTF-8: `latin1` (default), `iso-8859-15` or `windows-1252`. Such names are uploaded in UTF-8; the local file keeps its name.

## [auth]

- `client_id`: Client ID of a Box developer app. Release builds carry built-in credentials.
- `client_secret`: Client secret of that app.
- `redirect_port`: Port of the local OAuth callback server. Default 8080.
- `token_path`: The token file. Default `~/.local/share/boxyncd/tokens.json`.

## [[sync]]

Each `[[sync]]` block is one sync root.

- `local_path`: Absolute path of the local folder.
- `box_folder_id`: ID of the Box folder, `"0"` for the root of the account.
- `direction`: `"both"` (default) or `"upload"`. Any other value is an error.
- `rules`: Ordered list of `"INC <pattern>"` and `"EXC <pattern>"` lines. Default `["INC *"]`.
- `include`, `exclude`: Older form of `rules`, read as one `INC` line per `include` pattern (default `*`) followed by one `EXC` line per `exclude` pattern. A root sets either `rules` or these.
- `filter_file`: Relative path of a file below `local_path` in which the users of the folder choose what syncs.
- `remote_trash_path`: Folder that receives local copies of files deleted on Box, instead of deleting them. Absolute or relative to `local_path`.
- `remote_trash_days`: Days a file stays in `remote_trash_path`. Default 30.

A root with `direction = "upload"` does not accept `remote_trash_path`.
Its `local_path` must not be the same as, contain or lie inside the `local_path` of a root that syncs both ways; symbolic links are resolved.
The same applies to the `remote_trash_path` of a root that syncs both ways.

The lines of `rules` are read from top to bottom; the last line that matches a path decides whether it syncs.
A path no line matches does not sync.
A pattern without `/` matches at any depth; a pattern with `/` is anchored at the top of `local_path`.
`*` and `?` match within one path segment, `**` as a whole segment matches any number of segments.
A pattern that matches a folder covers everything in it.
Patterns are case-sensitive.

# UPLOAD-ONLY ROOTS

With `direction = "upload"` the local folder is the master and Box is made to match it.
No local file, folder or time stamp is changed or deleted because of Box.
The only files written into the folder are the filter file, its report and `00-BOXYNCD-ALERT.txt`.

A file edited or deleted on Box is uploaded again.
A file or folder inside the rules that exists only on Box is moved to the Box trash, also on the first sync.
A file that differs gets a new version with the local content.
A file or folder deleted locally is deleted on Box.
After a rename or move on Box, the old path is uploaded again and the item under the new name is moved to the Box trash.
That item stays when it was moved out of the folder of the root, or, without a `filter_file`, renamed to a name outside the rules.
Web links inside the rules are moved to the Box trash.
A Box item inside the rules at the path of a local symbolic link is moved to the Box trash.

Changes to files in synced folders are handled when Box reports them.
New folders, renames, moves, web links and items outside the rules wait for the next full sync.
A change to an item that was moved or renamed on Box, or to the content of a folder that was moved or renamed there, also waits for it.
The same holds while Box does not tell where the item is.

With a `filter_file`, every Box item that the `rules` and the filter file leave out is moved to the Box trash, even when it exists locally; a folder left out as a whole goes in one step.
Items at the paths of the filter file and its report, and files named `00-BOXYNCD-ALERT.txt`, stay, except inside a folder that is moved to the trash as a whole.
Without a `filter_file`, Box items outside the `rules` stay, as does a folder that holds nothing but such items.
Web links inside the rules are still moved to the trash.
With a `filter_file`, a pattern that matches at any depth, such as `INC DAK`, keeps unrelated Box folders as empty folders; `INC /DAK` does not.
A folder that exists only on Box and holds only items outside the rules is moved to the trash one full sync after its content, and `dry-run` does not list the folder itself.

**Without a `filter_file` no confirmation is asked for.**
A wrong `box_folder_id` then moves every item of that folder that is inside the rules and does not exist locally to the Box trash, and overwrites Box files that have the same path as a local file.

With a `filter_file`, the root syncs nothing until the key is confirmed.
A change of `direction`, `box_folder_id` or the `rules` of the root needs a new confirmation.

A local folder that is empty or missing suspends a root that has synced before.
`resume --accept-missing` releases it when files were deleted on purpose.
A root that has never synced waits, logs an error and changes nothing on Box.
`dry-run` reports `FAIL` for a missing folder; for an empty one it reports `FAIL` in the preview, or `SUSPENDED` once the root is suspended.

An unmounted file system below `local_path` is not detected: its files count as deleted and are moved to the Box trash.
`resume` refuses while its files are missing; `resume --accept-missing` accepts them as deleted.
Each file system needs its own root.

A former `remote_trash_path` inside `local_path` is an ordinary folder in an upload-only root, and its files are uploaded unless the folder is moved away or an `EXC` line leaves it out.

A root does not sync while its Box folder is the same as, contains or lies inside the Box folder of another root, also of a root that syncs both ways.
Each full sync checks this, so a folder moved on Box is noticed at the next full sync.
`dry-run` reports `FAIL` for such a root.
A root also waits while Box cannot tell where one of the folders is.
Roots that sync both ways are not affected.

The Viewer role on the Box folder keeps Box users from making changes that have to be undone.

# FILTER FILE

The filter file holds one rule per line.
Blank lines and lines starting with `#` are ignored.

- `INC <pattern>`: The paths that match sync.
- `EXC <pattern>`: The paths that match do not sync.
- `CNF <key>`: The confirmation key from the report.

The `INC` and `EXC` lines are read from top to bottom; the last line that matches a path decides.
A path no line matches does not sync.
This file syncs `Projects` without `Projects/Archive`, but with `Projects/Archive/2026`:

```
EXC **
INC Projects
EXC Projects/Archive
INC Projects/Archive/2026
```

Ten seconds after the file was saved, **boxyncd** writes a report next to it, named with `-report` before the extension.
The report shows how much data the rules select and ends with the key.
The rules take effect once the key from the latest report is added as a `CNF` line; a key older than 7 days is refused.
Until then the root works with the last confirmed rules, or syncs nothing.
The filter can only narrow the `rules` of the root.
In an upload-only root the report also shows what would be moved to the Box trash.
When Box cannot be reached, such a report has no key, and a `CNF` line that is in the file at that time never counts: it has to be deleted, the file saved, and the line added again from the report with the key.
After an upgrade from 0.10 or older every filter file needs a new confirmation; until then the root syncs nothing.
A path the rules leave out stops syncing; nothing is deleted, except in an upload-only root, see **UPLOAD-ONLY ROOTS**.

# EXIT STATUS

- `0`: Success.
- `1`: An error, or a failed check in `dry-run`.

# ENVIRONMENT

- `RUST_LOG`: Log filter, for example `boxyncd=debug`. It overrides `-v`.

# FILES

- `~/.config/boxyncd/config.toml`: The configuration.
- `~/.local/share/boxyncd/tokens.json`: The OAuth tokens.
- `~/.local/share/boxyncd/sync.db`: The sync state.
- `~/.config/systemd/user/boxyncd.service`: The unit written by `service install` on Linux.

# EXAMPLES

A configuration with one sync root:

```toml
[[sync]]
local_path = "/home/user/BoxSync"
box_folder_id = "0"
rules = ["INC *", "EXC *.tmp", "EXC .git", "EXC node_modules"]
```

First start:

```sh
boxyncd auth
boxyncd dry-run
boxyncd service install
```

# AUTHORS

Tobias Oetiker <tobi@oetiker.ch>,
Claude (Anthropic).

# REPORTING BUGS

<https://github.com/oposs/boxyncd/issues>

# COPYRIGHT

Copyright (c) 2026 OETIKER+PARTNER AG.
Released under the MIT licence, see
<https://github.com/oposs/boxyncd/blob/main/LICENSE>.

# SEE ALSO

Project home: <https://github.com/oposs/boxyncd>

Documentation: <https://oposs.github.io/boxyncd>

**systemctl**(1), **journalctl**(1)
