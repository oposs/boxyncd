---
title: BOXYNCD
section: 1
header: boxyncd manual
footer: boxyncd
date: 2026-12-15
---

# NAME

boxyncd - bidirectional Box.com file sync daemon

# SYNOPSIS

**boxyncd** [**-c** *config*] [**-v**...] *command*

**boxyncd** **resume** [**--from-box**] [*target*]

**boxyncd** **service** **install**|**uninstall**|**status**|**log**

# DESCRIPTION

**boxyncd** keeps local folders in sync with folders on Box.com.
It compares each file on the local side and on Box with the state of the last sync, stored in an SQLite database, and uploads, downloads, deletes or creates a conflict copy accordingly.

While running, it watches the local folders for changes and reads the Box event stream.
A full sync of every root runs at start and then every `full_sync_interval_secs`.

When both sides changed a file differently, the local file keeps its name and the Box version is saved next to it as `<name> (Conflicted Copy <date> <time>)<ext>`.

A sync root whose local folder vanishes or is emptied while files are tracked in it is suspended.
A suspended root sends no deletions to Box.
The alert goes to the log, to `boxyncd status` and to `00-BOXYNCD-ALERT.txt` in the Box folder, until **boxyncd resume** releases the root.

# COMMANDS

- `auth`: Open the browser for the Box.com OAuth login and store the tokens.
- `start`: Run the sync daemon in the foreground.
- `status`: Print the tracked files, the sync roots, their state, errors and the last sync times. A root with a `filter_file` shows `filter: ACTIVE (key …, confirmed …)` or `filter: WAITING for confirmation in <path>`.
- `sync-now`: Process the filter files, run one full sync of every root and exit.
- `dry-run`: Check the config, the tokens, the connection to Box and the access to each Box folder, and list the actions a sync would take, without changing anything.
- `resume [--from-box] [target]`: Resume a suspended root, selected by local path or index; without *target*, every suspended root. Without `--from-box` every tracked file must be back locally. With `--from-box` missing files are downloaded again; this is refused while a present file has local edits.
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
- `rules`: Ordered list of `"INC <pattern>"` and `"EXC <pattern>"` lines. Default `["INC *"]`.
- `include`, `exclude`: Older form of `rules`, read as one `INC` line per `include` pattern (default `*`) followed by one `EXC` line per `exclude` pattern. A root sets either `rules` or these.
- `filter_file`: Relative path of a file below `local_path` in which the users of the folder choose what syncs.
- `remote_trash_path`: Folder that receives local copies of files deleted on Box, instead of deleting them. Absolute or relative to `local_path`.
- `remote_trash_days`: Days a file stays in `remote_trash_path`. Default 30.

The lines of `rules` are read from top to bottom; the last line that matches a path decides whether it syncs.
A path no line matches does not sync.
A pattern without `/` matches at any depth; a pattern with `/` is anchored at the top of `local_path`.
`*` and `?` match within one path segment, `**` as a whole segment matches any number of segments.
A pattern that matches a folder covers everything in it.
Patterns are case-sensitive.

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
After an upgrade from 0.10 or older every filter file needs a new confirmation; until then the root syncs nothing.
A path the rules leave out stops syncing; nothing is deleted.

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
