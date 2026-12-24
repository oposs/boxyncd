# Changelog

## [Unreleased]

### New

- A `[[sync]]` root can set `direction = "upload"`: the local folder is the master, and boxyncd never changes or deletes a local file because of Box. Changes made on Box are undone: an edited or deleted file is uploaded again, and anything inside the rules that exists only on Box is moved to the Box trash, also on the first sync. Such a root does not sync while its Box folder is the same as, contains or lies inside the Box folder of another root, and boxyncd refuses a config in which its `local_path` overlaps in the same way with the `local_path` or `remote_trash_path` of a two-way root.
- An upload-only root with a `filter_file` also moves the Box items that the rules leave out to the Box trash. It syncs nothing until the key from the report is added as the `CNF` line, and a change of `direction`, `box_folder_id` or the `config.toml` rules needs a new key.
- `boxyncd resume --accept-missing <path>` resumes a suspended upload-only root whose files were deleted on purpose. It prints how many files and folders are missing and the first ten, and the sync that follows deletes those inside the rules on Box. It is refused while the local folder is missing or empty, but a file system that is not mounted below that folder is not detected.

### Changed

- `boxyncd dry-run` shows the path of the item for each `del-remote` line. Before, it showed the Box ID.
- The `boxyncd resume --from-box` hint in `boxyncd status` and in a refused `boxyncd resume` now names the folder of the root. Without it, the command resumes every suspended root. Paths with spaces or other special characters, also the one after `-c`, are quoted in these hints.

### Fixed

- The next full sync deleted the `(Conflicted Copy …)` file that boxyncd had written for a conflict, and deleting that copy yourself could delete the original file on Box. The copy is now a new local file: it is uploaded under its own name and stays until you delete it. This also applies to copies that an older version wrote.
- After a conflict, the local version was not uploaded until the next edit, and a change of the file on Box before that replaced it without a conflict copy. The next full sync now uploads it under the original name, and the version from Box stays as the conflict copy. For conflicts from an older version that are still open, the first full sync compares both versions again and can write one more copy.
- A synced file or folder that was replaced by a symbolic link, or by a special file such as a socket, was deleted on Box. In a folder that syncs both ways it now stays on Box, nothing is downloaded in its place, and the log and `boxyncd dry-run` name the path. When you remove the link, the item counts as deleted and is deleted on Box.
- When a file changed on Box while boxyncd was downloading it, the newer version was not downloaded, and the next local edit replaced it on Box without a conflict copy. The next sync now finds the newer version.
- When a file of 20 MiB or more was edited here and a newer version arrived on Box during the sync, the upload replaced the Box version without a conflict copy. Box now refuses such an upload, as it already did for smaller files, and the log shows `etag mismatch`. The next full sync writes the conflict copy, or uploads the local file again for an upload-only root.
- A download whose content does not match the checksum that Box gives for the file was saved and counted as synced. boxyncd now writes nothing, logs `does not have the checksum that Box gives for it`, and tries again in the next full sync.
- In a sync folder with `remote_trash_path`, a file restored from the Box trash was deleted on Box again. It is now downloaded. A file put back locally at its old path was moved to `remote_trash_path` a second time, and is now uploaded.
- An edit made to a file while boxyncd was syncing could stay unsynced, and a later change of the file on Box then overwrote it without a conflict copy. A download or a delete on Box could also replace or remove a file that was edited in the meantime. Such edits are now kept and synced at the latest by the next full sync.
- `boxyncd resume` accepted a folder in which a synced file or folder had been replaced by a symbolic link, and the sync after it deleted that item on Box. The command now refuses, as it also does when a folder has taken the place of a file or when a synced path cannot be read, and lists the first ten missing paths.
- When a folder inside a sync folder was replaced by a symbolic link, boxyncd wrote downloads into the folder behind the link and deleted synced files there after a delete on Box. After `boxyncd resume --from-box`, the second full sync deleted the replaced folder on Box. boxyncd no longer changes or uploads anything behind such a link, and the log and `boxyncd dry-run` name the link.
- A local file that could not be read, for example after a disk error or a change of its permissions, was deleted on Box, or replaced by the version from Box when that had changed. boxyncd now leaves the file and its copy on Box alone and logs `cannot read the local path, it and its copy on Box are left as they are`.
- When the file system of a sync folder was unmounted while a sync was running, boxyncd deleted the files of the folder on Box or wrote downloaded files into the empty mount point, after which the next full sync deleted the other files on Box. It now stops with `local folder is empty or missing after reading it` or `local folder became empty or went away during the sync` in the log. The next full sync continues if the file system is mounted again, and suspends the root if the folder is still empty.
- When the file system of a sync folder was not mounted and the empty mount point held only a symbolic link or a special file such as a socket, boxyncd deleted the files of the folder on Box. Such a folder now counts as empty, so the root is suspended.
- A file saved in a folder that had been moved out of the sync folder on Box was uploaded into the moved folder, and the next full sync deleted the local file. New files and folders now wait for a full sync, which creates the folder again at its old place and uploads them, also when the folder was renamed or moved inside the sync folder. While something in the old folder cannot be read or deleted locally, they keep waiting and the log shows `not sent to Box yet`.
- Files edited while boxyncd was not running lost the time of the edit in the next full sync: they got the modification time of the version before, on this computer or on Box. Both copies now keep the time of the edit.
- A `[[sync]]` root with its `filter_file` in a subfolder, such as `share/boxyncd-filter.txt`, was suspended after its last file was deleted on Box or when the first download of its first sync failed. It now keeps syncing as long as that subfolder exists. A root that was suspended for this reason syncs again after `boxyncd resume`.
- `boxyncd dry-run` listed a `del-remote` line for every synced file when the local folder of a `[[sync]]` root was empty, although a sync suspends such a root. It now shows `Sync preview:  FAIL` with `local folder is empty or missing after reading it`.
- The cleanup of `remote_trash_path` removed empty folders outside the trash when a symbolic link in the trash pointed to their parent folder. Links are no longer followed, and an expired link whose target is gone is now removed from the trash.
- A missing sync folder was created again when all files boxyncd had synced in it were in `remote_trash_path`. boxyncd now creates the folder only for a root in which it tracks no file or folder, also not in `remote_trash_path`.
- `boxyncd dry-run` before the first sync showed `Sync preview:  FAIL (Failed to fetch sync entries … no such table: sync_entries)` for a `[[sync]]` root. It now lists the actions of the first sync.
- `boxyncd dry-run` showed `up to date` for a `[[sync]]` root that waits for the confirmation of its `filter_file` and syncs nothing. It now says that the root waits and shows the path of the report.
- `boxyncd start` ended with `Failed to watch root` after the first sync when the local folder of one `[[sync]]` root was missing, so no root synced. It now logs `local folder is missing` and syncs the other roots. The folder is watched once a full sync finds it with content.
- A delete on Box that failed did not show in `boxyncd status`. It is now listed under `Recent errors`.
- `boxyncd status` showed `filter: ACTIVE` for a confirmation that no longer counts, such as one made by an older version, while the folder did not sync. It now shows `filter: WAITING for confirmation`, and the filter report says `NOT ACTIVE (waiting for confirmation)`.

## 0.11.0 - 2026-12-20

### New

- A `[[sync]]` root can list its patterns in order with `rules = ["INC …", "EXC …"]`. The last line that matches a path decides whether it syncs, so a folder can be added back inside an excluded one. `include` and `exclude` still work and select the same paths as before.
- At start, boxyncd logs a warning for a `[[sync]]` root whose rules have no `INC` line, because such a root syncs nothing. For a root that still uses `include` and `exclude` it logs the `rules` line that selects the same paths.

### Changed

- After the upgrade every sync folder with a `filter_file` stops syncing, and `boxyncd status` shows `filter: WAITING for confirmation`. A new report is written next to each filter file, and the folder syncs again once the new key from that report is added as the `CNF` line.
- The `INC` and `EXC` lines of a filter file are now read from top to bottom, and the last line that matches a path decides, so a folder can be added back inside an excluded one. A file with an `EXC` line above an `INC` line may select other paths than before. The template and the report explain the new order, and the report says when the comments in the file still come from an older template.

## 0.10.0 - 2026-12-15

### New

- boxyncd installs from `.deb` and `.rpm` packages in the oposs package registry on gitea.oetiker.ch, from Homebrew (`brew tap oposs/boxyncd`) and with `mise use -g github:oposs/boxyncd`. The README lists the commands.
- Releases carry archives for macOS on Intel and Apple Silicon. On macOS, `boxyncd service install`, `uninstall`, `status` and `log` stop with `boxyncd service is not supported on macos`; start `boxyncd start` from your own service manager there.
- `man boxyncd` shows the manual; the archives and packages carry it.

### Fixed

- boxyncd uses rustls 0.23.49. The rustls versions before it could accept TLS 1.3 handshake messages across encryption levels, show TLS secrets in debug logs, allocate up to 1 GiB on a crafted certificate, and drop the post-quantum key share after a forged server answer.
- On a build made on macOS with `SOURCE_DATE_EPOCH` set, `boxyncd --version` showed an empty build date. The build date is now the same on every system and is given in UTC.

## 0.9.0 - 2026-12-14

### New

- A `[[sync]]` root can set `filter_file`, the name of a file in the shared folder where its users list what syncs with `INC` and `EXC` lines. boxyncd writes a report next to it that shows how much data the rules select, and the root syncs nothing until the key from the report is added to the file as a `CNF` line. A key from a report older than 7 days is refused.
- `[[sync]]` roots take `include` patterns, default `["*"]`. A path syncs if it matches an `include` pattern and no `exclude` pattern.
- `boxyncd status` shows `filter: ACTIVE (key …, confirmed …)` or `filter: WAITING for confirmation in <path>` for each root with a `filter_file`, and `boxyncd sync-now` processes the filter files first.
- Local file names that are not valid UTF-8 (for example Latin-1 names on an old Samba share) now sync to Box under their UTF-8 form, and the local file keeps its name. Before, such a file never uploaded and the log repeated `Cannot open … No such file or directory` on every sync. The new `general.legacy_filename_charset` setting selects `latin1` (default), `iso-8859-15` or `windows-1252`.
### Changed

- The project moved to https://github.com/oposs/boxyncd and its documentation to https://oposs.github.io/boxyncd.
- The release archives no longer contain `boxyncd.service`; `boxyncd service install` writes the unit itself.
- `exclude` patterns with a folder in front of `**`, such as `node_modules/**`, now match only at the top of the sync folder. Use `node_modules` or `**/node_modules/**` to match at any depth. `*` no longer matches across `/`, so `a*b` no longer excludes `a/x/b`.
- When a folder is deleted on one side, boxyncd now deletes only the files it synced inside it and removes the folder only once it is empty. Files boxyncd does not sync (for example `exclude` matches) and files changed since the last sync stay, and the log shows `folder kept: it still holds files` (`folder kept on Box: it still holds files` on Box); a file changed locally in a folder deleted on Box is uploaded to Box again, into a new folder of the same name. Before, the whole folder was deleted with everything in it, locally and on Box.
- A full sync no longer creates a folder on the other side when the folder holds only files boxyncd does not sync (for example `exclude` matches); before, it appeared there empty. A folder created while boxyncd runs still appears on the other side at once. A folder kept after a delete on the other side therefore stays on its own side.
- `boxyncd service install` now makes the service wait for the sync folders to be mounted. The systemd unit gets a `RequiresMountsFor=` line for each `[[sync]]` `local_path`, and the SMF manifest on illumos depends on `svc:/system/filesystem/local:default`. Before, boxyncd could start ahead of the mount, find its folder empty and suspend the sync root; run `boxyncd service install` again to get the new dependency.

### Fixed

- While a sync root was suspended or its file system was not mounted, a change to a synced file on Box could delete that file or folder on Box, or create folders in the empty mount point. Changes reported by Box now get the same check as local changes: a suspended root ignores them, and a root whose folder is empty or missing is suspended.
- When the file system of a sync folder was unmounted, or the folder deleted, while boxyncd ran, the root was suspended only at the next periodic full sync, and once the folder was back boxyncd saw no local changes in it until restarted. boxyncd now syncs that root at once, which suspends it, and watches the folder again after the next full sync that finds files in it.
- A file or folder deleted on this computer came back from Box on the next sync when Box had refused the delete with a 409 answer. boxyncd now keeps such an item in its records and the log shows the message from Box.
- A file matching `exclude` was still uploaded to Box when it was saved while boxyncd was running, and downloaded when it changed on Box. Such files now stay out of the sync in both cases.
- A file saved in a folder that does not exist on Box yet failed with `Cannot resolve parent Box folder ID`. boxyncd now creates the folder on Box first.
- A `remote_trash_path` with more than one folder level, such as `.trash/sub`, was synced to Box. It is now excluded like a single-level trash folder.
- `00-BOXYNCD-ALERT.txt`, `boxyncd status` and the log told users to run `boxyncd resume` even when the daemon runs with `-c <config>`, so the command looked at the wrong config. These hints now include the `-c` option the daemon was started with.
- When the network was not up yet, the log showed `could not upload alert file to Box` and the alert never reached Box. boxyncd now tries again on each sync pass until the Box copy is in place.
- A suspended sync root whose folder had vanished was re-created to hold `00-BOXYNCD-ALERT.txt`, and on a mount point whose file system was not mounted that new folder made the later mount fail. A root suspended because its folder is empty or missing now gets the alert on Box, in the log and in `boxyncd status` only. A local copy of the alert is written only into a folder that still holds files of its own.
- Reading a file or listing a folder in a sync folder, for example when Samba served it to a client, made boxyncd log `targeted local sync` for paths nobody had changed and check each one against its records. Reads and folder listings are now ignored; a file opened for writing and closed unchanged still gets a quick check.
- When many files changed at once and the system dropped change notifications, boxyncd missed those changes until the next periodic full sync. It now logs `local watcher lost events, running a full sync` and syncs the whole `[[sync]]` root at once.

## 0.8.0 - 2026-07-23

### New

- Vanished-root safety guard: if a sync root's local folder goes missing or empty
  while boxyncd still tracks its contents (e.g. the folder was deleted or a disk
  is unmounted), the root is **suspended** instead of propagating a mass delete
  to Box. A `00-BOXYNCD-ALERT.txt` breadcrumb is written locally and to Box, and
  syncing for that root pauses until you run `boxyncd resume` (after fully
  restoring the folder) or `boxyncd resume --from-box` (re-download everything
  from Box). Other roots are unaffected. Neither recovery mode ever deletes Box content.
### Changed

- Raise minimum supported Rust version to 1.94 (required by `sqlx` 0.9)
- Upgrade dependencies to latest stable: `reqwest` 0.12 → 0.13, `sqlx` 0.8 → 0.9, `toml` 0.8 → 1, `rand` 0.9 → 0.10, `sha1` 0.10 → 0.11, `notify` 7 → 8, `notify-debouncer-mini` 0.5 → 0.7, plus semver-compatible updates across the lockfile
- Switch the TLS crypto backend from `ring` to `rustls-graviola` (pure-Rust, formally-verified assembly — no C compiler needed for TLS). The Graviola provider is installed as the process-wide rustls default at startup
- TLS trust anchors now come from the operating system's certificate store (via `rustls-platform-verifier`) instead of a bundled root set; hosts must have system CA certificates installed

### Fixed

## 0.7.1 - 2026-02-20

### Fixed

- Fix `service install` ignoring `-c` config path flag (the generated service definition now embeds the custom config path)
## 0.7.0 - 2026-02-20

### New

- Add illumos SMF (Service Management Facility) support for `boxyncd service` subcommands, selected at compile time alongside the existing systemd backend
### Changed

### Fixed

## 0.6.2 - 2026-02-20

### Changed

- Release workflow now waits for CI to pass before proceeding (3 min timeout)
- Replace shell scripts with `actions/github-script` for GitHub API interactions in release workflow
### Fixed

- Fix versioned docs not deploying on release (tag pushes from `GITHUB_TOKEN` are suppressed by GitHub; use `workflow_dispatch` instead)

## 0.6.1 - 2026-02-19

### Fixed

- Fix timestamp consolidation not applying to files synced before v0.6.0 (retroactive fixup on first full sync)
## 0.6.0 - 2026-02-19

### New

- Sync file timestamps between local and Box: downloads now preserve the remote `content_modified_at` as the local mtime, and initial consolidation picks the older timestamp pushing it to whichever side is newer
### Changed

### Fixed

## 0.5.0 - 2026-02-17

### New

- Add optional local trash bin for remote-initiated deletions: when a file is removed on Box, the local copy is moved to a configurable trash directory (`remote_trash_path`) instead of being permanently deleted, with automatic cleanup after a configurable retention period (`remote_trash_days`)
### Changed

### Fixed

- Fix targeted sync using file API endpoint for folders, causing cascading deletions when a directory's ctime changed
- Fix transient SHA1 failures (locked files, I/O errors) being treated as file-not-found, which could trigger remote deletion
- Fix targeted sync processing items in arbitrary order, causing child uploads to fail when parent directory not yet created

## 0.4.2 - 2026-02-16

### Fixed

- Fix Box API rate-limit errors killing sync: retry up to 5 times with backoff instead of failing immediately
## 0.4.1 - 2026-02-16

### Fixed

- Fix apparent hang when syncing large folder hierarchies (add per-folder progress logging, parallelize remote tree walk)

## 0.4.0 - 2026-02-12

### New

- Add `boxyncd dry-run` subcommand: validates config, auth, Box connectivity, folder access, and previews sync actions without making changes
- Add `db_path` option to `[general]` config section for custom database file location
### Changed

### Fixed

## 0.3.1 - 2026-02-12

### New

- Added illumos amd64 (`x86_64-unknown-illumos`) binary to release builds
### Changed

### Fixed

- Documentation version selector now defaults to the latest stable release instead of the dev version

## 0.3.0 - 2026-02-11

### New

- Show build date in `--version` output
### Changed

- Incremental sync now operates on individual files instead of walking entire trees, reducing inotify noise and API calls
- Example config shows how to find a Box folder's ID from its URL
- Change default full sync interval from 5 minutes to 1 day (real-time watchers handle changes)

### Fixed

- Fix panic on filenames with Unicode combining characters (e.g. `ä` as `a` + combining umlaut)
- Fix upload failures caused by nanosecond-precision timestamps rejected by Box API
- Show full error chain in action failure logs
- Fix remote event watcher crash when Box returns stream position as number instead of string
- Fix sync feedback loop: exact path-based echo suppression instead of time-based cooldown

## 0.2.2 - 2026-02-11

### New

- Embed Box app credentials at compile time via `BOX_CLIENT_ID`/`BOX_CLIENT_SECRET` env vars
- `boxyncd auth` works without a config file when built-in credentials are available
- Auto-create config file from built-in template when missing (interactive prompt)
- Add `Cross.toml` to pass credentials through to cross-compilation containers

### Changed

- `[auth]` section in config is now optional — release builds use built-in credentials
- Simplified onboarding: download binary, run `boxyncd auth`, configure sync roots
- Example config no longer includes `client_id`/`client_secret` fields

### Fixed

## 0.2.1 - 2026-02-11

## 0.2.0 - 2026-02-11

### New

- Add `boxyncd service install/uninstall/status/log` subcommands for systemd user service management
- Auto-detect and set D-Bus environment variables so `systemctl --user` works in SSH sessions
- Warn when lingering is not enabled (needed for start-at-boot and surviving logout)
- Generate systemd unit file dynamically using the current binary path
### Changed

- Installation docs now point to GitHub Releases instead of compile-from-source instructions
- Document conflict resolution behavior: local keeps original filename, remote saved as timestamped conflict copy
- Add delete-vs-edit and delete-vs-delete edge cases to sync action table

### Fixed

- Fix `versions.json` writing string `"null"` instead of JSON `null` when no releases exist
- Fix `generate-redirect` script failing under `set -euo pipefail` when `latest` is JSON `null`

## 0.1.0 - 2026-02-11

### New

- Initial release
- Bidirectional Box.com file sync with three-way merge algorithm
- Real-time local monitoring via inotify and remote monitoring via Box event stream
- Conflict detection and resolution with timestamped conflict copies
- Multiple sync root support
- OAuth authentication flow
- Versioned documentation deployment to GitHub Pages
- CI/CD with binary-only releases for x86_64 and aarch64 Linux
