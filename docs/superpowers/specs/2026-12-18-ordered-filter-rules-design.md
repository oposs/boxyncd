# Ordered filter rules: design

Date: 2026-12-18. Short design for a small change to the sync filter
(see `2026-12-11-sync-filter-file-design.md`).

## Intent

The people who edit a filter file should be able to build the selection
step by step: start from nothing, add folders, cut holes in them, and add
a folder back inside a hole. The file then reads like a recipe and can
express exceptions inside exceptions, which the current unordered
INC/EXC sets cannot.

    EXC **                    # start: nothing
    INC Projects              # add all projects
    EXC Projects/Archive      # ...but not the archive
    INC Projects/Archive/2026 # ...except this year

`config.toml` follows the same logic, so admins and users learn one
language.

## Goals

- Rules are read top to bottom; the **last rule that matches a path
  decides** whether it syncs. A path no rule matches does not sync.
- A pattern matches a path or any of its parent folders (the current
  glob semantics, unchanged). So `INC Projects` selects everything below
  `Projects`, and a later rule can still override any part of it.
- `config.toml` gets one ordered list per `[[sync]]` root:
  `rules = ["INC *", "EXC *.tmp", "EXC .git"]`, default `["INC *"]`.
- After the upgrade every filter file must be checked again under the new
  logic before its root syncs.

## Non-goals

- No deletions because of a rule change (unchanged behaviour).
- No gitignore-style limit that a path below an excluded folder cannot be
  included again; the walk enters such folders when a later INC needs it.

## Anti-goals

- An old confirmation applied silently under the new logic.
- An old `config.toml` that changes what it selects, or stops loading.

## Constraints

- The filter file can still only narrow what `config.toml` allows.
- Fixed exclusions stay outside the ordered lists and cannot be
  overridden: the local trash folder, the filter file, its report and the
  alert files.

## Approaches

Config format (user picked A):
- **A, one list with the filter-file words** (`rules = ["INC …", "EXC …"]`).
  One parser and one language for both places.
- B, a TOML table per rule (`[[sync.rule]] inc = "…"`): longer, a second
  syntax for the same thing.
- C, `config.toml` points to a rules file: one more file per root to look
  after.

Transition (user picked "force a recheck"):
- **Pause**: the key calculation gets a version mark, so every old `CNF`
  key is invalid, and the stored confirmed rules are dropped. Each root
  with a `filter_file` gets a new report and syncs nothing until the new
  key is confirmed.
- Keep the old selection (stored rules reordered INC-first) until
  confirmation: rejected, because nobody would be made to recheck.

## Decided

- Old `include`/`exclude` keys keep working: they are read as all
  `include` patterns as `INC` lines, then all `exclude` patterns as `EXC`
  lines. That order gives the same result under the new logic as today.
  Setting `rules` together with `include` or `exclude` is a config error
  naming the root.
- A path syncs only if the config rules select it, the confirmed
  filter-file rules (if any) select it, and no fixed exclusion hits it.
- A folder that its rules do not select is still walked when an INC rule
  after the last rule that matches the folder could match below it.
  (A matching EXC covers everything below the folder, so an INC before it
  cannot bring anything back.)
- The template shows the example above as comments.
- Docs: man page (`FILTER FILE`, `[[sync]]`), `docs/src/guide/configuration.md`,
  example config, `CHANGES.md`. The changelog entry must say that every
  root with a `filter_file` stops syncing after the upgrade until its new
  report is confirmed.

## Left to the builder

- How the version mark enters the key, and the migration that drops the
  stored confirmed rules.
- Whether the report shows which line decided for a sample of paths;
  the report must at least state that the lines are read top to bottom.
- Internal shape of the rule list (one ordered list replacing
  `include_layers` and `file_excludes` in `PathFilter`).
- Whether loading an old `include`/`exclude` config logs a hint to move
  to `rules`.
