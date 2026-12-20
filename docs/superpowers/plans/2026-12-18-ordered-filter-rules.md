# Ordered Filter Rules Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** INC/EXC rules in the filter file and in `config.toml` are read top to bottom and the last matching rule decides; every existing filter confirmation must be redone after the upgrade.

**Architecture:** A new `util::rules` module owns the rule line, its parser and an ordered `RuleList` that answers "selected?" and "could something below this folder be selected?". `PathFilter` becomes a stack of `RuleList` layers (config, then confirmed filter file) plus fixed exclusions. A version mark in the key and a migration that clears stored filter state force the recheck.

**Tech Stack:** Rust 2024, serde/toml, sqlx (SQLite migrations in `migrations/`), sha2.

**Spec:** `docs/superpowers/specs/2026-12-18-ordered-filter-rules-design.md`

## Global Constraints

- Last matching rule decides; a path no rule matches does not sync.
- A pattern matches a path or any of its parent folders (`util::glob::Pattern::matches`, unchanged).
- Config key `rules`, list of `"INC <pattern>"` / `"EXC <pattern>"` strings, default `["INC *"]`.
- Old `include`/`exclude` read as all include patterns as INC, then all exclude patterns as EXC. `rules` together with `include` or `exclude` is an error naming the root.
- The filter file can only narrow the config rules. Fixed exclusions (local trash folder, filter file, report, alert files) cannot be overridden by any rule.
- After the upgrade every root with a `filter_file` syncs nothing until the new key is confirmed.
- Build and test with at most 4 cores: `CARGO_BUILD_JOBS=4 cargo test -- --test-threads=4`. Gates before each commit: `cargo fmt`, `cargo clippy -- -D warnings`, `cargo test`.
- English for code and comments. CHANGES.md entries follow the user's changelog rules (effect, not implementation; max three sentences).

## Review Focus

1. An existing `config.toml` with `include`/`exclude` selects exactly what it selected before (Task 2, `legacy_keys_keep_their_selection`).
2. A filter file confirmed under 0.10 keeps its old `CNF` line after the upgrade: the root must be WAITING and a new report with a different key must appear (Task 3, `upgrade_forces_recheck`).
3. A hole inside a hole: `EXC **`, `INC A`, `EXC A/old`, `INC A/old/keep` must sync `A/old/keep/f` on both sides, and `prune_pass_through` must keep `A/old` (Task 2, `hole_in_hole_walks_and_keeps_folder`).
4. A filter file with only EXC lines, or none, syncs nothing (Task 2, `exc_only_selects_nothing`).
5. A malformed config rule (`"INCLUDE x"`, `"INC"`, `"CNF abc"`) stops loading with a message naming the root and the entry (Task 2, `bad_config_rules_are_rejected`).

---

### Task 1: Ordered rule list

**Files:**
- Create: `src/util/rules.rs`
- Modify: `src/util/mod.rs` (add `pub mod rules;`), `src/sync/filter.rs` (move `enum Rule` out, `pub use crate::util::rules::Rule;`; `parse_filter` uses `parse_rule_line` for INC/EXC)

**Interfaces:**
- Produces:
  - `pub enum Rule { Inc(String), Exc(String) }` (moved unchanged, same derives).
  - `pub fn parse_rule_line(line: &str) -> Result<Rule, String>`: keyword case-insensitive, value trimmed, `\\` turned into `/`; errors `"unknown line: {line}"` / `"missing value: {line}"` (the texts `parse_filter` emits today). `CNF` is not a rule here: `parse_filter` handles CNF before calling it.
  - `#[derive(Debug, Clone)] pub struct RuleList` with `pub fn new(rules: &[Rule]) -> RuleList`, `pub fn selects(&self, path: &str) -> bool`, `pub fn may_select_below(&self, dir: &str) -> bool`, `pub fn probe_dirs(&self) -> Vec<String>` (probe dirs of the INC patterns only).

- [ ] **Step 1: Write the failing tests** in `src/util/rules.rs`:

```rust
#[test]
fn last_match_wins() {
    let l = list(&["EXC **", "INC Projects", "EXC Projects/Archive", "INC Projects/Archive/2026"]);
    assert!(l.selects("Projects/a.pdf"));
    assert!(!l.selects("Projects/Archive/2020/a.pdf"));
    assert!(l.selects("Projects/Archive/2026/a.pdf"));
    assert!(!l.selects("Other/a.pdf"));
}
#[test]
fn no_match_is_not_selected() {
    assert!(!list(&[]).selects("a"));
    assert!(!list(&["EXC *.tmp"]).selects("a.pdf"));
}
#[test]
fn may_select_below_looks_only_after_last_match() {
    let l = list(&["INC A/x", "EXC A", "INC A/old/keep"]);
    assert!(l.may_select_below("A"));          // INC A/old/keep comes after EXC A
    assert!(l.may_select_below("A/old"));
    assert!(!l.may_select_below("A/new"));     // INC A/x is overridden by EXC A
    assert!(!l.may_select_below("B"));
    assert!(list(&["INC *"]).may_select_below("B"));
}
#[test]
fn parse_rule_line_cases() {
    assert_eq!(parse_rule_line("inc  a\\b ").unwrap(), Rule::Inc("a/b".into()));
    assert_eq!(parse_rule_line("EXC *.tmp").unwrap(), Rule::Exc("*.tmp".into()));
    assert!(parse_rule_line("INCLUDE x").is_err());
    assert!(parse_rule_line("INC").is_err());
    assert!(parse_rule_line("CNF abc").is_err());
}
```
(`list` is a test helper: parse each string with `parse_rule_line`, then `RuleList::new`.)

- [ ] **Step 2: Run** `cargo test util::rules`. Expected: compile error (module missing).
- [ ] **Step 3: Implement `src/util/rules.rs`.** `RuleList` stores `Vec<(bool /*inc*/, Pattern)>`. `selects`: the last entry whose pattern matches is an INC. `may_select_below(dir)`: `selects(dir)`, or any INC entry *after* the last entry matching `dir` (all entries if none matches) has `could_match_below(dir)`. Move `Rule` here and re-export it from `sync::filter`; make `parse_filter` call `parse_rule_line` for non-CNF lines so the error texts stay as they are.
- [ ] **Step 4: Run** `cargo test`. Expected: all pass, including the existing `sync::filter` parser tests.
- [ ] **Step 5: Commit** `feat(filter): ordered rule list, last match wins`

### Task 2: `rules` in `config.toml` and ordered `PathFilter` layers

**Part A: config**

**Files:**
- Modify: `src/config.rs` (`SyncRoot`, `validate`, tests), `config/boxyncd.example.toml`, `docs/manual.md` (`[[sync]]` keys, the sentence at line 89, EXAMPLES), `docs/src/guide/configuration.md` (example, key list, patterns section), `CHANGES.md`

**Interfaces:**
- Consumes: `Rule`, `parse_rule_line` from Task 1.
- Produces: `SyncRoot.rules: Option<Vec<String>>`, `SyncRoot.include: Option<Vec<String>>`, `SyncRoot.exclude: Vec<String>` (unchanged), and `pub fn SyncRoot::rule_list(&self) -> Vec<Rule>`: `rules` parsed when set; otherwise INC for each `include` (default `["*"]`), then EXC for each `exclude`. `local_excludes()` is replaced by `pub fn fixed_local_excludes(&self) -> Vec<String>` returning only the trash pattern.

- [ ] **Step 1: Write the failing tests** in `src/config.rs`:

```rust
#[test]
fn rules_key_parses_in_order() {
    let r = root("rules=['INC *','EXC *.tmp','INC keep.tmp']");
    assert_eq!(r.rule_list(), vec![Rule::Inc("*".into()), Rule::Exc("*.tmp".into()), Rule::Inc("keep.tmp".into())]);
}
#[test]
fn default_rules_select_everything() {
    assert_eq!(root("").rule_list(), vec![Rule::Inc("*".into())]);
}
#[test]
fn legacy_keys_keep_their_selection() {
    let r = root("exclude=['*.tmp','Projects/old']\ninclude=['Projects','Docs']");
    assert_eq!(r.rule_list(), vec![Rule::Inc("Projects".into()), Rule::Inc("Docs".into()),
        Rule::Exc("*.tmp".into()), Rule::Exc("Projects/old".into())]);
    let l = RuleList::new(&r.rule_list());
    for (p, want) in [("Projects/a", true), ("Projects/old/a", false), ("Docs/x.tmp", false), ("Other/a", false)] {
        assert_eq!(l.selects(p), want, "{p}");
    }
}
#[test]
fn bad_config_rules_are_rejected() {
    for bad in ["rules=['INCLUDE x']", "rules=['INC']", "rules=['CNF abc']",
                "rules=['INC *']\ninclude=['*']", "rules=['INC *']\nexclude=['x']"] {
        let e = root(bad).validate().unwrap_err().to_string();
        assert!(e.contains("/s"), "{bad}: {e}");   // names the root (local_path of the helper)
    }
}
```
(Adapt the existing `root(...)` helper and the `root("").include` assertion at config.rs:366.)

- [ ] **Step 2: Run** `cargo test config::`. Expected: compile errors.
- [ ] **Step 3: Implement.** `validate` parses every `rules` entry with `parse_rule_line` and rejects mixing; the message names the root's `local_path` and the bad entry. `rule_list` may assume `validate` passed (skip unparsable entries). Update every `root.include` / `root.exclude` use outside `PathFilter` (`sync/mod.rs`, `filter_report.rs` test helpers) to set `rules` or keep using `exclude`/`include` as the legacy form.
- [ ] **Step 4: Docs.** Example config and guide show `rules = ["INC *", "EXC *.tmp", "EXC .git", "EXC node_modules"]` and explain top-to-bottom, last match wins, no match = not synced, with the four-line example from the spec. The manual lists `rules` and says `include`/`exclude` are the older form, read as all includes first, then all excludes. CHANGES.md `### New`: a `[[sync]]` root can list its patterns in order with `rules = ["INC …", "EXC …"]`, where the last matching line decides; `include` and `exclude` still work as before.
**Part B: `PathFilter` evaluates ordered layers** (same task, because `PathFilter::new` reads the config fields changed above and the crate does not compile in between).

**Files (Part B):** `src/sync/filter.rs` (`PathFilter`, tests), `src/sync/mod.rs` (only if call sites change), `src/sync/filter_report.rs` (test helper)

**Interfaces (Part B):**
- Consumes: `RuleList` (Task 1), `SyncRoot::rule_list`, `SyncRoot::fixed_local_excludes` (Part A).
- Produces: unchanged public API: `PathFilter::new(root, side)`, `with_rules(&FilterRules)`, `verdict`, `allows`, `prune_pass_through`, `probe_dirs`. Fields become `layers: Vec<RuleList>`, `fixed_excludes: PatternSet` (local side: trash pattern; remote side: empty), `control_files`.

- [ ] **Step 6: Write the failing tests** in `src/sync/filter.rs`:

```rust
#[test]
fn hole_in_hole_walks_and_keeps_folder() {
    let rules = parse_filter("EXC **\nINC A\nEXC A/old\nINC A/old/keep").rules;
    let f = PathFilter::new(&root_with(&["*"], &[], None), Side::Local).with_rules(&rules);
    assert_eq!(f.verdict("A/old", true), Verdict::PassThrough);
    assert_eq!(f.verdict("A/old/keep/f", false), Verdict::Sync);
    assert_eq!(f.verdict("A/old/x", false), Verdict::Skip);
    let mut l = vec![local("A", true), local("A/old", true), local("A/old/keep", true), local("A/old/keep/f", false)];
    let mut r = vec![];
    f.prune_pass_through(&mut l, &mut r);
    assert_eq!(lpaths(&l), ["A", "A/old", "A/old/keep", "A/old/keep/f"]);
}
#[test]
fn exc_only_selects_nothing() {
    let root = root_with(&["*"], &[], None);
    for text in ["", "EXC *.tmp"] {
        let f = PathFilter::new(&root, Side::Local).with_rules(&parse_filter(text).rules);
        assert!(!f.allows("a.pdf", false), "{text:?}");
    }
}
#[test]
fn file_cannot_widen_config() {
    let mut root = root_with(&[], &[], None);
    root.include = None; root.exclude = vec![];
    root.rules = Some(vec!["INC Projects".into()]);
    let f = PathFilter::new(&root, Side::Local).with_rules(&parse_filter("INC **").rules);
    assert!(f.allows("Projects/a", false));
    assert!(!f.allows("Other/a", false));
}
#[test]
fn trash_stays_excluded_against_inc() {
    let mut root = root_with(&["*"], &[], None);
    root.remote_trash_path = Some(".trash".into());
    let rules = parse_filter("INC .trash").rules;
    assert!(!PathFilter::new(&root, Side::Local).with_rules(&rules).allows(".trash/x", false));
    assert!(PathFilter::new(&root, Side::Remote).with_rules(&rules).allows(".trash/x", false));
}
```

- [ ] **Step 7: Run** `cargo test`. Expected: compile errors until Steps 3 and 8 are done, then FAIL only where the new tests are not met.
- [ ] **Step 8: Implement.** `verdict`: control file or fixed exclusion → `Skip`; every layer `selects` → `Sync`; folder and every layer `selects || may_select_below` → `PassThrough`; else `Skip`. `with_rules` pushes `RuleList::new(&rules.rules)`. `probe_dirs` collects `RuleList::probe_dirs` of all layers. Keep `root_with(include, exclude, ..)` as a legacy-form helper (it sets `include = Some(..)` only for a non-empty slice) so the existing tests keep their meaning.
- [ ] **Step 9: Run** the gates. Expected: all tests pass; existing tests unchanged (report any that had to change, with the reason).
- [ ] **Step 10: Commit** `feat(config,sync): ordered rules in config.toml and in the filter layers`

### Task 3: Force a recheck of every filter file

**Files:**
- Create: `migrations/20261218000000_recheck_sync_filters.sql`
- Modify: `src/sync/filter.rs` (`rules_key`, `HEADER`, `template_text`), `src/sync/filter_report.rs` (RULES AS READ section), `src/sync/filter_flow.rs` (test), `docs/manual.md` (FILTER FILE), `docs/src/guide/configuration.md` (filter file section), `CHANGES.md`

**Interfaces:**
- Consumes: Tasks 1-2.
- Produces: `rules_key` hashes `b"rules-v2\n"` before the local path. The migration:

```sql
-- Filter rules are read in order since 0.11; every confirmation must be redone.
UPDATE sync_filter_state SET confirmed_rules = NULL, confirmed_key = NULL,
  confirmed_at = NULL, reported_key = NULL, reported_at = NULL,
  reported_source_cnf = NULL, source_sha256 = NULL;
```

- [ ] **Step 1: Write the failing tests.**
  - `filter.rs`: `key_has_version_mark`: `rules_key(Path::new("/s"), &parse_filter("INC a").rules)` differs from the first 8 hex digits of SHA-256 over `"/s\nINC a"` (the old formula, computed in the test).
  - `filter.rs`: `template_explains_order`: `template_text` contains `"last line that matches"` and the commented lines `# EXC **`, `# INC Projects`, `# EXC Projects/Archive`, `# INC Projects/Archive/2026`; parsing it still yields no rules and no errors.
  - `filter_report.rs`: the report text for any rules contains `"Lines are read from top to bottom; the last line that matches a path decides."` under RULES AS READ.
  - `filter_flow.rs`: `upgrade_forces_recheck`: activate `"INC a"` with the fixture; run the migration SQL (`include_str!` of the new file) on the fixture's database pool (add a `pool()` accessor to the fixture if it has none); leave the filter file as it is, with its old `CNF` line; `process()`; then `local_filter()` is `RootFilter::Waiting`, and `report()` contains a key that differs from the old `CNF` value.
- [ ] **Step 2: Run** `cargo test`. Expected: the four new tests fail.
- [ ] **Step 3: Implement** the key prefix, the migration file, the template/HEADER text (replace "sync only paths that match one of the INC lines" / "never sync paths that match an EXC line" with the top-to-bottom wording; keep "Without any INC line nothing is synced."), and the report line.
- [ ] **Step 4: Docs.** Manual FILTER FILE: replace the INC/EXC bullets with the ordered meaning and the four-line example. Guide: same, plus "After an upgrade from 0.10 or older every filter file must be confirmed again." CHANGES.md `### Changed`, two entries:
  - The lines of a filter file are now read from top to bottom and the last line that matches a path decides, so a folder can be added back inside an excluded one. A file that lists `EXC` lines before `INC` lines may select other paths than before.
  - After the upgrade every sync folder with a `filter_file` stops syncing and `boxyncd status` shows `filter: WAITING for confirmation`. A new report is written next to each filter file; the folder syncs again once its new key is added as the `CNF` line.
- [ ] **Step 5: Run** the gates, plus `make man` to check the man page builds. Expected: all pass.
- [ ] **Step 6: Commit** `feat(filter)!: ordered rules need a new confirmation`
