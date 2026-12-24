//! One path filter for the full tree walks: include patterns, exclude
//! patterns and the control files the daemon manages itself.

use std::fmt::Write as _;
use std::path::Path;

use chrono::{DateTime, Duration, Utc};
use sha2::{Digest, Sha256};

use crate::config::{Direction, SyncRoot};
use crate::sync::reconciler::{LocalEntry, RemoteEntry, is_alert_path};
use crate::util::glob::PatternSet;
use crate::util::path::LegacyCharset;
pub use crate::util::rules::Rule;
use crate::util::rules::{RuleList, parse_rule_line};

/// How long a report key stays valid for confirmation.
pub const CONFIRMATION_MAX_AGE_DAYS: i64 = 7;

/// The canonical text of one rule: `INC <v>` or `EXC <v>`.
fn rule_line(rule: &Rule) -> String {
    match rule {
        Rule::Inc(v) => format!("INC {v}"),
        Rule::Exc(v) => format!("EXC {v}"),
    }
}

/// The INC/EXC lines of a filter file, in file order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FilterRules {
    pub rules: Vec<Rule>,
}

impl FilterRules {
    /// Canonical text: `INC <v>` / `EXC <v>` lines in file order, joined by newline.
    pub fn normalized(&self) -> String {
        self.rules
            .iter()
            .map(rule_line)
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Inverse of `normalized`; lines that are not INC/EXC are ignored.
    pub fn from_normalized(s: &str) -> FilterRules {
        let rules = s
            .lines()
            .filter_map(|l| {
                if let Some(v) = l.strip_prefix("INC ") {
                    Some(Rule::Inc(v.to_string()))
                } else {
                    l.strip_prefix("EXC ").map(|v| Rule::Exc(v.to_string()))
                }
            })
            .collect();
        FilterRules { rules }
    }
}

/// A problem on one line of a filter file (1-based).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LineError {
    pub line: usize,
    pub message: String,
}

#[derive(Debug, Clone)]
pub struct ParsedFilter {
    pub rules: FilterRules,
    /// The confirmation key, lower-cased.
    pub cnf: Option<String>,
    pub errors: Vec<LineError>,
    /// The comments come from the template of boxyncd 0.10 or older, which
    /// describes the unordered reading of INC and EXC.
    pub old_header: bool,
    /// The comments hold what the template says about a two-way root, or
    /// about an upload-only one.
    pub two_way_header: bool,
    pub upload_header: bool,
}

/// Turn the bytes of a filter file into text: BOM stripped, UTF-8 kept,
/// anything else read as `charset`; UTF-16 is refused.
pub fn decode_filter_bytes(bytes: &[u8], charset: LegacyCharset) -> Result<String, LineError> {
    if bytes.starts_with(&[0xFF, 0xFE]) || bytes.starts_with(&[0xFE, 0xFF]) {
        return Err(LineError {
            line: 1,
            message: "file is UTF-16; save it as UTF-8".into(),
        });
    }
    let bytes = bytes.strip_prefix(&[0xEF, 0xBB, 0xBF][..]).unwrap_or(bytes);
    Ok(match std::str::from_utf8(bytes) {
        Ok(s) => s.to_string(),
        Err(_) => charset.decode(bytes),
    })
}

pub fn parse_filter(text: &str) -> ParsedFilter {
    let mut out = ParsedFilter {
        rules: FilterRules::default(),
        cnf: None,
        errors: Vec::new(),
        old_header: text.contains(OLD_HEADER_LINE),
        two_way_header: text.contains(TWO_WAY_HEADER_LINE),
        upload_header: text.contains(UPLOAD_HEADER_LINE),
    };
    for (i, raw) in text.split('\n').enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut err = |message: String| {
            out.errors.push(LineError {
                line: i + 1,
                message,
            });
        };
        let (keyword, value) = match line.split_once(char::is_whitespace) {
            Some((k, v)) => (k, v.trim()),
            None => (line, ""),
        };
        if !keyword.eq_ignore_ascii_case("CNF") {
            match parse_rule_line(line) {
                Ok(rule) => out.rules.rules.push(rule),
                Err(message) => err(message),
            }
            continue;
        }
        if value.is_empty() {
            err(format!("missing value: {line}"));
        } else if out.cnf.is_some() {
            err("more than one CNF line".into());
        } else {
            out.cnf = Some(value.to_lowercase());
        }
    }
    out
}

/// The confirmation key: first 8 hex digits of SHA-256 over a version mark,
/// the root's local path and the normalised rules. The version mark changed
/// when the rules began to be read in order, so keys confirmed for the old
/// reading no longer count.
pub fn rules_key(local_path: &Path, rules: &FilterRules) -> String {
    let mut h = Sha256::new();
    h.update(b"rules-v2\n");
    h.update(local_path.display().to_string().as_bytes());
    h.update(b"\n");
    h.update(rules.normalized().as_bytes());
    short_hex(h)
}

/// The confirmation key of a root's filter file. For an upload-only root it
/// also covers the direction, the Box folder and the rules in `config.toml`:
/// they decide what is moved to the Box trash, so a change of them needs a new
/// confirmation.
/// For a two-way root it is `rules_key`.
pub fn root_rules_key(root: &SyncRoot, rules: &FilterRules) -> String {
    if !root.is_upload_only() {
        return rules_key(&root.local_path, rules);
    }
    let mut h = Sha256::new();
    // Each part carries its length, so that text moving from one part to the
    // next gives another key.
    let mut part = |text: &str| {
        h.update(format!("{}\n", text.len()));
        h.update(text);
    };
    part("rules-v2");
    part(&root.local_path.display().to_string());
    part("direction=upload");
    part(&root.box_folder_id);
    let config_rules = root.rule_list();
    part(&config_rules.len().to_string());
    for rule in &config_rules {
        part(&rule_line(rule));
    }
    part(&rules.normalized());
    short_hex(h)
}

/// The first 8 hex digits of a finished hash.
fn short_hex(h: Sha256) -> String {
    h.finalize()
        .iter()
        .take(4)
        .fold(String::with_capacity(8), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

/// A comment line only the template of boxyncd 0.10 and older carries.
const OLD_HEADER_LINE: &str = "sync only paths that match one of the INC lines";

/// Text only `header_effect` of a two-way root carries.
const TWO_WAY_HEADER_LINE: &str = "Nothing is ever deleted because of this file";

/// Text only `header_effect` of an upload-only root carries.
const UPLOAD_HEADER_LINE: &str = "Paths these lines leave out are moved to the Box trash";

const HEADER: &str = "\
# Which files of this shared folder are synced with Box.
#
# Lines starting with # are notes and are ignored. The lines that count are:
#   INC <pattern>   sync the paths that match
#   EXC <pattern>   do not sync the paths that match
#   CNF <key>       confirms what the report shows (see below)
#
# The INC and EXC lines are read from top to bottom. For each path, the
# last line that matches it decides. A path no line matches is not synced.
#
# Writing patterns:
#   - A pattern with a / starts at the top of the shared folder:
#       INC Projects/Alpha
#   - A pattern without a / matches a name anywhere:
#       EXC *.tmp
#   - * and ? stay inside one folder or file name, ** spans folders:
#       INC Projects/**/Drawings
#   - A pattern that matches a folder covers everything inside it.
#   - Without any INC line nothing is synced.
#
# How to activate your rules:
#   1. Save this file. The file next to it with \"report\" in its name then
#      lists what would be synced and how much that is.
#   2. Check the report. If it looks right, copy the key from its bottom
#      and add a line to this file:  CNF <key>
#   3. Save again. From then on the rules are in effect. Any change to
#      the INC or EXC lines needs a new key from a new report.
#
";

/// What the file does to paths its rules leave out, as the header's last
/// paragraph.
fn header_effect(direction: Direction) -> &'static str {
    match direction {
        Direction::Both => {
            "\
# Nothing is ever deleted because of this file. Paths that no longer match
# are simply left alone on both sides.
"
        }
        Direction::Upload => {
            "\
# Paths these lines leave out are moved to the Box trash. Files in this
# folder are never changed or deleted because of this file.
"
        }
    }
}

pub fn template_text(local_path: &Path, direction: Direction) -> String {
    let effect = header_effect(direction);
    format!(
        "# boxyncd sync filter for {}\n{HEADER}{effect}#\n# Example (remove the # to use it):\n# EXC **\n# INC Projects\n# EXC Projects/Archive\n# INC Projects/Archive/2026\n",
        local_path.display()
    )
}

/// The file text for rules that are already confirmed, with their CNF line.
pub fn confirmed_file_text(
    local_path: &Path,
    rules: &FilterRules,
    key: &str,
    direction: Direction,
) -> String {
    let effect = header_effect(direction);
    let mut out = format!(
        "# boxyncd sync filter for {}\n{HEADER}{effect}\n",
        local_path.display()
    );
    for r in &rules.rules {
        let _ = writeln!(out, "{}", rule_line(r));
    }
    let _ = writeln!(out, "CNF {key}");
    out
}

/// The key most recently written into a report.
#[derive(Debug, Clone)]
pub struct ReportedKey {
    pub key: String,
    pub written_at: DateTime<Utc>,
    /// The CNF line the file held when that report was built.
    pub source_cnf: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Activation {
    Activate,
    NotConfirmed,
    Stale,
    Errors,
}

pub fn decide_activation(
    parsed: &ParsedFilter,
    key: &str,
    last: Option<&ReportedKey>,
    now: DateTime<Utc>,
) -> Activation {
    if !parsed.errors.is_empty() {
        return Activation::Errors;
    }
    if parsed.cnf.as_deref() != Some(key) {
        return Activation::NotConfirmed;
    }
    let Some(last) = last.filter(|l| l.key == key) else {
        return Activation::NotConfirmed;
    };
    if last.source_cnf.as_deref() == Some(key) {
        return Activation::NotConfirmed;
    }
    if now - last.written_at > Duration::days(CONFIRMATION_MAX_AGE_DAYS) {
        return Activation::Stale;
    }
    Activation::Activate
}

/// Which tree a filter is applied to; the sides differ in their excludes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Local,
    Remote,
}

/// What the sync does with a path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// Synced.
    Sync,
    /// A folder that is only walked because something below it may match.
    PassThrough,
    /// Ignored; folders are not entered.
    Skip,
}

#[derive(Debug, Clone)]
pub struct PathFilter {
    /// Ordered rule lists: the config rules, then the confirmed filter-file
    /// rules. A path syncs only if every layer selects it.
    layers: Vec<RuleList>,
    /// Exclusions no rule can override (local trash folder).
    fixed_excludes: PatternSet,
    /// Control files (filter file, its report) that never sync.
    control_files: Vec<String>,
}

impl PathFilter {
    pub fn new(root: &SyncRoot, side: Side) -> PathFilter {
        let fixed_excludes = match side {
            Side::Local => PatternSet::new(&root.fixed_local_excludes()),
            Side::Remote => PatternSet::new(&[]),
        };
        PathFilter {
            layers: vec![RuleList::new(&root.rule_list())],
            fixed_excludes,
            control_files: root
                .filter_rel()
                .into_iter()
                .chain(root.report_rel())
                .collect(),
        }
    }

    /// Narrow this filter by confirmed filter-file rules: they form a
    /// further ordered layer that must also select a path.
    pub fn with_rules(mut self, rules: &FilterRules) -> PathFilter {
        self.layers.push(RuleList::new(&rules.rules));
        self
    }

    /// Whether `path` is a file boxyncd manages itself: the filter file,
    /// its report or an alert file.
    pub fn is_control_file(&self, path: &str) -> bool {
        is_alert_path(path) || self.control_files.iter().any(|c| c == path)
    }

    /// Whether folder `dir` lies on the way to the filter file or its report.
    pub fn leads_to_control_file(&self, dir: &str) -> bool {
        let prefix = format!("{dir}/");
        self.control_files.iter().any(|c| c.starts_with(&prefix))
    }

    /// The folders on the way to the filter file and its report.
    pub fn control_folders(&self) -> std::collections::BTreeSet<&str> {
        self.control_files
            .iter()
            .flat_map(|c| c.match_indices('/').map(|(end, _)| &c[..end]))
            .collect()
    }

    pub fn verdict(&self, path: &str, is_dir: bool) -> Verdict {
        if self.is_control_file(path) || self.fixed_excludes.any_match(path) {
            return Verdict::Skip;
        }
        if self.layers.iter().all(|l| l.selects(path)) {
            return Verdict::Sync;
        }
        if is_dir && self.layers.iter().all(|l| l.may_select_below(path)) {
            return Verdict::PassThrough;
        }
        Verdict::Skip
    }

    pub fn allows(&self, path: &str, is_dir: bool) -> bool {
        self.verdict(path, is_dir) != Verdict::Skip
    }

    /// Drop pass-through folders that no synced entry of either tree lies
    /// below. Looking at both trees keeps a folder that one side still needs
    /// from turning into a delete on the other side.
    pub fn prune_pass_through(&self, local: &mut Vec<LocalEntry>, remote: &mut Vec<RemoteEntry>) {
        let mut needed: std::collections::HashSet<String> = std::collections::HashSet::new();
        let synced = local
            .iter()
            .map(|e| (e.relative_path.as_str(), e.is_dir))
            .chain(remote.iter().map(|e| (e.relative_path.as_str(), e.is_dir)));
        for (path, is_dir) in synced {
            if self.verdict(path, is_dir) == Verdict::Sync {
                let mut p = path;
                while let Some((parent, _)) = p.rsplit_once('/') {
                    needed.insert(parent.to_string());
                    p = parent;
                }
            }
        }
        let keep = |path: &str, is_dir: bool| {
            !is_dir || self.verdict(path, true) != Verdict::PassThrough || needed.contains(path)
        };
        local.retain(|e| keep(&e.relative_path, e.is_dir));
        remote.retain(|e| keep(&e.relative_path, e.is_dir));
    }

    /// Folders worth probing remotely to find out whether an include
    /// pattern can match anything; deduplicated and sorted.
    pub fn probe_dirs(&self) -> Vec<String> {
        let mut dirs: Vec<String> = self.layers.iter().flat_map(|l| l.probe_dirs()).collect();
        dirs.sort();
        dirs.dedup();
        dirs
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root_with(include: &[&str], exclude: &[&str], filter_file: Option<&str>) -> SyncRoot {
        let mut r: SyncRoot = toml::from_str("local_path='/s'\nbox_folder_id='1'").unwrap();
        if !include.is_empty() {
            r.include = Some(include.iter().map(|s| s.to_string()).collect());
        }
        r.exclude = exclude.iter().map(|s| s.to_string()).collect();
        r.filter_file = filter_file.map(Into::into);
        r
    }

    fn local(path: &str, is_dir: bool) -> LocalEntry {
        LocalEntry {
            relative_path: path.into(),
            is_dir,
            sha1: None,
            size: 0,
            modified_at: String::new(),
            seen: None,
        }
    }

    fn remote(path: &str, is_dir: bool) -> RemoteEntry {
        RemoteEntry {
            relative_path: path.into(),
            is_dir,
            box_id: "1".into(),
            parent_id: "0".into(),
            sha1: None,
            etag: None,
            size: 0,
            modified_at: None,
        }
    }

    fn lpaths(v: &[LocalEntry]) -> Vec<&str> {
        v.iter().map(|e| e.relative_path.as_str()).collect()
    }

    fn rpaths(v: &[RemoteEntry]) -> Vec<&str> {
        v.iter().map(|e| e.relative_path.as_str()).collect()
    }

    #[test]
    fn include_then_exclude_and_container_folders() {
        let root = root_with(
            &["Projects/Alpha", "Projects/Beta/Drawings/**"],
            &["*/old/**"],
            Some("boxyncd-filter.txt"),
        );
        let f = PathFilter::new(&root, Side::Local);
        assert_eq!(f.verdict("Projects", true), Verdict::PassThrough);
        assert!(!f.allows("Projects/readme.txt", false));
        assert!(f.allows("Projects/Alpha/a.pdf", false));
        assert!(!f.allows("Projects/old/x.pdf", false)); // excluded wins
        assert!(!f.allows("Other", true));
        assert!(!f.allows("boxyncd-filter.txt", false));
        assert!(!f.allows("boxyncd-filter-report.txt", false));
        assert!(!f.allows("Projects/Alpha/00-BOXYNCD-ALERT.txt", false));
    }

    #[test]
    fn folders_leading_to_control_files() {
        let root = root_with(&["*"], &[], Some("share/sub/f.txt"));
        let f = PathFilter::new(&root, Side::Local);
        assert!(f.leads_to_control_file("share"));
        assert!(f.leads_to_control_file("share/sub"));
        assert!(!f.leads_to_control_file("sha"));
        assert!(!f.leads_to_control_file("share/sub/f.txt"));
        assert!(f.is_control_file("share/sub/f-report.txt"));
        assert!(f.is_control_file("x/00-BOXYNCD-ALERT.txt"));
        assert!(!f.is_control_file("share/sub/g.txt"));
    }

    #[test]
    fn dotted_filter_file_is_still_a_control_file() {
        let root = root_with(&["*"], &[], Some("./f.txt"));
        let f = PathFilter::new(&root, Side::Local);
        assert_eq!(f.verdict("f.txt", false), Verdict::Skip);
        assert_eq!(f.verdict("f-report.txt", false), Verdict::Skip);
    }

    #[test]
    fn pass_through_folders_without_matches_are_pruned() {
        let f = PathFilter::new(&root_with(&["**/*.pdf"], &[], None), Side::Local);
        let mut l = vec![
            local("a", true),
            local("a/b", true),
            local("a/b/x.pdf", false),
            local("c", true),
            local("c/d", true),
        ];
        let mut r = vec![remote("e", true), remote("e/f", true)];
        f.prune_pass_through(&mut l, &mut r);
        assert_eq!(lpaths(&l), ["a", "a/b", "a/b/x.pdf"]);
        assert!(r.is_empty());
    }

    #[test]
    fn pass_through_folder_needed_by_other_side_is_kept() {
        let f = PathFilter::new(&root_with(&["**/*.pdf"], &[], None), Side::Local);
        let mut l = vec![local("a", true)];
        let mut r = vec![remote("a", true), remote("a/x.pdf", false)];
        f.prune_pass_through(&mut l, &mut r);
        assert_eq!(lpaths(&l), ["a"]);
        assert_eq!(rpaths(&r), ["a", "a/x.pdf"]);
    }

    #[test]
    fn named_folder_syncs_even_when_empty() {
        let f = PathFilter::new(&root_with(&["Projects/Alpha"], &[], None), Side::Local);
        assert_eq!(f.verdict("Projects", true), Verdict::PassThrough);
        assert_eq!(f.verdict("Projects/Alpha", true), Verdict::Sync);
        let mut l = vec![local("Projects", true), local("Projects/Alpha", true)];
        f.prune_pass_through(&mut l, &mut vec![]);
        assert_eq!(lpaths(&l), ["Projects", "Projects/Alpha"]);
    }

    #[test]
    fn default_include_makes_every_folder_sync() {
        let root = root_with(&["*"], &[], None);
        assert_eq!(
            PathFilter::new(&root, Side::Local).verdict("x/y", true),
            Verdict::Sync
        );
    }

    #[test]
    fn sides_use_their_own_excludes() {
        let mut root = root_with(&["*"], &["tmp"], None);
        root.remote_trash_path = Some(".trash".into());
        assert!(!PathFilter::new(&root, Side::Local).allows(".trash/x", false));
        assert!(PathFilter::new(&root, Side::Remote).allows(".trash/x", false));
        assert!(!PathFilter::new(&root, Side::Remote).allows("tmp", true));
    }

    #[test]
    fn hole_in_hole_walks_and_keeps_folder() {
        let rules = parse_filter("EXC **\nINC A\nEXC A/old\nINC A/old/keep").rules;
        let f = PathFilter::new(&root_with(&["*"], &[], None), Side::Local).with_rules(&rules);
        assert_eq!(f.verdict("A/old", true), Verdict::PassThrough);
        assert_eq!(f.verdict("A/old/keep/f", false), Verdict::Sync);
        assert_eq!(f.verdict("A/old/x", false), Verdict::Skip);
        let mut l = vec![
            local("A", true),
            local("A/old", true),
            local("A/old/keep", true),
            local("A/old/keep/f", false),
        ];
        let mut r = vec![];
        f.prune_pass_through(&mut l, &mut r);
        assert_eq!(lpaths(&l), ["A", "A/old", "A/old/keep", "A/old/keep/f"]);
    }

    #[test]
    fn hole_in_hole_on_remote_side() {
        let rules = parse_filter("EXC **\nINC A\nEXC A/old\nINC A/old/keep").rules;
        let f = PathFilter::new(&root_with(&["*"], &[], None), Side::Remote).with_rules(&rules);
        assert_eq!(f.verdict("A/old", true), Verdict::PassThrough);
        assert_eq!(f.verdict("A/old/keep/f", false), Verdict::Sync);
        assert_eq!(f.verdict("A/old/x", false), Verdict::Skip);
        let mut l = vec![];
        let mut r = vec![
            remote("A", true),
            remote("A/old", true),
            remote("A/old/keep", true),
            remote("A/old/keep/f", false),
        ];
        f.prune_pass_through(&mut l, &mut r);
        assert_eq!(rpaths(&r), ["A", "A/old", "A/old/keep", "A/old/keep/f"]);
    }

    #[test]
    fn config_rules_starting_with_exc_all_pass_through() {
        let mut root = root_with(&[], &[], None);
        root.rules = Some(vec!["EXC **".into(), "INC Projects/Alpha".into()]);
        for side in [Side::Local, Side::Remote] {
            let f = PathFilter::new(&root, side);
            assert_eq!(f.verdict("Projects", true), Verdict::PassThrough);
            assert_eq!(f.verdict("Projects/Alpha/a", false), Verdict::Sync);
            assert_eq!(f.verdict("Other", true), Verdict::Skip);
            assert_eq!(f.verdict("top.txt", false), Verdict::Skip);
        }
    }

    #[test]
    fn parse_filter_notices_old_header() {
        let old = "# boxyncd sync filter for /s\n#   INC <pattern>   sync only paths that match one of the INC lines\nINC a\n";
        assert!(parse_filter(old).old_header);
        assert!(!parse_filter(&template_text(Path::new("/s"), Direction::Both)).old_header);
        assert!(!parse_filter("INC a").old_header);
    }

    #[test]
    fn parse_filter_notices_header_of_each_direction() {
        let p = Path::new("/s");
        let rules = parse_filter("INC a").rules;
        for direction in [Direction::Both, Direction::Upload] {
            for text in [
                template_text(p, direction),
                confirmed_file_text(p, &rules, "k", direction),
            ] {
                let parsed = parse_filter(&text);
                assert_eq!(
                    parsed.two_way_header,
                    direction == Direction::Both,
                    "{text}"
                );
                assert_eq!(
                    parsed.upload_header,
                    direction == Direction::Upload,
                    "{text}"
                );
            }
        }
        let parsed = parse_filter("INC a");
        assert!(!parsed.two_way_header && !parsed.upload_header);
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
        assert!(
            !PathFilter::new(&root, Side::Local)
                .with_rules(&rules)
                .allows(".trash/x", false)
        );
        assert!(
            PathFilter::new(&root, Side::Remote)
                .with_rules(&rules)
                .allows(".trash/x", false)
        );
    }

    #[test]
    fn config_rules_are_ordered() {
        let mut root = root_with(&[], &[], None);
        root.rules = Some(vec![
            "INC *".into(),
            "EXC *.tmp".into(),
            "INC keep.tmp".into(),
        ]);
        let f = PathFilter::new(&root, Side::Remote);
        assert!(f.allows("a.pdf", false));
        assert!(!f.allows("x.tmp", false));
        assert!(f.allows("keep.tmp", false));
    }

    use chrono::TimeZone;

    #[test]
    fn key_has_version_mark() {
        let rules = parse_filter("INC a").rules;
        let mut h = Sha256::new();
        h.update(b"/s\nINC a");
        let old: String = h.finalize()[..4]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_ne!(rules_key(Path::new("/s"), &rules), old);
    }

    #[test]
    fn template_explains_order() {
        let t = template_text(Path::new("/s"), Direction::Both);
        assert!(t.contains("last line that matches"), "{t}");
        for l in [
            "# EXC **",
            "# INC Projects",
            "# EXC Projects/Archive",
            "# INC Projects/Archive/2026",
        ] {
            assert!(t.contains(l), "{l}");
        }
        let p = parse_filter(&t);
        assert!(p.rules.rules.is_empty() && p.errors.is_empty());
    }

    #[test]
    fn parses_rules_comments_and_case() {
        let p = parse_filter("# c\n\ninc Projects/Alpha\r\nEXC */old/**\nCnf 7F3A9C21\n");
        assert!(p.errors.is_empty());
        assert_eq!(p.rules.normalized(), "INC Projects/Alpha\nEXC */old/**");
        assert_eq!(p.cnf.as_deref(), Some("7f3a9c21"));
    }

    #[test]
    fn pattern_may_hold_spaces_and_backslashes() {
        assert_eq!(
            parse_filter("INC  My Docs\\Alpha ").rules.normalized(),
            "INC My Docs/Alpha"
        );
    }

    #[test]
    fn bad_lines_are_reported_with_numbers() {
        let p = parse_filter("INC a\nFOO b\nINC\nCNF 1\nCNF 2\n");
        let lines: Vec<usize> = p.errors.iter().map(|e| e.line).collect();
        assert_eq!(lines, vec![2, 3, 5]);
    }

    #[test]
    fn decode_handles_bom_latin1_and_utf16() {
        assert_eq!(
            decode_filter_bytes(b"\xEF\xBB\xBFINC a", LegacyCharset::Latin1).unwrap(),
            "INC a"
        );
        assert_eq!(
            decode_filter_bytes(b"INC M\xfcller", LegacyCharset::Latin1).unwrap(),
            "INC Müller"
        );
        assert!(
            decode_filter_bytes(b"\xFF\xFEI\0", LegacyCharset::Latin1)
                .unwrap_err()
                .message
                .contains("UTF-16")
        );
    }

    #[test]
    fn key_ignores_layout_and_depends_on_root() {
        let a = parse_filter("INC x\n# note\nCNF 00000000\n").rules;
        let b = parse_filter("\r\ninc   x  \r\n").rules;
        let k = rules_key(Path::new("/s"), &a);
        assert_eq!(k, rules_key(Path::new("/s"), &b));
        assert_ne!(k, rules_key(Path::new("/t"), &a));
        assert!(
            k.len() == 8
                && k.chars()
                    .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );
    }

    fn root_with_rules(direction: &str, rules: &[&str]) -> SyncRoot {
        let mut root = root_with(&[], &[], None);
        root.direction_raw = Some(direction.into());
        root.rules = Some(rules.iter().map(|s| s.to_string()).collect());
        root
    }

    #[test]
    fn root_rules_key_both_equals_rules_key() {
        let rules = parse_filter("INC DAK\nEXC *.tmp").rules;
        let root = root_with_rules("both", &["EXC **", "INC DAK"]);
        assert_eq!(
            root_rules_key(&root, &rules),
            rules_key(&root.local_path, &rules)
        );
        // Fixed value: confirmations stored by earlier versions stay valid.
        let mut h = Sha256::new();
        h.update(format!(
            "rules-v2\n{}\nINC DAK\nEXC *.tmp",
            root.local_path.display()
        ));
        let expected: String = h.finalize()[..4]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(root_rules_key(&root, &rules), expected);
    }

    #[test]
    fn root_rules_key_upload_changes_with_config_rules() {
        let rules = parse_filter("INC DAK").rules;
        let key = |direction: &str, config: &[&str]| {
            root_rules_key(&root_with_rules(direction, config), &rules)
        };
        let dak = key("upload", &["EXC **", "INC DAK"]);
        assert_eq!(dak, key("upload", &["exc  **", "INC DAK"]));
        assert_ne!(dak, key("upload", &["EXC **", "INC DASY"]));
        assert_ne!(dak, key("upload", &["INC DAK", "EXC **"]));
        assert_ne!(dak, key("both", &["EXC **", "INC DAK"]));
    }

    #[test]
    fn root_rules_key_upload_covers_the_box_folder() {
        let rules = parse_filter("INC DAK").rules;
        let key = |direction: &str, box_folder_id: &str| {
            let mut root = root_with_rules(direction, &["INC *"]);
            root.box_folder_id = box_folder_id.into();
            root_rules_key(&root, &rules)
        };
        assert_ne!(key("upload", "1"), key("upload", "2"));
        assert_eq!(key("both", "1"), key("both", "2"));
    }

    #[test]
    fn root_rules_key_upload_covers_include_and_exclude() {
        let rules = parse_filter("INC DAK").rules;
        let key = |exclude: &[&str]| {
            let mut root = root_with(&["*"], exclude, None);
            root.direction_raw = Some("upload".into());
            root_rules_key(&root, &rules)
        };
        assert_ne!(key(&["*.tmp"]), key(&["*.bak"]));
    }

    #[test]
    fn root_rules_key_upload_keeps_parts_apart() {
        let key = |config: &[&str], file: &str| {
            root_rules_key(
                &root_with_rules("upload", config),
                &parse_filter(file).rules,
            )
        };
        // A line moved from the config rules to the filter file.
        assert_ne!(
            key(&["INC a", "INC b"], "INC c"),
            key(&["INC a"], "INC b\nINC c")
        );
        // One config entry with a line break is not two entries.
        assert_ne!(
            key(&["INC a\nEXC b"], "INC c"),
            key(&["INC a", "EXC b"], "INC c")
        );
    }

    #[test]
    fn template_upload_text() {
        let p = Path::new("/s");
        let rules = parse_filter("INC a").rules;
        let trash = "Paths these lines leave out are moved to the Box trash. Files in this\n\
                     # folder are never changed or deleted because of this file.";
        for upload in [
            template_text(p, Direction::Upload),
            confirmed_file_text(p, &rules, "k", Direction::Upload),
        ] {
            assert!(upload.contains(trash), "{upload}");
            assert!(!upload.contains("Nothing is ever deleted"), "{upload}");
            assert!(!upload.contains("left alone"), "{upload}");
            assert!(parse_filter(&upload).errors.is_empty());
        }
        for both in [
            template_text(p, Direction::Both),
            confirmed_file_text(p, &rules, "k", Direction::Both),
        ] {
            assert!(
                both.contains(
                    "#\n# Nothing is ever deleted because of this file. Paths that no longer match\n\
                     # are simply left alone on both sides.\n"
                ),
                "{both}"
            );
            assert!(!both.contains("Box trash"), "{both}");
        }
    }

    #[test]
    fn template_includes_nothing() {
        let p = parse_filter(&template_text(Path::new("/s"), Direction::Both));
        assert!(p.errors.is_empty() && p.rules.rules.is_empty() && p.cnf.is_none());
    }

    #[test]
    fn confirmed_text_round_trips() {
        let r = parse_filter("INC a\nEXC b").rules;
        let p = parse_filter(&confirmed_file_text(
            Path::new("/s"),
            &r,
            "0123abcd",
            Direction::Both,
        ));
        assert!(p.errors.is_empty());
        assert_eq!(p.rules.normalized(), r.normalized());
        assert_eq!(p.cnf.as_deref(), Some("0123abcd"));
        assert_eq!(FilterRules::from_normalized(&r.normalized()), r);
    }

    #[test]
    fn activation_rules() {
        let now = Utc.with_ymd_and_hms(2026, 12, 14, 12, 0, 0).unwrap();
        let rules = parse_filter("INC a").rules;
        let k = rules_key(Path::new("/s"), &rules);
        let with_cnf = |c: &str| {
            let mut p = parse_filter(&format!("INC a\nCNF {c}"));
            p.rules = rules.clone();
            p
        };
        let last = |key: &str, age: Duration, src: Option<&str>| ReportedKey {
            key: key.into(),
            written_at: now - age,
            source_cnf: src.map(Into::into),
        };
        let h = Duration::hours(1);
        let p = with_cnf(&k);
        assert_eq!(
            decide_activation(&p, &k, Some(&last(&k, h, None)), now),
            Activation::Activate
        );
        assert_eq!(
            decide_activation(&p, &k, Some(&last(&k, h, Some(&k))), now),
            Activation::NotConfirmed
        );
        assert_eq!(
            decide_activation(&p, &k, Some(&last("other", h, None)), now),
            Activation::NotConfirmed
        );
        assert_eq!(
            decide_activation(&p, &k, None, now),
            Activation::NotConfirmed
        );
        assert_eq!(
            decide_activation(&p, &k, Some(&last(&k, Duration::days(8), None)), now),
            Activation::Stale
        );
        assert_eq!(
            decide_activation(&with_cnf("other"), &k, Some(&last(&k, h, None)), now),
            Activation::NotConfirmed
        );
        let bad = parse_filter("FOO");
        assert_eq!(
            decide_activation(&bad, &k, Some(&last(&k, h, None)), now),
            Activation::Errors
        );
    }

    #[test]
    fn file_rules_narrow_config_rules() {
        let root = root_with(&["*"], &["*.tmp"], None);
        let rules = parse_filter("INC Projects/Alpha\nEXC **/old/**").rules;
        let f = PathFilter::new(&root, Side::Local).with_rules(&rules);
        assert!(f.allows("Projects/Alpha/a.pdf", false));
        assert!(!f.allows("Other/a.pdf", false));
        assert!(!f.allows("Projects/Alpha/x.tmp", false));
        assert!(!f.allows("Projects/Alpha/old/a.pdf", false));
    }
}
