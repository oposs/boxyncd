//! Ordered INC/EXC rules: read top to bottom, the last matching rule decides.
//!
//! A path no rule matches is not selected. A pattern matches a path or any of
//! its parent folders (see `util::glob`), so a rule about a folder covers
//! everything below it until a later rule says otherwise.

use crate::util::glob::Pattern;

/// One line that selects paths.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rule {
    Inc(String),
    Exc(String),
}

/// Parse one `INC <pattern>` or `EXC <pattern>` line. The keyword is
/// case-insensitive; backslashes in the pattern become `/`.
pub fn parse_rule_line(line: &str) -> Result<Rule, String> {
    let line = line.trim();
    let (keyword, value) = match line.split_once(char::is_whitespace) {
        Some((k, v)) => (k, v.trim()),
        None => (line, ""),
    };
    let kw = keyword.to_ascii_uppercase();
    if !matches!(kw.as_str(), "INC" | "EXC") {
        return Err(format!("unknown line: {line}"));
    }
    if value.is_empty() {
        return Err(format!("missing value: {line}"));
    }
    let value = value.replace('\\', "/");
    Ok(if kw == "INC" {
        Rule::Inc(value)
    } else {
        Rule::Exc(value)
    })
}

/// Compiled rules in file order.
// TODO(task 2): drop once PathFilter uses RuleList.
#[allow(dead_code)]
#[derive(Debug, Clone, Default)]
pub struct RuleList {
    /// `(is_inc, pattern)` in order.
    rules: Vec<(bool, Pattern)>,
}

#[allow(dead_code)]
impl RuleList {
    pub fn new(rules: &[Rule]) -> RuleList {
        RuleList {
            rules: rules
                .iter()
                .map(|r| match r {
                    Rule::Inc(p) => (true, Pattern::new(p)),
                    Rule::Exc(p) => (false, Pattern::new(p)),
                })
                .collect(),
        }
    }

    fn last_match(&self, path: &str) -> Option<usize> {
        self.rules.iter().rposition(|(_, p)| p.matches(path))
    }

    /// Whether the last rule matching `path` is an INC.
    pub fn selects(&self, path: &str) -> bool {
        self.last_match(path).is_some_and(|i| self.rules[i].0)
    }

    /// Whether `dir` or something below it can be selected. A rule matching
    /// `dir` also matches everything below it, so only INC rules after the
    /// last such rule can select something below an unselected folder.
    pub fn may_select_below(&self, dir: &str) -> bool {
        if self.selects(dir) {
            return true;
        }
        let start = self.last_match(dir).map_or(0, |i| i + 1);
        self.rules[start..]
            .iter()
            .any(|(inc, p)| *inc && p.could_match_below(dir))
    }

    /// Probe folders of the INC patterns.
    pub fn probe_dirs(&self) -> Vec<String> {
        self.rules
            .iter()
            .filter(|(inc, _)| *inc)
            .map(|(_, p)| p.probe_dir())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(lines: &[&str]) -> RuleList {
        let rules: Vec<Rule> = lines.iter().map(|l| parse_rule_line(l).unwrap()).collect();
        RuleList::new(&rules)
    }

    #[test]
    fn last_match_wins() {
        let l = list(&[
            "EXC **",
            "INC Projects",
            "EXC Projects/Archive",
            "INC Projects/Archive/2026",
        ]);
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
        assert!(l.may_select_below("A"));
        assert!(l.may_select_below("A/old"));
        assert!(!l.may_select_below("A/new"));
        assert!(!l.may_select_below("B"));
        assert!(list(&["INC *"]).may_select_below("B"));
    }

    #[test]
    fn parse_rule_line_cases() {
        assert_eq!(
            parse_rule_line("inc  a\\b ").unwrap(),
            Rule::Inc("a/b".into())
        );
        assert_eq!(
            parse_rule_line("EXC *.tmp").unwrap(),
            Rule::Exc("*.tmp".into())
        );
        assert!(parse_rule_line("INCLUDE x").is_err());
        assert!(parse_rule_line("INC").is_err());
        assert!(parse_rule_line("CNF abc").is_err());
    }
}
