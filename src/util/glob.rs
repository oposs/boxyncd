//! Anchored, segment-aware glob patterns for sync exclude rules.
//!
//! A pattern is matched against forward-slash relative paths. `*` and `?`
//! never cross a `/`; `**` as a whole segment matches zero or more segments.
//! A pattern containing a `/` is anchored at the sync root; one without
//! behaves as `**/<pattern>`. A path matches when the pattern matches the
//! path itself or any of its parent folders.

#[derive(Debug, Clone, PartialEq, Eq)]
enum Seg {
    DoubleStar,
    Glob(String),
}

/// One compiled glob pattern.
#[derive(Debug, Clone)]
pub struct Pattern {
    segs: Vec<Seg>,
}

impl Pattern {
    pub fn new(pattern: &str) -> Pattern {
        let mut p = pattern.trim();
        let mut anchored = false;
        if let Some(rest) = p.strip_prefix('/') {
            anchored = true;
            p = rest;
        }
        let p = p.trim_end_matches('/');
        if p.is_empty() {
            return Pattern { segs: Vec::new() };
        }
        anchored |= p.contains('/');
        let mut segs: Vec<Seg> = Vec::new();
        if !anchored {
            segs.push(Seg::DoubleStar);
        }
        for s in p.split('/').filter(|s| !s.is_empty()) {
            segs.push(if s == "**" {
                Seg::DoubleStar
            } else {
                Seg::Glob(s.to_string())
            });
        }
        Pattern { segs }
    }

    /// True when the pattern matches `path` or any of its parent folders.
    pub fn matches(&self, path: &str) -> bool {
        if self.segs.is_empty() {
            return false;
        }
        let parts: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
        (1..=parts.len()).any(|n| match_segs(&self.segs, &parts[..n]))
    }

    /// True if some path strictly below `dir` could match.
    pub fn could_match_below(&self, dir: &str) -> bool {
        if self.segs.is_empty() {
            return false;
        }
        let parts: Vec<&str> = dir.split('/').filter(|s| !s.is_empty()).collect();
        could_below(&self.segs, &parts)
    }

    /// Leading wildcard-free segments minus the last one, joined with `/`;
    /// empty if fewer than two such segments exist.
    pub fn probe_dir(&self) -> String {
        let literal: Vec<&str> = self
            .segs
            .iter()
            .map_while(|s| match s {
                Seg::Glob(g) if !g.contains(['*', '?']) => Some(g.as_str()),
                _ => None,
            })
            .collect();
        if literal.len() < 2 {
            String::new()
        } else {
            literal[..literal.len() - 1].join("/")
        }
    }
}

fn match_segs(pat: &[Seg], parts: &[&str]) -> bool {
    match pat.split_first() {
        None => parts.is_empty(),
        Some((Seg::DoubleStar, rest)) => (0..=parts.len()).any(|n| match_segs(rest, &parts[n..])),
        Some((Seg::Glob(g), rest)) => match parts.split_first() {
            Some((first, tail)) => match_glob(g, first) && match_segs(rest, tail),
            None => false,
        },
    }
}

fn could_below(pat: &[Seg], dir: &[&str]) -> bool {
    // Directory exhausted: the pattern either matched it already (so all
    // descendants match) or still needs more segments below it.
    let Some((first, tail)) = dir.split_first() else {
        return true;
    };
    match pat.split_first() {
        None => true,
        Some((Seg::DoubleStar, rest)) => could_below(rest, dir) || could_below(pat, tail),
        Some((Seg::Glob(g), rest)) => match_glob(g, first) && could_below(rest, tail),
    }
}

/// Match one path segment against a glob made of literals, `*` and `?`.
fn match_glob(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) && p[pi] != '*' {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some((pi, ti));
            pi += 1;
        } else if let Some((sp, st)) = star {
            pi = sp + 1;
            ti = st + 1;
            star = Some((sp, st + 1));
        } else {
            return false;
        }
    }
    p[pi..].iter().all(|&c| c == '*')
}

/// A list of patterns, any of which may match.
#[derive(Debug, Clone, Default)]
pub struct PatternSet {
    patterns: Vec<Pattern>,
}

impl PatternSet {
    pub fn new(patterns: &[String]) -> PatternSet {
        PatternSet {
            patterns: patterns.iter().map(|p| Pattern::new(p)).collect(),
        }
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.patterns.is_empty()
    }

    pub fn any_match(&self, path: &str) -> bool {
        self.patterns.iter().any(|p| p.matches(path))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_table() {
        let yes = [
            ("Projects/Alpha", "Projects/Alpha"),
            ("Projects/Alpha", "Projects/Alpha/x/y.pdf"),
            ("Projects/Alpha/", "Projects/Alpha/x"),
            ("Projects/Beta/Drawings/**", "Projects/Beta/Drawings"),
            (
                "Projects/Beta/Drawings/**",
                "Projects/Beta/Drawings/a/b.dwg",
            ),
            ("*/old/**", "A/old"),
            ("*/old/**", "A/old/x.txt"),
            ("node_modules/**", "node_modules/a.js"),
            ("**/node_modules/**", "src/node_modules/a.js"),
            ("**/node_modules/**", "node_modules/a.js"),
            ("node_modules", "src/deep/node_modules/a.js"),
            ("*.tmp", "c.tmp"),
            ("*.tmp", "a/b/c.tmp"),
            ("*", "a"),
            ("*", "a/b/c"),
            ("a/*", "a/b"),
            ("a/*", "a/b/c"),
            ("file?.txt", "file1.txt"),
            ("/.trash", ".trash/2026-12-01/x"),
            (".trash/sub", ".trash/sub/f"),
            ("*.jpg", "Solidarita\u{308}tsanlass_24.2.2026.jpg"),
        ];
        let no = [
            ("Projects/Alpha", "Projects/Alphabet"),
            ("Projects/Alpha", "X/Projects/Alpha"),
            ("Projects/Beta/Drawings/**", "Projects/Beta/Other.txt"),
            ("*/old/**", "A/B/old/x"),
            ("*/old/**", "old/x"),
            ("node_modules/**", "src/node_modules/a.js"),
            ("*.tmp", "a.tmp.bak"),
            ("a/*", "a"),
            ("file?.txt", "file10.txt"),
            ("/.trash", "sub/.trash/x"),
            ("", "a"),
        ];
        for (p, path) in yes {
            assert!(Pattern::new(p).matches(path), "{p} should match {path}");
        }
        for (p, path) in no {
            assert!(
                !Pattern::new(p).matches(path),
                "{p} should not match {path}"
            );
        }
    }

    #[test]
    fn could_match_below_table() {
        let yes = [
            ("Projects/Beta/Drawings/**", "Projects"),
            ("Projects/Beta/Drawings/**", "Projects/Beta"),
            ("*.pdf", "any/dir"),
            ("Projects/Alpha", "Projects/Alpha/sub"),
            ("*/old/**", "A"),
        ];
        let no = [
            ("Projects/Beta/Drawings/**", "Other"),
            ("Projects/Beta/Drawings/**", "Projects/Gamma"),
            ("*/old/**", "A/B"),
            ("Projects/Alpha", "Projects/Alpha.txt"),
        ];
        for (p, d) in yes {
            assert!(Pattern::new(p).could_match_below(d), "{p} below {d}");
        }
        for (p, d) in no {
            assert!(!Pattern::new(p).could_match_below(d), "{p} not below {d}");
        }
    }

    #[test]
    fn probe_dir_table() {
        assert_eq!(
            Pattern::new("Projects/Beta/Drawings/**").probe_dir(),
            "Projects/Beta"
        );
        assert_eq!(Pattern::new("Projects/Alpha").probe_dir(), "Projects");
        assert_eq!(Pattern::new("*.pdf").probe_dir(), "");
        assert_eq!(Pattern::new("*/old/**").probe_dir(), "");
    }

    #[test]
    fn pattern_set_combines_patterns() {
        let set = PatternSet::new(&["*.tmp".to_string(), "/build".to_string()]);
        assert!(!set.is_empty());
        assert!(set.any_match("x/a.tmp"));
        assert!(set.any_match("build/out"));
        assert!(!set.any_match("src/build"));
        assert!(PatternSet::new(&[]).is_empty());
    }
}
