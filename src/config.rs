use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::Deserialize;

use crate::util::path::shell_quote;
use crate::util::rules::{Rule, parse_rule_line};

/// Built-in Box app credentials, injected at compile time via environment variables.
/// Release builds set these via GitHub secrets; dev builds get empty strings.
const BUILTIN_CLIENT_ID: &str = match option_env!("BOX_CLIENT_ID") {
    Some(v) => v,
    None => "",
};
const BUILTIN_CLIENT_SECRET: &str = match option_env!("BOX_CLIENT_SECRET") {
    Some(v) => v,
    None => "",
};

fn default_client_id() -> String {
    BUILTIN_CLIENT_ID.to_string()
}
fn default_client_secret() -> String {
    BUILTIN_CLIENT_SECRET.to_string()
}

/// Returns true when the binary ships with built-in Box app credentials.
pub fn has_builtin_credentials() -> bool {
    !BUILTIN_CLIENT_ID.is_empty() && !BUILTIN_CLIENT_SECRET.is_empty()
}

const EXAMPLE_CONFIG: &str = include_str!("../config/boxyncd.example.toml");

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub general: GeneralConfig,
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub sync: Vec<SyncRoot>,
    /// Config file given with `-c`, if any (not read from the file).
    #[serde(skip)]
    pub config_path: Option<PathBuf>,
}

impl Config {
    /// The `boxyncd` command line prefix a user must type to reach this
    /// config: with `-c <path>` when the config is not at the default place.
    pub fn cli_prefix(&self) -> String {
        match &self.config_path {
            Some(p) => format!("boxyncd -c {}", shell_quote(&p.to_string_lossy())),
            None => "boxyncd".to_string(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
pub struct GeneralConfig {
    #[serde(default = "default_full_sync_interval")]
    pub full_sync_interval_secs: u64,
    #[serde(default = "default_debounce_ms")]
    pub local_debounce_ms: u64,
    #[serde(default = "default_log_level")]
    pub log_level: String,
    #[serde(default = "default_max_concurrent")]
    pub max_concurrent_transfers: usize,
    /// Custom path for the SQLite database file
    pub db_path: Option<PathBuf>,
    /// Charset assumed for local file names that are not valid UTF-8
    #[serde(default)]
    pub legacy_filename_charset: crate::util::path::LegacyCharset,
}

impl Default for GeneralConfig {
    fn default() -> Self {
        Self {
            full_sync_interval_secs: default_full_sync_interval(),
            local_debounce_ms: default_debounce_ms(),
            log_level: default_log_level(),
            max_concurrent_transfers: default_max_concurrent(),
            db_path: None,
            legacy_filename_charset: Default::default(),
        }
    }
}

fn default_full_sync_interval() -> u64 {
    86400
}
fn default_debounce_ms() -> u64 {
    2000
}
fn default_log_level() -> String {
    "info".into()
}
fn default_max_concurrent() -> usize {
    4
}

#[derive(Debug, Clone, Deserialize)]
pub struct AuthConfig {
    #[serde(default = "default_client_id")]
    pub client_id: String,
    #[serde(default = "default_client_secret")]
    pub client_secret: String,
    /// Port for the local OAuth callback server
    pub redirect_port: Option<u16>,
    /// Custom path for token storage
    pub token_path: Option<PathBuf>,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            client_id: default_client_id(),
            client_secret: default_client_secret(),
            redirect_port: None,
            token_path: None,
        }
    }
}

/// Which way changes flow for a sync root.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Direction {
    /// Changes on either side are copied to the other.
    #[default]
    Both,
    /// The local folder is the master: nothing on Box causes a local write,
    /// and changes on Box are undone.
    Upload,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SyncRoot {
    pub local_path: PathBuf,
    pub box_folder_id: String,
    #[serde(default)]
    pub exclude: Vec<String>,
    /// Optional local trash directory for remote-initiated deletions.
    /// When a file is removed on Box and the sync engine deletes it locally,
    /// it is moved here instead of being permanently deleted.
    /// User-initiated local deletions are not affected — they propagate to Box normally.
    pub remote_trash_path: Option<PathBuf>,
    /// Days to keep trashed files before permanent deletion (default: 30).
    /// Only used when `remote_trash_path` is set.
    pub remote_trash_days: Option<u64>,
    /// Older form of `rules`: patterns a path must match to be synced
    /// (default: everything). Read as INC lines before the `exclude` lines.
    pub include: Option<Vec<String>>,
    /// Ordered `INC <pattern>` / `EXC <pattern>` lines; the last matching
    /// line decides. Default `["INC *"]`.
    pub rules: Option<Vec<String>>,
    /// Filter file below the sync root with further include/exclude rules.
    pub filter_file: Option<PathBuf>,
    /// The `direction` key as written: "both" (default) or "upload". Kept as
    /// text so that `validate` can name the root when it rejects a value.
    /// Read it through `direction`.
    #[serde(default, rename = "direction")]
    pub direction_raw: Option<String>,
}

impl SyncRoot {
    /// Reject contradictory or unknown settings: `direction`, `rules` and a
    /// `filter_file` that is empty, absolute, leaves the sync root or does not
    /// end in a file name.
    pub fn validate(&self) -> Result<()> {
        if let Some(value) = &self.direction_raw
            && !matches!(value.as_str(), "both" | "upload")
        {
            anyhow::bail!(
                "sync root {}: direction must be \"both\" or \"upload\", not \"{value}\"",
                self.local_path.display()
            );
        }
        // An upload-only root never deletes local files, so it has nothing to trash.
        if self.direction_raw.as_deref() == Some("upload") && self.remote_trash_path.is_some() {
            anyhow::bail!(
                "sync root {} sets remote_trash_path together with direction = \"upload\"; an upload-only root never removes local files",
                self.local_path.display()
            );
        }
        if let Some(rules) = &self.rules {
            if self.include.is_some() || !self.exclude.is_empty() {
                anyhow::bail!(
                    "sync root {} sets rules together with include or exclude; use only rules",
                    self.local_path.display()
                );
            }
            for line in rules {
                if let Err(e) = parse_rule_line(line) {
                    anyhow::bail!(
                        "rules entry '{line}' of sync root {}: {e}",
                        self.local_path.display()
                    );
                }
            }
        }
        if let Some(f) = &self.filter_file {
            let bad = f.as_os_str().is_empty()
                || f.is_absolute()
                || f.components()
                    .any(|c| matches!(c, std::path::Component::ParentDir));
            let no_file_name = !matches!(
                f.components().next_back(),
                Some(std::path::Component::Normal(_))
            ) || f.to_string_lossy().ends_with('/');
            if bad || no_file_name {
                anyhow::bail!(
                    "filter_file '{}' of sync root {} must be a relative path to a file inside the sync root",
                    f.display(),
                    self.local_path.display()
                );
            }
        }
        Ok(())
    }

    /// The `direction` of this root. Assumes `validate` passed.
    pub fn direction(&self) -> Direction {
        match self.direction_raw.as_deref() {
            Some("upload") => Direction::Upload,
            _ => Direction::Both,
        }
    }

    /// Whether the local folder is the master of this root.
    pub fn is_upload_only(&self) -> bool {
        self.direction() == Direction::Upload
    }

    /// Filter file path relative to the sync root, with forward slashes.
    pub fn filter_rel(&self) -> Option<String> {
        self.filter_file.as_ref().map(|f| {
            f.components()
                .filter(|c| !matches!(c, std::path::Component::CurDir))
                .map(|c| c.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/")
        })
    }

    /// Report file next to the filter file: `-report` goes before the last
    /// extension of the file name.
    pub fn report_rel(&self) -> Option<String> {
        let f = self.filter_file.as_ref()?;
        let stem = f.file_stem()?.to_string_lossy();
        let name = match f.extension() {
            Some(ext) => format!("{stem}-report.{}", ext.to_string_lossy()),
            None => format!("{stem}-report"),
        };
        let dir = f.parent().map(Path::to_path_buf).unwrap_or_default();
        Some(
            dir.join(name)
                .components()
                .filter(|c| !matches!(c, std::path::Component::CurDir))
                .map(|c| c.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/"),
        )
    }

    /// Resolve remote_trash_path: relative paths are resolved against local_path.
    pub fn resolved_remote_trash_path(&self) -> Option<PathBuf> {
        self.remote_trash_path.as_ref().map(|tp| {
            if tp.is_absolute() {
                tp.clone()
            } else {
                self.local_path.join(tp)
            }
        })
    }

    /// The ordered rules of this root: `rules` when set, otherwise the
    /// older `include` patterns (default `*`) as INC lines followed by the
    /// `exclude` patterns as EXC lines, which selects the same paths as
    /// before. Assumes `validate` passed.
    pub fn rule_list(&self) -> Vec<Rule> {
        if let Some(rules) = &self.rules {
            return rules
                .iter()
                .filter_map(|l| parse_rule_line(l).ok())
                .collect();
        }
        let include = self
            .include
            .clone()
            .unwrap_or_else(|| vec!["*".to_string()]);
        include
            .into_iter()
            .map(Rule::Inc)
            .chain(self.exclude.iter().cloned().map(Rule::Exc))
            .collect()
    }

    /// Whether no rule of this root is an INC line, so nothing can sync.
    pub fn selects_nothing(&self) -> bool {
        !self.rule_list().iter().any(|r| matches!(r, Rule::Inc(_)))
    }

    /// For a root that still uses `include`/`exclude`: the `rules` line
    /// that selects the same paths, to show admins how to move over.
    pub fn legacy_rules_hint(&self) -> Option<String> {
        if self.rules.is_some() || (self.include.is_none() && self.exclude.is_empty()) {
            return None;
        }
        let items: Vec<String> = self
            .rule_list()
            .iter()
            .map(|r| match r {
                Rule::Inc(p) => format!("\"INC {p}\""),
                Rule::Exc(p) => format!("\"EXC {p}\""),
            })
            .collect();
        Some(format!("rules = [{}]", items.join(", ")))
    }

    /// Exclusions on the local side that no rule can override: the trash
    /// directory when it sits inside the sync tree.
    pub fn fixed_local_excludes(&self) -> Vec<String> {
        let mut excludes = Vec::new();
        if let Some(resolved) = self.resolved_remote_trash_path()
            && let Ok(rel) = resolved.strip_prefix(&self.local_path)
        {
            let rel_str = rel.to_string_lossy();
            excludes.push(format!("/{rel_str}"));
        }
        excludes
    }

    /// Number of days to keep trashed files (default 30).
    pub fn remote_trash_retention_days(&self) -> u64 {
        self.remote_trash_days.unwrap_or(30)
    }
}

/// Log what the daemon should tell admins about the rules of each root at
/// start: a warning for a root whose rules select nothing, and a hint with
/// the `rules` form for a root that still uses `include`/`exclude`.
pub fn log_rule_hints(config: &Config) {
    for root in &config.sync {
        if root.selects_nothing() {
            tracing::warn!(
                root = %root.local_path.display(),
                "the rules of this sync root have no INC line, so nothing syncs"
            );
        }
        if let Some(hint) = root.legacy_rules_hint() {
            tracing::info!(
                root = %root.local_path.display(),
                "include and exclude are the older form of rules; this root can use: {hint}"
            );
        }
    }
}

pub fn default_config_path() -> Result<PathBuf> {
    let dir = dirs::config_dir().context("Could not determine config directory")?;
    Ok(dir.join("boxyncd").join("config.toml"))
}

/// Create a minimal Config suitable for `boxyncd auth` when no config file exists.
/// Uses built-in credentials (or empty strings for dev builds).
pub fn auth_only_config() -> Config {
    Config {
        general: GeneralConfig::default(),
        auth: AuthConfig::default(),
        sync: Vec::new(),
        config_path: None,
    }
}

/// Offer to create a default config file at `path`. Returns Ok(true) if created.
fn offer_create_config(path: &Path) -> Result<bool> {
    eprint!(
        "Config file not found at {}.\nCreate it with defaults? [Y/n] ",
        path.display()
    );
    std::io::stderr().flush()?;

    let mut answer = String::new();
    std::io::stdin().read_line(&mut answer)?;
    let answer = answer.trim();

    if !answer.is_empty() && !answer.eq_ignore_ascii_case("y") {
        eprintln!(
            "No config created. To get started, copy the example:\n  \
             mkdir -p {dir} && cp config/boxyncd.example.toml {path}",
            dir = path
                .parent()
                .map(|p| p.display().to_string())
                .unwrap_or_default(),
            path = path.display(),
        );
        return Ok(false);
    }

    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("Failed to create directory: {}", parent.display()))?;
    }
    std::fs::write(path, EXAMPLE_CONFIG)
        .with_context(|| format!("Failed to write config: {}", path.display()))?;

    eprintln!("Config written to {}", path.display());
    eprintln!("Edit it to add your sync roots, then run `boxyncd auth`.");
    Ok(true)
}

/// Local paths of the sync roots in the config file, for `service install`.
/// Unlike `load_config` this needs no credentials and never prompts; a
/// missing or unreadable file yields an error the caller can report.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub fn sync_root_paths(path: Option<&Path>) -> Result<Vec<PathBuf>> {
    #[derive(Deserialize)]
    struct Roots {
        #[serde(default)]
        sync: Vec<RootPath>,
    }
    #[derive(Deserialize)]
    struct RootPath {
        local_path: PathBuf,
    }
    let path = match path {
        Some(p) => p.to_path_buf(),
        None => default_config_path()?,
    };
    let content = std::fs::read_to_string(&path)
        .with_context(|| format!("Failed to read config file: {}", path.display()))?;
    let roots: Roots = toml::from_str(&content)
        .with_context(|| format!("Failed to parse config file: {}", path.display()))?;
    Ok(roots.sync.into_iter().map(|r| r.local_path).collect())
}

/// Refuse an upload-only root whose `local_path` is the same as, contains or
/// lies inside the one of a two-way root: the two-way root would write Box
/// changes into the folder that must not get any. The same holds for the
/// `remote_trash_path` of a two-way root: boxyncd moves files into it, and the
/// cleanup removes every empty folder below it.
fn check_local_overlaps(roots: &[SyncRoot]) -> Result<()> {
    for upload in roots.iter().filter(|r| r.is_upload_only()) {
        let upload_path = resolve_existing(&upload.local_path);
        for both in roots.iter().filter(|r| !r.is_upload_only()) {
            let both_path = resolve_existing(&both.local_path);
            // Path::starts_with compares whole path components.
            if upload_path.starts_with(&both_path) || both_path.starts_with(&upload_path) {
                anyhow::bail!(
                    "local_path {} of an upload-only root overlaps local_path {} of a root \
                     that syncs both ways; Box changes would be written into the upload-only folder",
                    upload.local_path.display(),
                    both.local_path.display()
                );
            }
            if let Some(trash) = both.resolved_remote_trash_path() {
                let trash_path = resolve_existing(&trash);
                if upload_path.starts_with(&trash_path) || trash_path.starts_with(&upload_path) {
                    anyhow::bail!(
                        "local_path {} of an upload-only root overlaps remote_trash_path {} of \
                         root {}; boxyncd would move files into the upload-only folder or \
                         remove empty folders from it",
                        upload.local_path.display(),
                        trash.display(),
                        both.local_path.display()
                    );
                }
            }
        }
    }
    Ok(())
}

/// `path` with the symbolic links in its existing part resolved. In the rest,
/// such as a folder that is not mounted yet, only `..` is resolved.
///
/// Two rounds: in `missing/../link/x` the first one stops at `missing` and
/// gives `link/x`, where `link` exists and still has to be resolved.
fn resolve_existing(path: &Path) -> PathBuf {
    resolve_once(&resolve_once(path))
}

fn resolve_once(path: &Path) -> PathBuf {
    path.ancestors()
        .find_map(|existing| {
            let rest = path.strip_prefix(existing).ok()?;
            let mut resolved = std::fs::canonicalize(existing).ok()?;
            for part in rest.components() {
                match part {
                    std::path::Component::ParentDir => {
                        resolved.pop();
                    }
                    part => resolved.push(part),
                }
            }
            Some(resolved)
        })
        .unwrap_or_else(|| path.to_path_buf())
}

pub fn load_config(path: Option<&Path>) -> Result<Config> {
    let explicit_path = path.map(Path::to_path_buf);
    let path = match path {
        Some(p) => p.to_path_buf(),
        None => default_config_path()?,
    };

    let content = match std::fs::read_to_string(&path) {
        Ok(c) => c,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if offer_create_config(&path)? {
                std::process::exit(0);
            }
            anyhow::bail!("No config file — cannot continue.");
        }
        Err(e) => {
            return Err(e)
                .with_context(|| format!("Failed to read config file: {}", path.display()));
        }
    };

    let mut config: Config = toml::from_str(&content)
        .with_context(|| format!("Failed to parse config file: {}", path.display()))?;
    config.config_path = explicit_path;

    // Only require credentials in the config when no built-in values are available
    if config.auth.client_id.is_empty() && !has_builtin_credentials() {
        anyhow::bail!(
            "auth.client_id is empty and no built-in credentials are available.\n\
             Set client_id/client_secret in [auth] or use an official release build."
        );
    }
    if config.auth.client_secret.is_empty() && !has_builtin_credentials() {
        anyhow::bail!(
            "auth.client_secret is empty and no built-in credentials are available.\n\
             Set client_id/client_secret in [auth] or use an official release build."
        );
    }

    for root in &config.sync {
        root.validate()?;
    }
    check_local_overlaps(&config.sync)?;

    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root(extra: &str) -> SyncRoot {
        toml::from_str(&format!("local_path='/s'\nbox_folder_id='1'\n{extra}")).unwrap()
    }

    use crate::util::rules::{Rule, RuleList};

    /// Check roots given as `(local_path, direction)`.
    fn overlap_check(roots: &[(&Path, &str)]) -> Result<()> {
        let roots: Vec<SyncRoot> = roots
            .iter()
            .map(|(path, direction)| {
                let mut r = root(&format!("direction='{direction}'"));
                r.local_path = path.to_path_buf();
                r
            })
            .collect();
        check_local_overlaps(&roots)
    }

    #[test]
    fn upload_only_folder_must_not_overlap_a_two_way_one() {
        let share = Path::new("/no-such-dir/share");
        let lib = Path::new("/no-such-dir/share/lib");
        for (upload, both) in [
            (share, share),
            (share, lib),
            (lib, share),
            (share, Path::new("/no-such-dir/./share/")),
        ] {
            for roots in [
                [(upload, "upload"), (both, "both")],
                [(both, "both"), (upload, "upload")],
            ] {
                let err = overlap_check(&roots).unwrap_err().to_string();
                for path in [upload, both] {
                    assert!(err.contains(&path.display().to_string()), "{err}");
                }
            }
        }
        // Not the same folder, although the text starts the same.
        let sibling = Path::new("/no-such-dir/share2");
        overlap_check(&[(share, "upload"), (sibling, "both")]).unwrap();
        // Harmless: neither root writes where the other must not.
        overlap_check(&[(share, "upload"), (lib, "upload")]).unwrap();
        overlap_check(&[(share, "both"), (lib, "both")]).unwrap();
    }

    #[test]
    fn local_trash_must_not_overlap_an_upload_only_folder() {
        let check = |trash: &str| {
            let mut upload = root("direction='upload'");
            upload.local_path = "/no-such-dir/share/up".into();
            let mut both = root(&format!("remote_trash_path='{trash}'"));
            both.local_path = "/no-such-dir/both".into();
            check_local_overlaps(&[both, upload])
        };
        for trash in [
            "/no-such-dir/share/up",
            "/no-such-dir/share/up/.trash",
            // The cleanup removes empty folders anywhere below the trash.
            "/no-such-dir/share",
            // Relative to local_path.
            "../share/up/.trash",
        ] {
            let err = check(trash).unwrap_err().to_string();
            assert!(err.contains("remote_trash_path"), "{err}");
            assert!(err.contains(trash), "{err}");
            assert!(err.contains("/no-such-dir/share/up"), "{err}");
        }
        for trash in [".trash", "/no-such-dir/share/up2", "../share/trash"] {
            check(trash).unwrap();
        }
    }

    #[test]
    fn local_overlap_is_found_through_symbolic_links() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real");
        let link = dir.path().join("link");
        std::fs::create_dir_all(real.join("lib")).unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();
        for below in ["lib", "not-there-yet", "../missing/../link/lib"] {
            let err = overlap_check(&[(&link.join(below), "upload"), (&real, "both")]);
            assert!(err.is_err(), "{below}");
        }
    }

    #[test]
    fn load_config_refuses_overlapping_local_folders() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(
            &path,
            "[auth]\nclient_id='a'\nclient_secret='b'\n\
             [[sync]]\nlocal_path='/no-such-dir/s'\nbox_folder_id='1'\n\
             [[sync]]\nlocal_path='/no-such-dir/s/l'\nbox_folder_id='2'\ndirection='upload'\n",
        )
        .unwrap();
        let err = load_config(Some(&path)).unwrap_err().to_string();
        assert!(err.contains("/no-such-dir/s/l"), "{err}");
    }

    #[test]
    fn rules_key_parses_in_order() {
        let r = root("rules=['INC *','EXC *.tmp','INC keep.tmp']");
        assert_eq!(
            r.rule_list(),
            vec![
                Rule::Inc("*".into()),
                Rule::Exc("*.tmp".into()),
                Rule::Inc("keep.tmp".into())
            ]
        );
    }

    #[test]
    fn selects_nothing_cases() {
        assert!(root("rules=[]").selects_nothing());
        assert!(root("rules=['EXC **']").selects_nothing());
        assert!(root("include=[]").selects_nothing());
        assert!(!root("").selects_nothing());
        assert!(!root("rules=['EXC **','INC a']").selects_nothing());
    }

    #[test]
    fn legacy_rules_hint_lists_equivalent_rules() {
        assert_eq!(
            root("exclude=['*.tmp']").legacy_rules_hint().as_deref(),
            Some(r#"rules = ["INC *", "EXC *.tmp"]"#)
        );
        assert_eq!(
            root("include=['a']").legacy_rules_hint().as_deref(),
            Some(r#"rules = ["INC a"]"#)
        );
        assert_eq!(root("rules=['INC *']").legacy_rules_hint(), None);
        assert_eq!(root("").legacy_rules_hint(), None);
    }

    #[test]
    fn default_rules_select_everything() {
        assert_eq!(root("").rule_list(), vec![Rule::Inc("*".into())]);
    }

    #[test]
    fn legacy_keys_keep_their_selection() {
        let r = root("exclude=['*.tmp','Projects/old']\ninclude=['Projects','Docs']");
        assert_eq!(
            r.rule_list(),
            vec![
                Rule::Inc("Projects".into()),
                Rule::Inc("Docs".into()),
                Rule::Exc("*.tmp".into()),
                Rule::Exc("Projects/old".into())
            ]
        );
        let l = RuleList::new(&r.rule_list());
        for (p, want) in [
            ("Projects/a", true),
            ("Projects/old/a", false),
            ("Docs/x.tmp", false),
            ("Other/a", false),
        ] {
            assert_eq!(l.selects(p), want, "{p}");
        }
    }

    #[test]
    fn bad_config_rules_are_rejected() {
        for bad in [
            "rules=['INCLUDE x']",
            "rules=['INC']",
            "rules=['CNF abc']",
            "rules=['INC *']\ninclude=['*']",
            "rules=['INC *']\nexclude=['x']",
        ] {
            let e = root(bad).validate().unwrap_err().to_string();
            assert!(e.contains("/s"), "{bad}: {e}");
        }
        for (bad, entry) in [
            ("rules=['INCLUDE x']", "'INCLUDE x'"),
            ("rules=['INC']", "'INC'"),
            ("rules=['CNF abc']", "'CNF abc'"),
        ] {
            let e = root(bad).validate().unwrap_err().to_string();
            assert!(e.contains(entry), "{bad}: {e}");
        }
        assert!(root("rules=['INC *','exc *.tmp']").validate().is_ok());
    }

    #[test]
    fn filter_file_must_stay_below_root() {
        for bad in ["/etc/x", "../x", "a/../../x", "", ".", "./", "sub/"] {
            let r = root(&format!("filter_file='{bad}'"));
            assert!(r.validate().is_err(), "{bad}");
        }
        assert!(root("filter_file='sub/f.txt'").validate().is_ok());
        assert!(root("").validate().is_ok());
    }

    #[test]
    fn report_name_derivation() {
        let mk = |f: &str| root(&format!("filter_file='{f}'")).report_rel();
        assert_eq!(
            mk("boxyncd-filter.txt").as_deref(),
            Some("boxyncd-filter-report.txt")
        );
        assert_eq!(mk("sub/f.txt").as_deref(), Some("sub/f-report.txt"));
        assert_eq!(mk("filter").as_deref(), Some("filter-report"));
        assert_eq!(mk(".boxyncd").as_deref(), Some(".boxyncd-report"));
        assert_eq!(root("").report_rel(), None);
    }

    #[test]
    fn leading_dot_is_normalised() {
        let r = root("filter_file='./f.txt'");
        assert!(r.validate().is_ok());
        assert_eq!(r.filter_rel().as_deref(), Some("f.txt"));
        assert_eq!(r.report_rel().as_deref(), Some("f-report.txt"));
        let r = root("filter_file='./sub/./f.txt'");
        assert_eq!(r.filter_rel().as_deref(), Some("sub/f.txt"));
        assert_eq!(r.report_rel().as_deref(), Some("sub/f-report.txt"));
    }

    #[test]
    fn multi_level_trash_path_is_excluded_locally() {
        use crate::util::glob::PatternSet;
        let r = root("remote_trash_path='.trash/sub'");
        let set = PatternSet::new(&r.fixed_local_excludes());
        assert!(set.any_match(".trash/sub"));
        assert!(set.any_match(".trash/sub/x/y.txt"));
        assert!(!set.any_match(".trash/other"));
    }

    #[test]
    fn direction_defaults_to_both() {
        let r = root("");
        assert!(r.validate().is_ok());
        assert_eq!(r.direction(), Direction::Both);
        assert!(!r.is_upload_only());
    }

    #[test]
    fn direction_upload_parses() {
        let r = root("direction='upload'");
        assert!(r.validate().is_ok());
        assert_eq!(r.direction(), Direction::Upload);
        assert!(r.is_upload_only());
    }

    #[test]
    fn direction_both_parses() {
        let r = root("direction='both'");
        assert!(r.validate().is_ok());
        assert_eq!(r.direction(), Direction::Both);
    }

    #[test]
    fn direction_unknown_value_is_error() {
        let e = root("direction='down'").validate().unwrap_err().to_string();
        for want in ["direction", "down", "/s"] {
            assert!(e.contains(want), "{want}: {e}");
        }
    }

    #[test]
    fn upload_with_remote_trash_path_is_error() {
        let r = root("direction='upload'\nremote_trash_path='.trash'");
        let e = r.validate().unwrap_err().to_string();
        for want in ["/s", "remote_trash_path"] {
            assert!(e.contains(want), "{want}: {e}");
        }
        assert!(root("remote_trash_path='.trash'").validate().is_ok());
    }

    #[test]
    fn cli_prefix_names_explicit_config() {
        let mut cfg = auth_only_config();
        assert_eq!(cfg.cli_prefix(), "boxyncd");
        cfg.config_path = Some(PathBuf::from("/opt/boxyncd/config.toml"));
        assert_eq!(cfg.cli_prefix(), "boxyncd -c /opt/boxyncd/config.toml");
        cfg.config_path = Some(PathBuf::from("/opt/box sync/config.toml"));
        assert_eq!(cfg.cli_prefix(), "boxyncd -c '/opt/box sync/config.toml'");
    }
}
