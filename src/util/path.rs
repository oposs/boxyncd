use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result};
use serde::Deserialize;

/// 8-bit character set assumed for local file names that are not valid UTF-8.
///
/// Such names are decoded with this charset into the sync key (and the Box
/// name); the mapping is one byte per character in both directions, so the
/// key can be turned back into the exact on-disk bytes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
pub enum LegacyCharset {
    #[default]
    #[serde(rename = "latin1", alias = "iso-8859-1")]
    Latin1,
    #[serde(rename = "iso-8859-15", alias = "latin9")]
    Iso8859_15,
    #[serde(rename = "windows-1252", alias = "cp1252")]
    Windows1252,
}

/// Bytes 0xA4..=0xBE where ISO-8859-15 differs from Latin-1.
const ISO8859_15_DIFF: [(u8, char); 8] = [
    (0xA4, '\u{20AC}'),
    (0xA6, '\u{0160}'),
    (0xA8, '\u{0161}'),
    (0xB4, '\u{017D}'),
    (0xB8, '\u{017E}'),
    (0xBC, '\u{0152}'),
    (0xBD, '\u{0153}'),
    (0xBE, '\u{0178}'),
];

/// Windows-1252 for 0x80..=0x9F. Unassigned bytes map to the C1 control
/// character of the same value (as WHATWG does), keeping the mapping reversible.
const WINDOWS1252_HIGH: [char; 32] = [
    '\u{20AC}', '\u{0081}', '\u{201A}', '\u{0192}', '\u{201E}', '\u{2026}', '\u{2020}', '\u{2021}',
    '\u{02C6}', '\u{2030}', '\u{0160}', '\u{2039}', '\u{0152}', '\u{008D}', '\u{017D}', '\u{008F}',
    '\u{0090}', '\u{2018}', '\u{2019}', '\u{201C}', '\u{201D}', '\u{2022}', '\u{2013}', '\u{2014}',
    '\u{02DC}', '\u{2122}', '\u{0161}', '\u{203A}', '\u{0153}', '\u{009D}', '\u{017E}', '\u{0178}',
];

impl LegacyCharset {
    fn decode_byte(self, b: u8) -> char {
        match self {
            Self::Latin1 => char::from(b),
            Self::Iso8859_15 => ISO8859_15_DIFF
                .iter()
                .find(|(byte, _)| *byte == b)
                .map_or(char::from(b), |(_, c)| *c),
            Self::Windows1252 if (0x80..=0x9F).contains(&b) => {
                WINDOWS1252_HIGH[(b - 0x80) as usize]
            }
            Self::Windows1252 => char::from(b),
        }
    }

    fn encode_char(self, c: char) -> Option<u8> {
        (0u8..=255).find(|&b| self.decode_byte(b) == c)
    }

    /// Decode raw name bytes into a string, one character per byte.
    pub fn decode(self, bytes: &[u8]) -> String {
        bytes.iter().map(|&b| self.decode_byte(b)).collect()
    }

    /// Encode a string back into raw bytes. None if a character has no byte.
    pub fn encode(self, s: &str) -> Option<Vec<u8>> {
        s.chars().map(|c| self.encode_char(c)).collect()
    }
}

/// Turn one on-disk name into its sync-key form. Valid UTF-8 is kept as is;
/// anything else is decoded with `charset`. The flag is true when decoded.
pub fn name_to_key(name: &OsStr, charset: LegacyCharset) -> (String, bool) {
    match name.to_str() {
        Some(s) => (s.to_string(), false),
        None => (charset.decode(name.as_bytes()), true),
    }
}

/// Compute the relative path from `base` to `full`.
/// Both paths should be absolute. Returns a forward-slash separated string
/// suitable for use as a platform-independent sync key. Path components that
/// are not valid UTF-8 are decoded with `charset`.
pub fn relative_path(base: &Path, full: &Path, charset: LegacyCharset) -> Result<String> {
    let rel = full
        .strip_prefix(base)
        .with_context(|| format!("{} is not under {}", full.display(), base.display()))?;

    let parts: Vec<String> = rel
        .components()
        .filter_map(|c| match c {
            Component::Normal(n) => Some(name_to_key(n, charset).0),
            _ => None,
        })
        .collect();
    Ok(parts.join("/"))
}

/// Map a sync key back to the path on disk. Each component is taken as UTF-8
/// if that name exists; otherwise, if its legacy-charset byte form exists,
/// that is used. Components that exist in neither form (new entries) stay
/// UTF-8. A form that cannot be checked counts as existing, so that the caller
/// gets its error instead of "not found". ASCII keys take a fast path with no
/// filesystem access.
pub fn local_path(base: &Path, relative: &str, charset: LegacyCharset) -> PathBuf {
    local_path_with(base, relative, charset, |p| {
        std::fs::symlink_metadata(p).map(|_| ())
    })
}

/// Whether a stat error means that there is nothing at the path.
pub fn means_absent(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
    )
}

/// [`local_path`] with `stat` as the look at the disk.
fn local_path_with(
    base: &Path,
    relative: &str,
    charset: LegacyCharset,
    stat: impl Fn(&Path) -> std::io::Result<()>,
) -> PathBuf {
    if relative.is_ascii() {
        return base.join(relative);
    }
    let mut cur = base.to_path_buf();
    let mut resolving = true;
    for part in relative.split('/').filter(|p| !p.is_empty()) {
        let utf8 = cur.join(part);
        // A name the file system refuses, such as one that is too long in UTF-8,
        // is not on the disk in that form, but the shorter legacy one may be.
        let no_utf8 =
            |e: std::io::Error| means_absent(&e) || e.kind() == std::io::ErrorKind::InvalidFilename;
        if resolving && stat(&utf8).is_err_and(no_utf8) {
            if let Some(bytes) = charset.encode(part)
                && bytes.as_slice() != part.as_bytes()
            {
                let legacy = cur.join(OsStr::from_bytes(&bytes));
                if !stat(&legacy).is_err_and(|e| means_absent(&e)) {
                    cur = legacy;
                    continue;
                }
            }
            // Neither form exists: nothing below can exist either.
            resolving = false;
        }
        cur = utf8;
    }
    cur
}

/// A path as one word for a POSIX shell, for commands that a user copies.
pub fn shell_quote(path: &str) -> String {
    let safe = |c: char| c.is_ascii_alphanumeric() || "/._-+:,@%=".contains(c);
    if !path.is_empty() && path.chars().all(safe) {
        return path.to_string();
    }
    format!("'{}'", path.replace('\'', r"'\''"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shell_quote_quotes_all_but_safe_characters() {
        for safe in ["/srv/a-b_c.d", "7"] {
            assert_eq!(shell_quote(safe), safe);
        }
        for unsafe_path in ["", "/a b", "/a&b", "/a;b", "/a*", "~/a", "/a\\b", "/Tür"] {
            assert_eq!(shell_quote(unsafe_path), format!("'{unsafe_path}'"));
        }
        assert_eq!(shell_quote("/it's"), r"'/it'\''s'");
    }

    #[test]
    fn relative_path_decodes_latin1_name() {
        let base = Path::new("/srv/sync");
        let mut raw = b"/srv/sync/sub/T".to_vec();
        raw.extend_from_slice(b"\xdcVS\xdcD.pdf");
        let full = Path::new(OsStr::from_bytes(&raw));
        assert_eq!(
            relative_path(base, full, LegacyCharset::Latin1).unwrap(),
            "sub/TÜVSÜD.pdf"
        );
    }

    /// A path that cannot be checked is not absent: the caller must get the
    /// form that gives the error, not one that reads as "not found".
    #[test]
    fn stat_error_does_not_hide_the_name_on_disk() {
        use std::io::ErrorKind::{NotFound, PermissionDenied};
        let base = Path::new("/s");
        let utf8 = base.join("T\u{dc}V/f\u{fc}r");
        let legacy = base
            .join(OsStr::from_bytes(b"T\xdcV"))
            .join(OsStr::from_bytes(b"f\xfcr"));
        let resolve = |stat: &dyn Fn(&Path) -> std::io::Result<()>| {
            local_path_with(base, "T\u{dc}V/f\u{fc}r", LegacyCharset::Latin1, stat)
        };
        let is_legacy = |p: &Path| p.file_name().is_some_and(|n| n.to_str().is_none());

        assert_eq!(
            resolve(&|p| Err(if is_legacy(p) {
                PermissionDenied
            } else {
                NotFound
            }
            .into())),
            legacy
        );
        assert_eq!(
            resolve(&|p| if is_legacy(p) {
                Ok(())
            } else {
                Err(PermissionDenied.into())
            }),
            utf8
        );
        assert_eq!(resolve(&|_| Err(NotFound.into())), utf8);
    }

    #[test]
    fn utf8_name_is_not_reinterpreted() {
        let (key, converted) = name_to_key(OsStr::new("TÜV.pdf"), LegacyCharset::Latin1);
        assert_eq!(key, "TÜV.pdf");
        assert!(!converted);
    }

    #[test]
    fn charsets_decode_their_differences() {
        assert_eq!(LegacyCharset::Latin1.decode(&[0xA4]), "\u{A4}");
        assert_eq!(LegacyCharset::Iso8859_15.decode(&[0xA4]), "€");
        assert_eq!(LegacyCharset::Windows1252.decode(&[0x80]), "€");
        assert_eq!(LegacyCharset::Latin1.decode(&[0x80]), "\u{80}");
    }

    #[test]
    fn every_charset_round_trips_all_bytes() {
        let all: Vec<u8> = (0u8..=255).collect();
        for cs in [
            LegacyCharset::Latin1,
            LegacyCharset::Iso8859_15,
            LegacyCharset::Windows1252,
        ] {
            let s = cs.decode(&all);
            assert_eq!(s.chars().count(), 256, "{cs:?}");
            assert_eq!(cs.encode(&s).as_deref(), Some(all.as_slice()), "{cs:?}");
        }
    }

    #[test]
    fn encode_rejects_unmappable_char() {
        assert_eq!(LegacyCharset::Latin1.encode("€"), None);
    }

    #[test]
    fn local_path_finds_legacy_named_dir_and_file() {
        let dir = tempfile::tempdir().unwrap();
        let legacy_dir = dir.path().join(OsStr::from_bytes(b"M\xfcller"));
        std::fs::create_dir(&legacy_dir).unwrap();
        let legacy_file = legacy_dir.join(OsStr::from_bytes(b"Gr\xfc\xdfe.txt"));
        std::fs::write(&legacy_file, b"x").unwrap();

        let p = local_path(dir.path(), "Müller/Grüße.txt", LegacyCharset::Latin1);
        assert_eq!(p, legacy_file);
    }

    /// 200 bytes in Latin-1 are 400 bytes in UTF-8, more than a name may have.
    #[test]
    fn local_path_finds_a_legacy_name_too_long_in_utf8() {
        let dir = tempfile::tempdir().unwrap();
        let legacy = dir.path().join(OsStr::from_bytes(&[0xfc; 200]));
        std::fs::write(&legacy, b"x").unwrap();
        let key = "\u{fc}".repeat(200);
        assert_eq!(local_path(dir.path(), &key, LegacyCharset::Latin1), legacy);

        std::fs::remove_file(&legacy).unwrap();
        assert_eq!(
            local_path(dir.path(), &key, LegacyCharset::Latin1),
            dir.path().join(&key)
        );
    }

    #[test]
    fn local_path_prefers_utf8_and_keeps_new_names_utf8() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("Grüße.txt"), b"x").unwrap();
        std::fs::write(dir.path().join(OsStr::from_bytes(b"Gr\xfc\xdfe.txt")), b"y").unwrap();
        assert_eq!(
            local_path(dir.path(), "Grüße.txt", LegacyCharset::Latin1),
            dir.path().join("Grüße.txt")
        );
        assert_eq!(
            local_path(dir.path(), "Neu/Ä.txt", LegacyCharset::Latin1),
            dir.path().join("Neu/Ä.txt")
        );
    }

    #[test]
    fn local_path_ascii_fast_path() {
        let base = Path::new("/nonexistent");
        assert_eq!(
            local_path(base, "a/b.txt", LegacyCharset::Latin1),
            base.join("a/b.txt")
        );
    }

    #[test]
    fn test_relative_path() {
        let base = Path::new("/home/user/sync");
        let full = Path::new("/home/user/sync/docs/report.pdf");
        assert_eq!(
            relative_path(base, full, LegacyCharset::Latin1).unwrap(),
            "docs/report.pdf"
        );
    }

    #[test]
    fn test_relative_path_root() {
        let base = Path::new("/home/user/sync");
        let full = Path::new("/home/user/sync/file.txt");
        assert_eq!(
            relative_path(base, full, LegacyCharset::Latin1).unwrap(),
            "file.txt"
        );
    }
}
