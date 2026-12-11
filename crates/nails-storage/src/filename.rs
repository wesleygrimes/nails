//! `ActiveStorage::Filename`: encapsulates a filename with sanitization and
//! extension/base helpers, comparable case-insensitively.

use std::cmp::Ordering;
use std::fmt;
use std::path::Path;

use serde::{Deserialize, Serialize, Serializer};

/// Characters replaced with `-` by Rails' `ActiveStorage::Filename#sanitized`.
const UNSAFE_CHARS: &[char] = &['\u{202E}', '\u{0000}', '%', '$', '|', ':', ';', '/', '<', '>', '?', '*', '"', '\t', '\r', '\n', '\\'];

/// `ActiveStorage::Filename`
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(transparent)]
pub struct Filename(String);

impl Filename {
    pub fn new(filename: impl Into<String>) -> Self {
        Self(filename.into())
    }

    pub fn wrap(filename: impl Into<Filename>) -> Self {
        filename.into()
    }

    /// Returns the sanitized filename (`foo:bar.jpg` -> `foo-bar.jpg`).
    pub fn sanitized(&self) -> String {
        self.0.trim().chars().map(|c| if UNSAFE_CHARS.contains(&c) { '-' } else { c }).collect()
    }

    /// Returns the part of the filename preceding any extension:
    /// `"racecar.jpg"` -> `"racecar"`, `".gitignore"` -> `".gitignore"`.
    pub fn base(&self) -> String {
        let s = self.sanitized();
        let ext = self.extension_with_delimiter();
        if ext.is_empty() { s } else { s.strip_suffix(&ext).unwrap_or(&s).to_string() }
    }

    /// Returns the extension with its leading dot (`".jpg"`), or `""` when none
    /// or when the filename is a dotfile without an extension (`".gitignore"`).
    pub fn extension_with_delimiter(&self) -> String {
        let s = self.sanitized();
        let name = Path::new(&s).file_name().and_then(|n| n.to_str()).unwrap_or(&s);
        let Some((stem, ext)) = name.rsplit_once('.') else {
            return String::new();
        };
        if stem.is_empty() || ext.is_empty() {
            return String::new();
        }
        format!(".{ext}")
    }

    /// Returns the extension without its leading dot (`"jpg"`), or `""`.
    pub fn extension_without_delimiter(&self) -> String {
        self.extension_with_delimiter().strip_prefix('.').unwrap_or("").to_string()
    }

    /// Alias for [`Filename::extension_without_delimiter`].
    pub fn extension(&self) -> String {
        self.extension_without_delimiter()
    }

    /// Raw (unsanitized) filename string as stored.
    pub fn raw(&self) -> &str {
        &self.0
    }
}

impl From<String> for Filename {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for Filename {
    fn from(value: &str) -> Self {
        Self(value.to_string())
    }
}

impl fmt::Display for Filename {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.sanitized())
    }
}

impl PartialEq for Filename {
    fn eq(&self, other: &Self) -> bool {
        self.sanitized().to_lowercase() == other.sanitized().to_lowercase()
    }
}

impl Eq for Filename {}

impl PartialOrd for Filename {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Filename {
    fn cmp(&self, other: &Self) -> Ordering {
        self.sanitized().to_lowercase().cmp(&other.sanitized().to_lowercase())
    }
}

impl Serialize for Filename {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.sanitized())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: ActiveStorage::Filename#base, #extension, #sanitized, #<=>
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Filename.html
    #[test]
    fn filename_parts_sanitization_and_ordering() {
        let f = Filename::new("racecar.jpg");
        assert_eq!(f.base(), "racecar");
        assert_eq!(f.extension_with_delimiter(), ".jpg");
        assert_eq!(f.extension(), "jpg");

        let dot = Filename::new(".gitignore");
        assert_eq!(dot.base(), ".gitignore");
        assert_eq!(dot.extension_with_delimiter(), "");
        assert_eq!(dot.extension(), "");

        assert_eq!(Filename::new("foo:bar/baz\\qux\u{202E}.jpg").sanitized(), "foo-bar-baz-qux-.jpg");
        assert_eq!(Filename::new("  hello\0world?.txt  ").sanitized(), "hello-world-.txt");
        assert_eq!(Filename::new("Alpha.jpg"), Filename::new("alpha.jpg"));
        assert!(Filename::new("a.jpg") < Filename::new("B.jpg"));
    }
}
