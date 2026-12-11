//! `%{key}` interpolation, reserved-key checks, and HTML-safe translation rules.

use std::collections::BTreeMap;

use crate::i18n::I18nError;

/// Reserved option keys that cannot be used as interpolation variables
/// (`I18n::RESERVED_KEYS` in the Ruby `i18n` gem).
pub(crate) const RESERVED_KEYS: &[&str] =
    &["scope", "default", "locale", "raise", "fallback", "throw", "deep_interpolation", "separator", "object", "resolve", "exception_handler"];

/// An interpolation argument value. Numbers preserve their numeric value so
/// `count` drives pluralization accurately; `SafeHtml` bypasses HTML escaping
/// inside `*_html` translations.
#[derive(Clone, Debug, PartialEq)]
pub enum ArgValue {
    Str(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    SafeHtml(String),
}

impl ArgValue {
    pub(crate) fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Int(n) => Some(*n as f64),
            Self::Float(n) => Some(*n),
            _ => None,
        }
    }

    pub(crate) fn display(&self, html_escape: bool) -> String {
        match self {
            Self::Str(s) => {
                if html_escape {
                    crate::view::h(s)
                } else {
                    s.clone()
                }
            }
            Self::SafeHtml(s) => s.clone(),
            Self::Int(n) => n.to_string(),
            Self::Float(n) => n.to_string(),
            Self::Bool(b) => b.to_string(),
        }
    }
}

impl From<&str> for ArgValue {
    fn from(s: &str) -> Self {
        Self::Str(s.to_string())
    }
}

impl From<String> for ArgValue {
    fn from(s: String) -> Self {
        Self::Str(s)
    }
}

impl From<&String> for ArgValue {
    fn from(s: &String) -> Self {
        Self::Str(s.clone())
    }
}

impl From<i64> for ArgValue {
    fn from(n: i64) -> Self {
        Self::Int(n)
    }
}

impl From<i32> for ArgValue {
    fn from(n: i32) -> Self {
        Self::Int(i64::from(n))
    }
}

impl From<usize> for ArgValue {
    fn from(n: usize) -> Self {
        Self::Int(n as i64)
    }
}

impl From<f64> for ArgValue {
    fn from(n: f64) -> Self {
        Self::Float(n)
    }
}

impl From<bool> for ArgValue {
    fn from(b: bool) -> Self {
        Self::Bool(b)
    }
}

/// Rails `ActiveSupport::HtmlSafeTranslation.html_safe_translation_key?`:
/// matches `/(?:_|\b)html\z/` — e.g. `hello_html`, `title.html`, `html`,
/// but not `xhtml` or `myhtml`.
pub fn html_safe_key(key: &str) -> bool {
    let last = key.rsplit('.').next().unwrap_or(key);
    last == "html" || last.ends_with("_html")
}

/// Checks that no caller-supplied interpolation key collides with
/// `I18n::RESERVED_KEYS`.
pub(crate) fn check_reserved_keys(vars: &BTreeMap<String, ArgValue>) -> Result<(), I18nError> {
    for key in vars.keys() {
        if RESERVED_KEYS.contains(&key.as_str()) {
            return Err(I18nError::ReservedInterpolationKey { key: key.clone() });
        }
    }
    Ok(())
}

/// Expands `%{var}` placeholders in `template` (and turns `%%{var}` into
/// literal `%{var}`, matching `I18n::interpolate_hash`).
pub(crate) fn interpolate(template: &str, vars: &BTreeMap<String, ArgValue>, html_escape: bool) -> Result<String, I18nError> {
    if !template.contains("%{") {
        return Ok(template.to_string());
    }
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(idx) = rest.find("%{") {
        if idx > 0 && rest.as_bytes()[idx - 1] == b'%' {
            out.push_str(&rest[..idx - 1]);
            out.push_str("%{");
            rest = &rest[idx + 2..];
            continue;
        }
        out.push_str(&rest[..idx]);
        let after = &rest[idx + 2..];
        let Some(end) = after.find('}') else {
            out.push_str("%{");
            rest = after;
            break;
        };
        let name = &after[..end];
        if name.is_empty() || name.contains('%') || name.contains('{') {
            out.push_str("%{");
            out.push_str(name);
            out.push('}');
            rest = &after[end + 1..];
            continue;
        }
        if RESERVED_KEYS.contains(&name) {
            return Err(I18nError::ReservedInterpolationKey { key: name.to_string() });
        }
        let value = vars.get(name).ok_or_else(|| I18nError::MissingInterpolationArgument { key: name.to_string(), string: template.to_string() })?;
        out.push_str(&value.display(html_escape));
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}
