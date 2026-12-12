//! CLDR-compatible pluralization rules for `I18n.t(..., count: n)`.
//!
//! Matches the Ruby `i18n` gem's default English rule (including the explicit
//! `zero` entry override when `count == 0` and the dictionary defines `zero:`)
//! and ships built-in CLDR rules for common language families.

/// CLDR plural categories.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PluralCategory {
    Zero,
    One,
    Two,
    Few,
    Many,
    Other,
}

impl PluralCategory {
    pub const fn as_key(self) -> &'static str {
        match self {
            Self::Zero => "zero",
            Self::One => "one",
            Self::Two => "two",
            Self::Few => "few",
            Self::Many => "many",
            Self::Other => "other",
        }
    }
}

/// Custom pluralization function for a locale (`fn(count) -> PluralCategory`).
pub type PluralRule = fn(f64) -> PluralCategory;

/// Picks the plural key for `locale` and `count`.
///
/// Matches Rails (`guides/source/i18n.md#pluralization`): if `count == 0` and
/// the translation table defines an explicit `zero` entry, `zero` wins before
/// consulting the locale's plural rule.
#[allow(clippy::float_cmp)]
pub(crate) fn select_key(locale: &str, count: f64, has_zero: bool, custom_rule: Option<PluralRule>) -> &'static str {
    if count == 0.0 && has_zero {
        return PluralCategory::Zero.as_key();
    }
    let rule = custom_rule.unwrap_or_else(|| builtin_rule(locale));
    rule(count).as_key()
}

/// Built-in CLDR cardinal plural rules, matched by primary language subtag.
pub(crate) fn builtin_rule(locale: &str) -> PluralRule {
    let lang = locale.split(['-', '_']).next().unwrap_or(locale).to_ascii_lowercase();
    match lang.as_str() {
        "ja" | "zh" | "ko" | "vi" | "th" | "id" | "ms" | "tr" => |_| PluralCategory::Other,
        "fr" | "pt" | "hi" => french_like,
        "ru" | "uk" | "be" | "sr" | "hr" | "bs" => east_slavic,
        "pl" => polish,
        "cs" | "sk" => czech_slovak,
        "ar" => arabic,
        _ => english,
    }
}

#[allow(clippy::float_cmp)]
fn english(n: f64) -> PluralCategory {
    if n == 1.0 { PluralCategory::One } else { PluralCategory::Other }
}

#[allow(clippy::float_cmp)]
fn french_like(n: f64) -> PluralCategory {
    if n.fract() == 0.0 && (n == 0.0 || n == 1.0) { PluralCategory::One } else { PluralCategory::Other }
}

fn east_slavic(n: f64) -> PluralCategory {
    if n.fract() != 0.0 {
        return PluralCategory::Other;
    }
    let abs = n.abs() as u64;
    let mod10 = abs % 10;
    let mod100 = abs % 100;
    if mod10 == 1 && mod100 != 11 {
        PluralCategory::One
    } else if (2..=4).contains(&mod10) && !(12..=14).contains(&mod100) {
        PluralCategory::Few
    } else {
        PluralCategory::Many
    }
}

fn polish(n: f64) -> PluralCategory {
    if n.fract() != 0.0 {
        return PluralCategory::Other;
    }
    let abs = n.abs() as u64;
    if abs == 1 {
        return PluralCategory::One;
    }
    let mod10 = abs % 10;
    let mod100 = abs % 100;
    if (2..=4).contains(&mod10) && !(12..=14).contains(&mod100) { PluralCategory::Few } else { PluralCategory::Many }
}

fn czech_slovak(n: f64) -> PluralCategory {
    if n.fract() != 0.0 {
        return PluralCategory::Many;
    }
    match n.abs() as u64 {
        1 => PluralCategory::One,
        2..=4 => PluralCategory::Few,
        _ => PluralCategory::Other,
    }
}

fn arabic(n: f64) -> PluralCategory {
    if n.fract() != 0.0 {
        return PluralCategory::Other;
    }
    let abs = n.abs() as u64;
    let mod100 = abs % 100;
    match abs {
        0 => PluralCategory::Zero,
        1 => PluralCategory::One,
        2 => PluralCategory::Two,
        _ if (3..=10).contains(&mod100) => PluralCategory::Few,
        _ if (11..=99).contains(&mod100) => PluralCategory::Many,
        _ => PluralCategory::Other,
    }
}
