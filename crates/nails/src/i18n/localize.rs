//! `I18n.l` / `I18n.localize` for [`Date`], [`DateTime`], and [`jiff::ZonedDateTime`],
//! plus Action View's `distance_of_time_in_words` and `relative_time_in_words`.

use crate::i18n::store::{Node, Store};
use crate::i18n::{I18nError, translate};
use crate::{Date, DateTime};

mod private {
    use crate::{Date, DateTime};

    pub enum Temporal<'a> {
        Date(Date),
        DateTime(DateTime),
        Zoned(&'a jiff::ZonedDateTime),
    }

    pub trait Sealed {
        fn as_temporal(&self) -> Temporal<'_>;
    }
}

use private::Temporal;

/// Anything `i18n::l` / `i18n::localize` can format ([`Date`], [`DateTime`], [`jiff::ZonedDateTime`]).
pub trait Localizable: private::Sealed {}

impl private::Sealed for Date {
    fn as_temporal(&self) -> Temporal<'_> {
        Temporal::Date(*self)
    }
}
impl Localizable for Date {}

impl private::Sealed for DateTime {
    fn as_temporal(&self) -> Temporal<'_> {
        Temporal::DateTime(*self)
    }
}
impl Localizable for DateTime {}

impl private::Sealed for jiff::ZonedDateTime {
    fn as_temporal(&self) -> Temporal<'_> {
        Temporal::Zoned(self)
    }
}
impl Localizable for jiff::ZonedDateTime {}

impl<T: Localizable + ?Sized> private::Sealed for &T {
    fn as_temporal(&self) -> Temporal<'_> {
        (**self).as_temporal()
    }
}
impl<T: Localizable + ?Sized> Localizable for &T {}

impl Temporal<'_> {
    fn scope(&self) -> &'static str {
        match self {
            Self::Date(_) => "date",
            Self::DateTime(_) | Self::Zoned(_) => "time",
        }
    }

    fn weekday_sunday0(&self) -> usize {
        let wd = match self {
            Self::Date(d) => d.weekday(),
            Self::DateTime(dt) => dt.date().weekday(),
            Self::Zoned(z) => z.weekday(),
        };
        wd.to_sunday_zero_offset() as usize
    }

    fn month_1(&self) -> usize {
        let m = match self {
            Self::Date(d) => d.month(),
            Self::DateTime(dt) => dt.date().month(),
            Self::Zoned(z) => z.month(),
        };
        m as usize
    }

    fn hour_24(&self) -> Option<i8> {
        match self {
            Self::Date(_) => None,
            Self::DateTime(dt) => Some(dt.hour()),
            Self::Zoned(z) => Some(z.hour()),
        }
    }

    fn format_jiff(&self, pattern: &str) -> String {
        match self {
            Self::Date(d) => d.strftime(pattern).to_string(),
            Self::DateTime(dt) => dt.strftime(pattern).to_string(),
            Self::Zoned(z) => z.strftime(pattern).to_string(),
        }
    }
}

pub(crate) fn format_localizable<T: Localizable + ?Sized>(store: &Store, locale: &str, value: &T, format: &str) -> Result<String, I18nError> {
    if !store.locale_available(locale) {
        return Err(I18nError::InvalidLocale { locale: locale.to_string() });
    }
    let temporal = value.as_temporal();
    let scope = temporal.scope();
    let pattern = if format.contains('%') {
        format.to_string()
    } else {
        let key = format!("{scope}.formats.{format}");
        store
            .lookup(locale, &key)
            .and_then(Node::as_str)
            .map(ToString::to_string)
            .ok_or_else(|| I18nError::MissingTranslation { locale: locale.to_string(), key })?
    };

    let expanded = expand_locale_tokens(store, locale, &temporal, &pattern);
    Ok(temporal.format_jiff(&expanded))
}

/// Replaces `%A`, `%a`, `%B`, `%b`, `%^A`, `%^a`, `%^B`, `%^b`, `%p`, `%P`
/// from the locale's YAML tables (and `%z` -> `+0000` for civil UTC `DateTime`),
/// escaping any `%` inside localized strings so `jiff::strftime` treats them literally.
fn expand_locale_tokens(store: &Store, locale: &str, value: &Temporal<'_>, pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len() + 16);
    let mut chars = pattern.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '%' {
            out.push(c);
            continue;
        }
        let Some(&next) = chars.peek() else {
            out.push('%');
            break;
        };
        if next == '%' {
            chars.next();
            out.push_str("%%");
            continue;
        }
        let upper = if next == '^' {
            chars.next();
            true
        } else {
            false
        };
        let Some(&spec) = chars.peek() else {
            out.push('%');
            if upper {
                out.push('^');
            }
            break;
        };
        let replacement = match spec {
            'A' => lookup_seq(store, locale, "date.day_names", value.weekday_sunday0()),
            'a' => lookup_seq(store, locale, "date.abbr_day_names", value.weekday_sunday0()),
            'B' => lookup_seq(store, locale, "date.month_names", value.month_1()),
            'b' | 'h' => lookup_seq(store, locale, "date.abbr_month_names", value.month_1()),
            'p' | 'P' => value.hour_24().and_then(|h| {
                let key = if h < 12 { "time.am" } else { "time.pm" };
                store.lookup(locale, key).and_then(Node::as_str).map(|s| if spec == 'p' { s.to_uppercase() } else { s.to_lowercase() })
            }),
            'z' if matches!(value, Temporal::DateTime(_)) => Some("+0000".into()),
            _ => None,
        };
        if let Some(text) = replacement {
            chars.next();
            let text = if upper { text.to_uppercase() } else { text };
            out.push_str(&text.replace('%', "%%"));
        } else {
            out.push('%');
            if upper {
                out.push('^');
            }
        }
    }
    out
}

fn lookup_seq(store: &Store, locale: &str, key: &str, index: usize) -> Option<String> {
    store.lookup(locale, key)?.as_seq()?.get(index)?.clone()
}

/// Rails `ActionView::Helpers::DateHelper#distance_of_time_in_words`.
/// Uses the `datetime.distance_in_words` scope from the active locale.
pub fn distance_of_time_in_words(from: DateTime, to: DateTime, include_seconds: bool) -> String {
    let secs = from.until(to).map_or(0, |span| span.total(jiff::Unit::Second).map_or(0, |s| s.abs().round() as i64));
    let mins = (secs + 30) / 60;
    let scope = "datetime.distance_in_words";
    let t_count = |key: &str, count: i64| translate(key).scope(scope).count(count).resolve();

    match mins {
        0..=1 => {
            if !include_seconds {
                return if mins == 0 { t_count("less_than_x_minutes", 1) } else { t_count("x_minutes", 1) };
            }
            match secs {
                0..=4 => t_count("less_than_x_seconds", 5),
                5..=9 => t_count("less_than_x_seconds", 10),
                10..=19 => t_count("less_than_x_seconds", 20),
                20..=39 => translate("half_a_minute").scope(scope).resolve(),
                40..=59 => t_count("less_than_x_minutes", 1),
                _ => t_count("x_minutes", 1),
            }
        }
        2..=44 => t_count("x_minutes", mins),
        45..=89 => t_count("about_x_hours", 1),
        90..=1439 => t_count("about_x_hours", (mins + 30) / 60),
        1440..=2519 => t_count("x_days", 1),
        2520..=43_199 => t_count("x_days", (mins + 720) / 1440),
        43_200..=86_399 => t_count("about_x_months", (mins + 21_600) / 43_200),
        86_400..=525_599 => t_count("x_months", (mins + 21_600) / 43_200),
        _ => {
            let years = mins / 525_600;
            let remainder = mins % 525_600;
            if remainder < 131_400 {
                t_count("about_x_years", years)
            } else if remainder < 394_200 {
                t_count("over_x_years", years)
            } else {
                t_count("almost_x_years", years + 1)
            }
        }
    }
}

/// Rails 8.1 `ActionView::Helpers::DateHelper#relative_time_in_words`.
/// Uses `datetime.relative.{future,past}` combined with `distance_of_time_in_words`.
pub fn relative_time_in_words(target: DateTime, include_seconds: bool) -> String {
    let now = crate::now();
    let distance = distance_of_time_in_words(now, target, include_seconds);
    let key = if target > now { "future" } else { "past" };
    translate(key).scope("datetime.relative").var("time", distance).resolve()
}
