//! Zero-dependency recurring schedule parser (5-field cron + Solid Queue / Fugit
//! natural English phrases) and RFC 8536 TZif v2/v3 IANA timezone resolver
//! (including POSIX TZ footer rules and DST gap/fold handling).

use std::path::PathBuf;
use std::time::Duration;

use chrono::{Datelike, NaiveDate, NaiveDateTime, TimeDelta, Timelike};

use crate::DateTime;
use crate::error::{Error, Result};

/// A parsed recurring schedule, either a fixed interval or a calendar cron
/// expression evaluated in a [`TimeZone`].
#[derive(Debug, Clone)]
pub enum Schedule {
    /// Fixed interval (e.g. `every 10 seconds`, `every 90 minutes`).
    Interval { secs: u64, raw: String },
    /// Standard 5-field cron evaluated in `timezone`.
    Cron(Box<CronSchedule>),
}

/// Parsed 5-field cron schedule details.
#[derive(Debug, Clone)]
pub struct CronSchedule {
    pub minute: Vec<u32>,
    pub hour: Vec<u32>,
    pub dom: Vec<u32>,
    pub month: Vec<u32>,
    pub dow: Vec<u32>,
    pub hour_any: bool,
    pub dom_any: bool,
    pub dow_any: bool,
    pub timezone: TimeZone,
    pub raw: String,
}

impl Schedule {
    /// Parses a 5-field cron string, `@hourly`/`@daily`/`@weekly`/`@monthly`/`@yearly`,
    /// or natural English phrasing (`every 5 minutes`, `every hour at minute 12`,
    /// `every day at 3am America/Toronto`, `at 5am every day`, `every weekday at 9am`,
    /// `every monday at 9:30am`).
    pub fn parse(input: &str, default_tz: Option<&str>) -> Result<Self> {
        let raw = input.trim().to_string();
        if raw.is_empty() {
            return Err(Error::Other("recurring schedule cannot be empty".into()));
        }

        let lower = raw.to_ascii_lowercase();
        if lower.starts_with("every ") || lower.starts_with("at ") {
            return parse_natural(&raw, default_tz);
        }

        // Expand @macros (with optional trailing timezone).
        let tokens: Vec<&str> = raw.split_whitespace().collect();
        if let Some(first) = tokens.first()
            && first.starts_with('@')
        {
            let macro_cron = match first.to_ascii_lowercase().as_str() {
                "@hourly" => "0 * * * *",
                "@daily" | "@midnight" => "0 0 * * *",
                "@weekly" => "0 0 * * 0",
                "@monthly" => "0 0 1 * *",
                "@yearly" | "@annually" => "0 0 1 1 *",
                other => return Err(Error::Other(format!("unsupported recurring schedule macro: {other}"))),
            };
            let tz_name = tokens.get(1).copied().or(default_tz);
            if tokens.len() > 2 {
                return Err(Error::Other(format!("invalid recurring schedule: {raw}")));
            }
            return parse_cron_fields(macro_cron, tz_name, raw.clone());
        }

        match tokens.len() {
            5 => parse_cron_fields(&raw, default_tz, raw.clone()),
            6 => parse_cron_fields(&tokens[..5].join(" "), Some(tokens[5]), raw.clone()),
            _ => Err(Error::Other(format!("unsupported recurring schedule: {raw}"))),
        }
    }

    pub fn raw(&self) -> &str {
        match self {
            Schedule::Interval { raw, .. } => raw,
            Schedule::Cron(c) => &c.raw,
        }
    }

    /// Returns the next UTC execution timestamp strictly after `after_utc`,
    /// or `None` if no valid date matches within the 29-year calendar cycle.
    pub fn try_next_after(&self, after_utc: DateTime) -> Option<DateTime> {
        match self {
            Schedule::Interval { secs, .. } => {
                let s = (*secs).max(1) as i64;
                let ts = after_utc.and_utc().timestamp();
                let next_ts = ts.div_euclid(s).checked_add(1)?.checked_mul(s)?;
                chrono::DateTime::from_timestamp(next_ts, 0).map(|dt| dt.naive_utc())
            }
            Schedule::Cron(c) => {
                let CronSchedule { minute, hour, dom, month, dow, hour_any, dom_any, dow_any, timezone, .. } = c.as_ref();
                let base_ts = after_utc.and_utc().timestamp();
                let mut start_utc_ts = base_ts.div_euclid(60).checked_add(1)?.checked_mul(60)?;
                let after_local = timezone.utc_to_local(after_utc);
                let after_local_min = after_local.date().and_hms_opt(after_local.hour(), after_local.minute(), 0);

                // Around a fall-back DST transition (offset decreases), walk UTC minutes
                // directly across the transition window so repeated-hour schedules like
                // `*/5 * * * *` and `0 * * * *` never drop an hour while fixed-hour daily
                // schedules like `30 1 * * *` do not double-fire on the repeated wall time.
                let near_fallback = timezone.offset_at_utc(start_utc_ts + 7_200) < timezone.offset_at_utc(start_utc_ts)
                    || timezone.offset_at_utc(start_utc_ts) < timezone.offset_at_utc(start_utc_ts - 7_200);
                if near_fallback {
                    let window_end = start_utc_ts + 10_800; // 3 hours
                    let mut cand_ts = start_utc_ts;
                    while cand_ts < window_end {
                        let cand_utc = chrono::DateTime::from_timestamp(cand_ts, 0)?.naive_utc();
                        let cand_local = timezone.utc_to_local(cand_utc);
                        if matches_cron(cand_local, minute, hour, dom, month, dow, *dom_any, *dow_any) {
                            let same_wall_minute = Some(cand_local) == after_local_min;
                            if *hour_any || !same_wall_minute {
                                return Some(cand_utc);
                            }
                        }
                        cand_ts += 60;
                    }
                    start_utc_ts = window_end;
                }

                let start_utc = chrono::DateTime::from_timestamp(start_utc_ts, 0)?.naive_utc();
                let mut local = timezone.utc_to_local(start_utc);

                // Search up to 29 years (covers Feb 29 + specific weekday cycles).
                let max_year = local.year() + 29;
                while local.year() <= max_year {
                    if !month.contains(&local.month()) {
                        local = next_month_start(local);
                        continue;
                    }
                    if !day_matches(local, dom, dow, *dom_any, *dow_any) {
                        local = next_day_start(local);
                        continue;
                    }
                    if !hour.contains(&local.hour()) {
                        local = next_hour_start(local);
                        continue;
                    }
                    if !minute.contains(&local.minute()) {
                        if let Some(&next_m) = minute.iter().find(|&&m| m > local.minute()) {
                            local = local.date().and_hms_opt(local.hour(), next_m, 0).unwrap_or_else(|| next_hour_start(local));
                        } else {
                            local = next_hour_start(local);
                        }
                        continue;
                    }

                    match timezone.resolve_local(local) {
                        LocalResolution::Unique(t) | LocalResolution::Gap(t) => {
                            if t > after_utc {
                                return Some(t);
                            }
                        }
                        LocalResolution::Fold(first, second) => {
                            if first > after_utc {
                                return Some(first);
                            }
                            if second > after_utc && (*hour_any || Some(local) != after_local_min) {
                                return Some(second);
                            }
                        }
                    }
                    local += TimeDelta::minutes(1);
                }
                None
            }
        }
    }

    /// Returns the next UTC execution timestamp strictly after `after_utc`.
    /// Because [`Schedule::parse`] validates calendar feasibility, every parsed
    /// schedule is guaranteed to have a next occurrence.
    pub fn next_after(&self, after_utc: DateTime) -> DateTime {
        self.try_next_after(after_utc).expect("validated recurring schedule always has a next occurrence")
    }
}

#[allow(clippy::too_many_arguments)]
fn matches_cron(local: NaiveDateTime, minute: &[u32], hour: &[u32], dom: &[u32], month: &[u32], dow: &[u32], dom_any: bool, dow_any: bool) -> bool {
    month.contains(&local.month()) && day_matches(local, dom, dow, dom_any, dow_any) && hour.contains(&local.hour()) && minute.contains(&local.minute())
}

fn day_matches(local: NaiveDateTime, dom: &[u32], dow: &[u32], dom_any: bool, dow_any: bool) -> bool {
    let d_match = dom.contains(&local.day());
    let w_match = dow.contains(&local.weekday().num_days_from_sunday());
    match (dom_any, dow_any) {
        (true, true) => true,
        (false, true) => d_match,
        (true, false) => w_match,
        (false, false) => d_match || w_match,
    }
}

fn next_month_start(dt: NaiveDateTime) -> NaiveDateTime {
    let (y, m) = if dt.month() == 12 { (dt.year() + 1, 1) } else { (dt.year(), dt.month() + 1) };
    NaiveDate::from_ymd_opt(y, m, 1).and_then(|d| d.and_hms_opt(0, 0, 0)).unwrap_or(dt + TimeDelta::days(28))
}

fn next_day_start(dt: NaiveDateTime) -> NaiveDateTime {
    (dt.date() + TimeDelta::days(1)).and_hms_opt(0, 0, 0).unwrap_or(dt + TimeDelta::days(1))
}

fn next_hour_start(dt: NaiveDateTime) -> NaiveDateTime {
    let next = dt + TimeDelta::hours(1);
    next.date().and_hms_opt(next.hour(), 0, 0).unwrap_or(next)
}

fn parse_natural(raw: &str, default_tz: Option<&str>) -> Result<Schedule> {
    let parts: Vec<&str> = raw.split_whitespace().collect();
    if parts.len() < 2 {
        return Err(Error::Other(format!("unsupported recurring schedule: {raw}")));
    }
    // Strip optional trailing timezone token if the last token looks like a TZ.
    let (body_parts, tz_name) = if parts.len() >= 3 && looks_like_timezone(parts[parts.len() - 1]) {
        (&parts[..parts.len() - 1], Some(parts[parts.len() - 1]))
    } else {
        (parts.as_slice(), default_tz)
    };
    let lower: Vec<String> = body_parts.iter().map(|s| s.to_ascii_lowercase()).collect();
    let refs: Vec<&str> = lower.iter().map(String::as_str).collect();

    match refs.as_slice() {
        // `at 5am every day`, `at 9:30am every weekday`, `at noon every monday`
        ["at", time_str, "every", "day"] => {
            let (h, m) = parse_clock_time(time_str).ok_or_else(|| Error::Other(format!("invalid time '{time_str}' in schedule: {raw}")))?;
            parse_cron_fields(&format!("{m} {h} * * *"), tz_name, raw.to_string())
        }
        ["at", time_str, "every", "weekday"] => {
            let (h, m) = parse_clock_time(time_str).ok_or_else(|| Error::Other(format!("invalid time '{time_str}' in schedule: {raw}")))?;
            parse_cron_fields(&format!("{m} {h} * * 1-5"), tz_name, raw.to_string())
        }
        ["at", time_str, "every", "weekend"] => {
            let (h, m) = parse_clock_time(time_str).ok_or_else(|| Error::Other(format!("invalid time '{time_str}' in schedule: {raw}")))?;
            parse_cron_fields(&format!("{m} {h} * * 0,6"), tz_name, raw.to_string())
        }
        ["at", time_str, "every", day_name] if parse_weekday_name(day_name).is_some() => {
            let dow = parse_weekday_name(day_name).unwrap();
            let (h, m) = parse_clock_time(time_str).ok_or_else(|| Error::Other(format!("invalid time '{time_str}' in schedule: {raw}")))?;
            parse_cron_fields(&format!("{m} {h} * * {dow}"), tz_name, raw.to_string())
        }
        // `every ...` forms
        ["every", "second"] => Ok(Schedule::Interval { secs: 1, raw: raw.to_string() }),
        ["every", n, "second" | "seconds"] => {
            let n: u64 = n.parse().map_err(|_| Error::Other(format!("invalid schedule interval: {raw}")))?;
            if n == 0 {
                return Err(Error::Other(format!("schedule interval must be > 0: {raw}")));
            }
            Ok(Schedule::Interval { secs: n, raw: raw.to_string() })
        }
        ["every", "minute"] => parse_cron_fields("* * * * *", tz_name, raw.to_string()),
        ["every", n, "minute" | "minutes"] => {
            let n: u64 = n.parse().map_err(|_| Error::Other(format!("invalid schedule interval: {raw}")))?;
            if n == 0 {
                return Err(Error::Other(format!("invalid minute interval {n}: {raw}")));
            }
            if n <= 59 {
                let expr = if n == 1 { "* * * * *".into() } else { format!("*/{n} * * * *") };
                parse_cron_fields(&expr, tz_name, raw.to_string())
            } else {
                Ok(Schedule::Interval { secs: n.saturating_mul(60), raw: raw.to_string() })
            }
        }
        ["every", "hour"] => parse_cron_fields("0 * * * *", tz_name, raw.to_string()),
        ["every", n, "hour" | "hours"] => {
            let n: u64 = n.parse().map_err(|_| Error::Other(format!("invalid schedule interval: {raw}")))?;
            if n == 0 {
                return Err(Error::Other(format!("invalid hour interval {n}: {raw}")));
            }
            if n <= 23 {
                let expr = if n == 1 { "0 * * * *".into() } else { format!("0 */{n} * * *") };
                parse_cron_fields(&expr, tz_name, raw.to_string())
            } else {
                Ok(Schedule::Interval { secs: n.saturating_mul(3600), raw: raw.to_string() })
            }
        }
        ["every", "hour", "at", "minute", m] => {
            let m: u32 = m.parse().map_err(|_| Error::Other(format!("invalid minute in schedule: {raw}")))?;
            if m > 59 {
                return Err(Error::Other(format!("minute out of range in schedule: {raw}")));
            }
            parse_cron_fields(&format!("{m} * * * *"), tz_name, raw.to_string())
        }
        ["every", "day"] => parse_cron_fields("0 0 * * *", tz_name, raw.to_string()),
        ["every", "day", "at", time_str] => {
            let (h, m) = parse_clock_time(time_str).ok_or_else(|| Error::Other(format!("invalid time '{time_str}' in schedule: {raw}")))?;
            parse_cron_fields(&format!("{m} {h} * * *"), tz_name, raw.to_string())
        }
        ["every", "weekday"] => parse_cron_fields("0 0 * * 1-5", tz_name, raw.to_string()),
        ["every", "weekday", "at", time_str] => {
            let (h, m) = parse_clock_time(time_str).ok_or_else(|| Error::Other(format!("invalid time '{time_str}' in schedule: {raw}")))?;
            parse_cron_fields(&format!("{m} {h} * * 1-5"), tz_name, raw.to_string())
        }
        ["every", "weekend"] => parse_cron_fields("0 0 * * 0,6", tz_name, raw.to_string()),
        ["every", "weekend", "at", time_str] => {
            let (h, m) = parse_clock_time(time_str).ok_or_else(|| Error::Other(format!("invalid time '{time_str}' in schedule: {raw}")))?;
            parse_cron_fields(&format!("{m} {h} * * 0,6"), tz_name, raw.to_string())
        }
        ["every", day_name] if parse_weekday_name(day_name).is_some() => {
            let dow = parse_weekday_name(day_name).unwrap();
            parse_cron_fields(&format!("0 0 * * {dow}"), tz_name, raw.to_string())
        }
        ["every", day_name, "at", time_str] if parse_weekday_name(day_name).is_some() => {
            let dow = parse_weekday_name(day_name).unwrap();
            let (h, m) = parse_clock_time(time_str).ok_or_else(|| Error::Other(format!("invalid time '{time_str}' in schedule: {raw}")))?;
            parse_cron_fields(&format!("{m} {h} * * {dow}"), tz_name, raw.to_string())
        }
        _ => Err(Error::Other(format!("unsupported recurring schedule: {raw}"))),
    }
}

fn looks_like_timezone(token: &str) -> bool {
    token.contains('/')
        || matches!(token.to_ascii_uppercase().as_str(), "UTC" | "GMT" | "Z" | "EST" | "EDT" | "CST" | "CDT" | "MST" | "MDT" | "PST" | "PDT")
        || ((token.starts_with('+') || token.starts_with('-')) && token.len() >= 3)
}

fn parse_clock_time(s: &str) -> Option<(u32, u32)> {
    let s = s.trim().to_ascii_lowercase();
    match s.as_str() {
        "noon" => return Some((12, 0)),
        "midnight" => return Some((0, 0)),
        _ => {}
    }
    let (core, is_am, is_pm) = if let Some(rest) = s.strip_suffix("am") {
        (rest, true, false)
    } else if let Some(rest) = s.strip_suffix("pm") {
        (rest, false, true)
    } else {
        (s.as_str(), false, false)
    };
    let (mut h, m): (u32, u32) = match core.split_once(':') {
        Some((hs, ms)) => (hs.parse().ok()?, ms.parse().ok()?),
        None => (core.parse().ok()?, 0),
    };
    if m > 59 {
        return None;
    }
    if is_am || is_pm {
        if h == 0 || h > 12 {
            return None;
        }
        if is_am && h == 12 {
            h = 0;
        } else if is_pm && h != 12 {
            h += 12;
        }
    } else if h > 23 {
        return None;
    }
    Some((h, m))
}

fn parse_weekday_name(s: &str) -> Option<u32> {
    match s.to_ascii_lowercase().as_str() {
        "sun" | "sunday" => Some(0),
        "mon" | "monday" => Some(1),
        "tue" | "tues" | "tuesday" => Some(2),
        "wed" | "wednesday" => Some(3),
        "thu" | "thur" | "thurs" | "thursday" => Some(4),
        "fri" | "friday" => Some(5),
        "sat" | "saturday" => Some(6),
        _ => None,
    }
}

fn parse_month_name(s: &str) -> Option<u32> {
    match s.to_ascii_lowercase().as_str() {
        "jan" | "january" => Some(1),
        "feb" | "february" => Some(2),
        "mar" | "march" => Some(3),
        "apr" | "april" => Some(4),
        "may" => Some(5),
        "jun" | "june" => Some(6),
        "jul" | "july" => Some(7),
        "aug" | "august" => Some(8),
        "sep" | "sept" | "september" => Some(9),
        "oct" | "october" => Some(10),
        "nov" | "november" => Some(11),
        "dec" | "december" => Some(12),
        _ => None,
    }
}

fn parse_cron_fields(expr: &str, tz_name: Option<&str>, raw: String) -> Result<Schedule> {
    let fields: Vec<&str> = expr.split_whitespace().collect();
    if fields.len() != 5 {
        return Err(Error::Other(format!("expected 5 cron fields in '{raw}'")));
    }
    let minute = parse_field(fields[0], 0, 59, None)?;
    let hour = parse_field(fields[1], 0, 23, None)?;
    let dom = parse_field(fields[2], 1, 31, None)?;
    let month = parse_field(fields[3], 1, 12, Some(parse_month_name))?;
    let mut dow = parse_field(fields[4], 0, 7, Some(parse_weekday_name))?;
    for v in &mut dow {
        if *v == 7 {
            *v = 0;
        }
    }
    dow.sort_unstable();
    dow.dedup();

    let timezone = match tz_name {
        Some(name) => TimeZone::load(name)?,
        None => TimeZone::Utc,
    };

    let hour_any = fields[1] == "*" || fields[1].starts_with("*/");
    let schedule = Schedule::Cron(Box::new(CronSchedule {
        minute,
        hour,
        dom,
        month,
        dow,
        hour_any,
        dom_any: fields[2] == "*",
        dow_any: fields[4] == "*",
        timezone,
        raw: raw.clone(),
    }));

    // Reject impossible calendar combinations such as `0 0 31 2 *` at parse time.
    let probe = NaiveDate::from_ymd_opt(2024, 1, 1).unwrap().and_hms_opt(0, 0, 0).unwrap();
    if schedule.try_next_after(probe).is_none() {
        return Err(Error::Other(format!("recurring schedule has no valid calendar dates: {raw}")));
    }

    Ok(schedule)
}

fn parse_field(field: &str, min: u32, max: u32, name_fn: Option<fn(&str) -> Option<u32>>) -> Result<Vec<u32>> {
    let mut out = Vec::new();
    for part in field.split(',') {
        let (range_part, step) = match part.split_once('/') {
            Some((r, s)) => {
                let step: u32 = s.parse().map_err(|_| Error::Other(format!("invalid cron step '{s}' in '{field}'")))?;
                if step == 0 {
                    return Err(Error::Other(format!("cron step must be > 0 in '{field}'")));
                }
                (r, step)
            }
            None => (part, 1),
        };
        let (start, end) = if range_part == "*" {
            (min, max)
        } else if let Some((a, b)) = range_part.split_once('-') {
            let a = parse_atom(a, min, max, name_fn)?;
            let b = parse_atom(b, min, max, name_fn)?;
            if a > b {
                return Err(Error::Other(format!("cron range start > end in '{field}'")));
            }
            (a, b)
        } else {
            let v = parse_atom(range_part, min, max, name_fn)?;
            if part.contains('/') { (v, max) } else { (v, v) }
        };
        let mut cur = start;
        while cur <= end {
            out.push(cur);
            match cur.checked_add(step) {
                Some(next) => cur = next,
                None => break,
            }
        }
    }
    out.sort_unstable();
    out.dedup();
    if out.is_empty() {
        return Err(Error::Other(format!("empty cron field '{field}'")));
    }
    Ok(out)
}

fn parse_atom(s: &str, min: u32, max: u32, name_fn: Option<fn(&str) -> Option<u32>>) -> Result<u32> {
    let v = if let Some(f) = name_fn
        && let Some(named) = f(s)
    {
        named
    } else {
        s.parse::<u32>().map_err(|_| Error::Other(format!("invalid cron value '{s}'")))?
    };
    if v < min || v > max {
        return Err(Error::Other(format!("cron value {v} out of range {min}..={max}")));
    }
    Ok(v)
}

// ---------------------------------------------------------------------------
// RFC 8536 TZif v2/v3 timezone resolver + POSIX TZ footer (zero dependencies)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub enum TimeZone {
    Utc,
    FixedOffset(i32),
    Iana(TzifZone),
}

#[derive(Debug, Clone)]
pub struct TzifZone {
    /// Sorted UTC transition timestamps (seconds since epoch) -> UTC offset in seconds.
    transitions: Vec<(i64, i32)>,
    initial_offset: i32,
    /// Optional RFC 8536 v2/v3 POSIX TZ footer governing all timestamps past the last transition.
    footer: Option<PosixTz>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum LocalResolution {
    Unique(DateTime),
    Fold(DateTime, DateTime),
    Gap(DateTime),
}

impl TimeZone {
    pub fn load(name: &str) -> Result<Self> {
        let trimmed = name.trim();
        match trimmed.to_ascii_uppercase().as_str() {
            "UTC" | "GMT" | "Z" | "ETC/UTC" | "ETC/GMT" => return Ok(TimeZone::Utc),
            _ => {}
        }
        if let Some(secs) = parse_fixed_offset(trimmed) {
            return Ok(TimeZone::FixedOffset(secs));
        }
        // Reject path traversal attempts in timezone names.
        if trimmed.is_empty() || trimmed.starts_with('/') || trimmed.contains("..") {
            return Err(Error::Other(format!("invalid timezone '{trimmed}'")));
        }
        let path = zoneinfo_path(trimmed)?;
        let bytes = std::fs::read(&path).map_err(|e| Error::Other(format!("unknown timezone '{trimmed}': {e}")))?;
        Ok(TimeZone::Iana(parse_tzif(&bytes)?))
    }

    pub fn offset_at_utc(&self, utc_ts: i64) -> i32 {
        match self {
            TimeZone::Utc => 0,
            TimeZone::FixedOffset(s) => *s,
            TimeZone::Iana(z) => z.offset_at_utc(utc_ts),
        }
    }

    pub fn utc_to_local(&self, utc: DateTime) -> DateTime {
        let offset = self.offset_at_utc(utc.and_utc().timestamp());
        utc + TimeDelta::seconds(offset as i64)
    }

    /// Resolves a local wall-clock time into its exact UTC representation(s),
    /// handling normal times, fall-back folds (both occurrences), and
    /// spring-forward gaps (shifted forward by the transition delta).
    fn resolve_local(&self, local: DateTime) -> LocalResolution {
        let local_ts = local.and_utc().timestamp();
        let est = local_ts - self.offset_at_utc(local_ts) as i64;
        let off_before = self.offset_at_utc(est - 10_800) as i64;
        let off_after = self.offset_at_utc(est + 10_800) as i64;

        let c_before = local_ts - off_before;
        let c_after = local_ts - off_after;
        let ok_before = c_before + self.offset_at_utc(c_before) as i64 == local_ts;
        let ok_after = c_after + self.offset_at_utc(c_after) as i64 == local_ts;

        let to_dt = |ts: i64| chrono::DateTime::from_timestamp(ts, 0).map(|d| d.naive_utc()).unwrap_or(local);
        match (ok_before, ok_after) {
            (true, true) if c_before != c_after => {
                let (first, second) = if c_before < c_after { (c_before, c_after) } else { (c_after, c_before) };
                LocalResolution::Fold(to_dt(first), to_dt(second))
            }
            (true, _) => LocalResolution::Unique(to_dt(c_before)),
            (false, true) => LocalResolution::Unique(to_dt(c_after)),
            // Spring-forward gap: neither surrounding offset maps back to `local`.
            // `local_ts - off_before` shifts forward by `off_after - off_before` in both hemispheres.
            (false, false) => LocalResolution::Gap(to_dt(c_before)),
        }
    }

    /// Converts a local wall-clock time to UTC. During DST spring-forward gaps,
    /// shifts forward by the transition delta; during fall-back folds, picks the
    /// earlier (first) occurrence.
    pub fn local_to_utc(&self, local: DateTime) -> DateTime {
        match self.resolve_local(local) {
            LocalResolution::Unique(t) | LocalResolution::Gap(t) | LocalResolution::Fold(t, _) => t,
        }
    }
}

impl TzifZone {
    fn offset_at_utc(&self, utc_ts: i64) -> i32 {
        if let Some(&(last_t, last_off)) = self.transitions.last() {
            if utc_ts >= last_t {
                return self.footer.as_ref().map(|f| f.offset_at_utc(utc_ts)).unwrap_or(last_off);
            }
        } else if let Some(ref f) = self.footer {
            return f.offset_at_utc(utc_ts);
        }
        match self.transitions.binary_search_by_key(&utc_ts, |&(t, _)| t) {
            Ok(idx) => self.transitions[idx].1,
            Err(0) => self.initial_offset,
            Err(idx) => self.transitions[idx - 1].1,
        }
    }
}

// ---------------------------------------------------------------------------
// RFC 8536 POSIX TZ footer parser (`EST5EDT,M3.2.0,M11.1.0`, etc.)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct PosixTz {
    std_offset: i32,
    dst: Option<PosixDst>,
}

#[derive(Debug, Clone)]
struct PosixDst {
    dst_offset: i32,
    start: PosixRule,
    end: PosixRule,
}

#[derive(Debug, Clone)]
struct PosixRule {
    date: PosixDate,
    /// Local wall-clock seconds since 00:00:00 (may be negative or >= 86400 per RFC 8536).
    time_secs: i64,
}

#[derive(Debug, Clone)]
enum PosixDate {
    /// `Mm.w.d` (month 1..=12, week 1..=5 where 5 = last, dow 0=Sun..=6=Sat).
    MonthWeekDay { month: u32, week: u32, dow: u32 },
    /// `Jn` (1..=365, ignoring Feb 29).
    JulianNoLeap(u32),
    /// `n` (0..=365, counting Feb 29 in leap years).
    JulianZeroBased(u32),
}

impl PosixTz {
    fn parse(input: &str) -> Option<Self> {
        let s = input.trim();
        if s.is_empty() {
            return None;
        }
        let mut rest = strip_posix_tz_name(s)?;
        let (std_offset, after_std) = parse_posix_offset(rest)?;
        rest = after_std;
        if rest.is_empty() {
            return Some(Self { std_offset, dst: None });
        }

        // DST abbreviation
        rest = strip_posix_tz_name(rest)?;
        let (dst_offset, after_dst) = if let Some((off, r)) = parse_posix_offset(rest) { (off, r) } else { (std_offset + 3600, rest) };
        rest = after_dst;

        let Some(rules) = rest.strip_prefix(',') else {
            return Some(Self { std_offset, dst: None });
        };
        let (start_str, end_str) = rules.split_once(',')?;
        let start = parse_posix_rule(start_str)?;
        let end = parse_posix_rule(end_str)?;
        Some(Self { std_offset, dst: Some(PosixDst { dst_offset, start, end }) })
    }

    fn offset_at_utc(&self, utc_ts: i64) -> i32 {
        let Some(ref dst) = self.dst else {
            return self.std_offset;
        };
        // Determine civil year in standard time.
        let approx_year = chrono::DateTime::from_timestamp(utc_ts + self.std_offset as i64, 0).map(|d| d.year()).unwrap_or(2000);
        let start_utc = rule_utc_timestamp(approx_year, &dst.start, self.std_offset);
        let end_utc = rule_utc_timestamp(approx_year, &dst.end, dst.dst_offset);
        let in_dst = if start_utc < end_utc { utc_ts >= start_utc && utc_ts < end_utc } else { utc_ts >= start_utc || utc_ts < end_utc };
        if in_dst { dst.dst_offset } else { self.std_offset }
    }
}

fn strip_posix_tz_name(s: &str) -> Option<&str> {
    if let Some(after_lt) = s.strip_prefix('<') {
        let end = after_lt.find('>')?;
        if end == 0 {
            return None;
        }
        Some(&after_lt[end + 1..])
    } else {
        let len = s.bytes().take_while(|b| b.is_ascii_alphabetic()).count();
        if len == 0 {
            return None;
        }
        Some(&s[len..])
    }
}

/// Parses a POSIX offset `[+|-]hh[:mm[:ss]]` and converts it to UTC offset seconds
/// (POSIX sign is inverted: `EST5` means UTC-5 = `-18000`, `AEST-10` means UTC+10 = `+36000`).
fn parse_posix_offset(s: &str) -> Option<(i32, &str)> {
    let bytes = s.as_bytes();
    let mut idx = 0;
    let posix_sign = match bytes.first() {
        Some(b'+') => {
            idx += 1;
            1i32
        }
        Some(b'-') => {
            idx += 1;
            -1i32
        }
        Some(b) if b.is_ascii_digit() => 1i32,
        _ => return None,
    };
    let (h, after_h) = take_u32(&s[idx..])?;
    let mut rest = after_h;
    let mut m = 0u32;
    let mut sec = 0u32;
    if let Some(after_colon) = rest.strip_prefix(':') {
        let (mv, r) = take_u32(after_colon)?;
        m = mv;
        rest = r;
        if let Some(after_colon2) = rest.strip_prefix(':') {
            let (sv, r2) = take_u32(after_colon2)?;
            sec = sv;
            rest = r2;
        }
    }
    let total = (h as i32) * 3600 + (m as i32) * 60 + (sec as i32);
    // Invert POSIX sign to UTC offset.
    Some((-posix_sign * total, rest))
}

fn take_u32(s: &str) -> Option<(u32, &str)> {
    let len = s.bytes().take_while(|b| b.is_ascii_digit()).count();
    if len == 0 {
        return None;
    }
    let val = s[..len].parse::<u32>().ok()?;
    Some((val, &s[len..]))
}

fn parse_posix_rule(s: &str) -> Option<PosixRule> {
    let (date_str, time_secs) = match s.split_once('/') {
        Some((d, t)) => (d, parse_posix_rule_time(t)?),
        None => (s, 2 * 3600), // RFC 8536 default: 02:00:00
    };
    let date = if let Some(mwd) = date_str.strip_prefix('M') {
        let mut parts = mwd.split('.');
        let month: u32 = parts.next()?.parse().ok()?;
        let week: u32 = parts.next()?.parse().ok()?;
        let dow: u32 = parts.next()?.parse().ok()?;
        if parts.next().is_some() || !(1..=12).contains(&month) || !(1..=5).contains(&week) || dow > 6 {
            return None;
        }
        PosixDate::MonthWeekDay { month, week, dow }
    } else if let Some(jn) = date_str.strip_prefix('J') {
        let day: u32 = jn.parse().ok()?;
        if !(1..=365).contains(&day) {
            return None;
        }
        PosixDate::JulianNoLeap(day)
    } else {
        let day: u32 = date_str.parse().ok()?;
        if day > 365 {
            return None;
        }
        PosixDate::JulianZeroBased(day)
    };
    Some(PosixRule { date, time_secs })
}

fn parse_posix_rule_time(s: &str) -> Option<i64> {
    let (sign, rest) = if let Some(r) = s.strip_prefix('-') {
        (-1i64, r)
    } else if let Some(r) = s.strip_prefix('+') {
        (1i64, r)
    } else {
        (1i64, s)
    };
    let mut parts = rest.split(':');
    let h: i64 = parts.next()?.parse().ok()?;
    let m: i64 = parts.next().map(str::parse).transpose().ok()?.unwrap_or(0);
    let sec: i64 = parts.next().map(str::parse).transpose().ok()?.unwrap_or(0);
    if parts.next().is_some() {
        return None;
    }
    Some(sign * (h * 3600 + m * 60 + sec))
}

fn rule_utc_timestamp(year: i32, rule: &PosixRule, local_offset: i32) -> i64 {
    let date = match rule.date {
        PosixDate::MonthWeekDay { month, week, dow } => {
            let first = NaiveDate::from_ymd_opt(year, month, 1).unwrap();
            let first_dow = first.weekday().num_days_from_sunday();
            let offset_days = (dow + 7 - first_dow) % 7;
            let mut day = 1 + offset_days + (week - 1) * 7;
            let days_in_month = days_in_month(year, month);
            while day > days_in_month {
                day -= 7;
            }
            NaiveDate::from_ymd_opt(year, month, day).unwrap()
        }
        PosixDate::JulianNoLeap(day) => {
            let jan1 = NaiveDate::from_ymd_opt(year, 1, 1).unwrap();
            let is_leap = is_leap_year(year);
            // Day 60 is always March 1 (skipping Feb 29 in leap years).
            let ordinal0 = if is_leap && day >= 60 { day } else { day - 1 };
            jan1 + TimeDelta::days(ordinal0 as i64)
        }
        PosixDate::JulianZeroBased(day) => {
            let jan1 = NaiveDate::from_ymd_opt(year, 1, 1).unwrap();
            jan1 + TimeDelta::days(day as i64)
        }
    };
    let midnight_utc = date.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp();
    midnight_utc + rule.time_secs - local_offset as i64
}

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 30,
    }
}

fn zoneinfo_path(name: &str) -> Result<PathBuf> {
    if let Ok(dir) = std::env::var("TZDIR") {
        let candidate = PathBuf::from(dir).join(name);
        if candidate.exists() {
            return Ok(candidate);
        }
    }
    for base in ["/usr/share/zoneinfo", "/var/db/timezone/zoneinfo"] {
        let candidate = PathBuf::from(base).join(name);
        if candidate.exists() {
            return Ok(candidate);
        }
    }
    Err(Error::Other(format!("timezone '{name}' not found in system zoneinfo")))
}

fn parse_fixed_offset(s: &str) -> Option<i32> {
    let (sign, rest) = if let Some(r) = s.strip_prefix('+') { (1, r) } else { (-1, s.strip_prefix('-')?) };
    let (h, m): (i32, i32) = match rest.split_once(':') {
        Some((hs, ms)) => (hs.parse().ok()?, ms.parse().ok()?),
        None if rest.len() == 4 => (rest[..2].parse().ok()?, rest[2..].parse().ok()?),
        None if rest.len() <= 2 => (rest.parse().ok()?, 0),
        _ => return None,
    };
    if h > 14 || m > 59 {
        return None;
    }
    Some(sign * (h * 3600 + m * 60))
}

fn read_be_u32(data: &[u8], off: usize) -> Result<u32> {
    let slice: [u8; 4] = data.get(off..off + 4).ok_or_else(|| Error::Other("truncated TZif data".into()))?.try_into().unwrap();
    Ok(u32::from_be_bytes(slice))
}

fn read_be_i32(data: &[u8], off: usize) -> Result<i32> {
    let slice: [u8; 4] = data.get(off..off + 4).ok_or_else(|| Error::Other("truncated TZif data".into()))?.try_into().unwrap();
    Ok(i32::from_be_bytes(slice))
}

fn read_be_i64(data: &[u8], off: usize) -> Result<i64> {
    let slice: [u8; 8] = data.get(off..off + 8).ok_or_else(|| Error::Other("truncated TZif data".into()))?.try_into().unwrap();
    Ok(i64::from_be_bytes(slice))
}

fn parse_tzif(data: &[u8]) -> Result<TzifZone> {
    if data.len() < 44 || &data[0..4] != b"TZif" {
        return Err(Error::Other("invalid TZif header".into()));
    }
    let version = data[4];
    let v1_isutcnt = read_be_u32(data, 20)? as usize;
    let v1_isstdcnt = read_be_u32(data, 24)? as usize;
    let v1_leapcnt = read_be_u32(data, 28)? as usize;
    let v1_timecnt = read_be_u32(data, 32)? as usize;
    let v1_typecnt = read_be_u32(data, 36)? as usize;
    let v1_charcnt = read_be_u32(data, 40)? as usize;

    if version >= b'2' {
        let v1_body = v1_timecnt * 4 + v1_timecnt + v1_typecnt * 6 + v1_charcnt + v1_leapcnt * 8 + v1_isstdcnt + v1_isutcnt;
        let v2_start = 44 + v1_body;
        if data.get(v2_start..v2_start + 4) == Some(b"TZif") {
            return parse_tzif_block(data, v2_start, true);
        }
    }
    parse_tzif_block(data, 0, false)
}

fn parse_tzif_block(data: &[u8], start: usize, is_64bit: bool) -> Result<TzifZone> {
    let isutcnt = read_be_u32(data, start + 20)? as usize;
    let isstdcnt = read_be_u32(data, start + 24)? as usize;
    let leapcnt = read_be_u32(data, start + 28)? as usize;
    let timecnt = read_be_u32(data, start + 32)? as usize;
    let typecnt = read_be_u32(data, start + 36)? as usize;
    let charcnt = read_be_u32(data, start + 40)? as usize;
    if typecnt == 0 {
        return Err(Error::Other("TZif file has 0 local time types".into()));
    }
    let mut off = start + 44;
    let mut times = Vec::with_capacity(timecnt);
    for _ in 0..timecnt {
        if is_64bit {
            times.push(read_be_i64(data, off)?);
            off += 8;
        } else {
            times.push(read_be_i32(data, off)? as i64);
            off += 4;
        }
    }
    let mut type_indices = Vec::with_capacity(timecnt);
    for _ in 0..timecnt {
        let idx = *data.get(off).ok_or_else(|| Error::Other("truncated TZif type index".into()))? as usize;
        type_indices.push(idx);
        off += 1;
    }
    let mut offsets = Vec::with_capacity(typecnt);
    for _ in 0..typecnt {
        let utoff = read_be_i32(data, off)?;
        offsets.push(utoff);
        off += 6; // utoff(4) + isdst(1) + desigidx(1)
    }

    // Advance past abbreviations, leap seconds, std/wall and UT/local indicators to the RFC 8536 footer.
    let leap_entry_size = if is_64bit { 12 } else { 8 };
    let footer_start = off + charcnt + leapcnt * leap_entry_size + isstdcnt + isutcnt;
    let footer = if is_64bit && footer_start < data.len() { std::str::from_utf8(&data[footer_start..]).ok().and_then(PosixTz::parse) } else { None };

    let mut transitions = Vec::with_capacity(timecnt);
    for (t, ti) in times.into_iter().zip(type_indices) {
        let utoff = *offsets.get(ti).ok_or_else(|| Error::Other("TZif type index out of bounds".into()))?;
        transitions.push((t, utoff));
    }
    Ok(TzifZone { transitions, initial_offset: offsets[0], footer })
}

/// Convenience helper for sub-minute or cron minimum sleep duration.
pub(crate) fn duration_until(now: DateTime, target: DateTime) -> Duration {
    (target - now).to_std().unwrap_or(Duration::ZERO)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dt(y: i32, mo: u32, d: u32, h: u32, mi: u32, s: u32) -> DateTime {
        NaiveDate::from_ymd_opt(y, mo, d).unwrap().and_hms_opt(h, mi, s).unwrap()
    }

    /// Builds a minimal RFC 8536 v2 slim TZif binary with 0 explicit transitions and a POSIX TZ footer.
    fn build_slim_tzif(initial_offset: i32, footer: &str) -> Vec<u8> {
        let mut buf = Vec::new();
        // v1 header + 1 type (6 bytes) + 4-byte abbrev "STD\0"
        let write_block = |b: &mut Vec<u8>| {
            b.extend_from_slice(b"TZif2");
            b.extend_from_slice(&[0u8; 15]);
            b.extend_from_slice(&0u32.to_be_bytes()); // isutcnt
            b.extend_from_slice(&0u32.to_be_bytes()); // isstdcnt
            b.extend_from_slice(&0u32.to_be_bytes()); // leapcnt
            b.extend_from_slice(&0u32.to_be_bytes()); // timecnt
            b.extend_from_slice(&1u32.to_be_bytes()); // typecnt
            b.extend_from_slice(&4u32.to_be_bytes()); // charcnt
            b.extend_from_slice(&initial_offset.to_be_bytes());
            b.push(0); // isdst
            b.push(0); // desigidx
            b.extend_from_slice(b"STD\0");
        };
        write_block(&mut buf);
        write_block(&mut buf);
        buf.push(b'\n');
        buf.extend_from_slice(footer.as_bytes());
        buf.push(b'\n');
        buf
    }

    #[test]
    fn parses_cron_and_natural_english_schedules() {
        let s1 = Schedule::parse("every 5 minutes", None).unwrap();
        assert_eq!(s1.next_after(dt(2026, 6, 1, 10, 2, 30)), dt(2026, 6, 1, 10, 5, 0));

        let s2 = Schedule::parse("every hour at minute 12", None).unwrap();
        assert_eq!(s2.next_after(dt(2026, 6, 1, 10, 12, 0)), dt(2026, 6, 1, 11, 12, 0));

        let s3 = Schedule::parse("every 1 minute", None).unwrap();
        assert_eq!(s3.next_after(dt(2026, 6, 1, 10, 0, 15)), dt(2026, 6, 1, 10, 1, 0));

        let s4 = Schedule::parse("every 15 seconds", None).unwrap();
        assert_eq!(s4.next_after(dt(2026, 6, 1, 10, 0, 5)), dt(2026, 6, 1, 10, 0, 15));

        let s5 = Schedule::parse("40 0,15 * * *", None).unwrap();
        assert_eq!(s5.next_after(dt(2026, 6, 1, 0, 40, 0)), dt(2026, 6, 1, 15, 40, 0));

        let s6 = Schedule::parse("every monday at 9:30am", None).unwrap();
        assert_eq!(s6.next_after(dt(2026, 6, 1, 9, 0, 0)), dt(2026, 6, 1, 9, 30, 0));
        assert_eq!(s6.next_after(dt(2026, 6, 1, 9, 30, 0)), dt(2026, 6, 8, 9, 30, 0));

        let s7 = Schedule::parse("at 5am every day", None).unwrap();
        assert_eq!(s7.next_after(dt(2026, 6, 1, 4, 0, 0)), dt(2026, 6, 1, 5, 0, 0));

        let s8 = Schedule::parse("every weekday at noon", None).unwrap();
        // 2026-06-05 is Friday -> next after noon is Monday 2026-06-08 noon.
        assert_eq!(s8.next_after(dt(2026, 6, 5, 12, 0, 0)), dt(2026, 6, 8, 12, 0, 0));

        let s9 = Schedule::parse("every 90 minutes", None).unwrap();
        assert_eq!(s9.next_after(dt(2026, 6, 1, 0, 0, 0)), dt(2026, 6, 1, 1, 30, 0));

        assert!(Schedule::parse("", None).is_err());
        assert!(Schedule::parse("not a schedule", None).is_err());
        assert!(Schedule::parse("every 0 minutes", None).is_err());
        // Impossible calendar dates must fail validation instead of fabricating daily runs.
        assert!(Schedule::parse("0 0 31 2 *", None).is_err());
        assert!(Schedule::parse("0 0 31 4 *", None).is_err());
        // Feb 29 IS valid (leap years).
        let leap = Schedule::parse("0 0 29 2 *", None).unwrap();
        assert_eq!(leap.next_after(dt(2026, 1, 1, 0, 0, 0)), dt(2028, 2, 29, 0, 0, 0));
    }

    #[test]
    fn resolves_iana_timezone_and_posix_footer_past_2037_and_on_slim_files() {
        // Fat system file past 2037 (America/Toronto ends explicit transitions in 2037).
        let s = Schedule::parse("every day at 3am America/Toronto", None).unwrap();
        assert_eq!(s.next_after(dt(2026, 1, 15, 7, 0, 0)), dt(2026, 1, 15, 8, 0, 0));
        assert_eq!(s.next_after(dt(2026, 7, 15, 6, 0, 0)), dt(2026, 7, 15, 7, 0, 0));
        // July 2040 must still use EDT (-4h => 07:00Z) via the RFC 8536 POSIX TZ footer!
        assert_eq!(s.next_after(dt(2040, 7, 15, 6, 0, 0)), dt(2040, 7, 15, 7, 0, 0));
        assert_eq!(s.next_after(dt(2040, 1, 15, 7, 0, 0)), dt(2040, 1, 15, 8, 0, 0));

        // Synthetic slim TZif with 0 explicit transitions (Northern + Southern hemispheres).
        let toronto_slim = TimeZone::Iana(parse_tzif(&build_slim_tzif(-18_000, "EST5EDT,M3.2.0,M11.1.0")).unwrap());
        assert_eq!(toronto_slim.offset_at_utc(dt(2026, 1, 15, 12, 0, 0).and_utc().timestamp()), -18_000);
        assert_eq!(toronto_slim.offset_at_utc(dt(2026, 7, 15, 12, 0, 0).and_utc().timestamp()), -14_400);

        let sydney_slim = TimeZone::Iana(parse_tzif(&build_slim_tzif(36_000, "AEST-10AEDT,M10.1.0,M4.1.0/3")).unwrap());
        assert_eq!(sydney_slim.offset_at_utc(dt(2026, 1, 15, 12, 0, 0).and_utc().timestamp()), 39_600);
        assert_eq!(sydney_slim.offset_at_utc(dt(2026, 7, 15, 12, 0, 0).and_utc().timestamp()), 36_000);
        assert_eq!(sydney_slim.offset_at_utc(dt(2026, 11, 15, 12, 0, 0).and_utc().timestamp()), 39_600);
    }

    #[test]
    fn handles_dst_spring_forward_and_fall_back_transitions_in_both_hemispheres() {
        // Toronto spring-forward: 2026-03-08 02:00 -> 03:00 (07:00Z).
        // Nonexistent local 02:30 must shift FORWARD to 03:30 EDT (07:30Z), NOT backward to 01:30 EST (06:30Z).
        let toronto_gap = Schedule::parse("30 2 * * * America/Toronto", None).unwrap();
        assert_eq!(toronto_gap.next_after(dt(2026, 3, 8, 5, 0, 0)), dt(2026, 3, 8, 7, 30, 0));

        // Sydney spring-forward: 2026-10-04 02:00 -> 03:00 (2026-10-03 16:00Z).
        // Nonexistent local 02:30 shifts forward to 03:30 AEDT (2026-10-03 16:30Z).
        let sydney_tz = TimeZone::Iana(parse_tzif(&build_slim_tzif(36_000, "AEST-10AEDT,M10.1.0,M4.1.0/3")).unwrap());
        assert_eq!(sydney_tz.local_to_utc(dt(2026, 10, 4, 2, 30, 0)), dt(2026, 10, 3, 16, 30, 0));

        // Toronto fall-back: 2026-11-01 01:00..01:59 repeats (05:00Z..05:59Z EDT, 06:00Z..06:59Z EST).
        // 1. `*/5 * * * *` must NOT skip the repeated hour (05:55Z -> 06:00Z, no 65-minute hole).
        let every_5m = Schedule::parse("*/5 * * * * America/Toronto", None).unwrap();
        assert_eq!(every_5m.next_after(dt(2026, 11, 1, 5, 55, 0)), dt(2026, 11, 1, 6, 0, 0));
        assert_eq!(every_5m.next_after(dt(2026, 11, 1, 6, 0, 0)), dt(2026, 11, 1, 6, 5, 0));

        // 2. `0 * * * *` (hourly) fires every 60 minutes (05:00Z -> 06:00Z -> 07:00Z).
        let hourly = Schedule::parse("0 * * * * America/Toronto", None).unwrap();
        assert_eq!(hourly.next_after(dt(2026, 11, 1, 5, 0, 0)), dt(2026, 11, 1, 6, 0, 0));
        assert_eq!(hourly.next_after(dt(2026, 11, 1, 6, 0, 0)), dt(2026, 11, 1, 7, 0, 0));

        // 3. `30 1 * * *` (daily at 1:30am) fires ONCE on Nov 1 (05:30Z), then next day (Nov 2 06:30Z).
        let daily_130 = Schedule::parse("30 1 * * * America/Toronto", None).unwrap();
        assert_eq!(daily_130.next_after(dt(2026, 11, 1, 5, 0, 0)), dt(2026, 11, 1, 5, 30, 0));
        assert_eq!(daily_130.next_after(dt(2026, 11, 1, 5, 30, 0)), dt(2026, 11, 2, 6, 30, 0));
    }
}
