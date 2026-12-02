//! Recurring schedule parser (5-field cron + Solid Queue / Fugit natural English
//! phrases) and embedded IANA timezone resolver backed by `chrono` and `chrono-tz`.

use std::time::Duration;

use chrono::{Datelike, FixedOffset, LocalResult, NaiveDate, NaiveDateTime, Offset, TimeDelta, TimeZone as ChronoTimeZone, Timelike};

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
    ///
    /// DST rules:
    /// - Spring-forward gaps shift forward by the transition delta in all hemispheres.
    /// - Fall-back folds: fixed-hour schedules (`30 1 * * *`) resolve exclusively to
    ///   the first occurrence so restarts or ticks during the repeated hour never
    ///   double-fire. Wildcard-hour schedules (`*/5 * * * *`, `0 * * * *`) run on
    ///   both passes of the repeated hour with no gap.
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
                let start_utc_ts = base_ts.div_euclid(60).checked_add(1)?.checked_mul(60)?;
                let start_utc = chrono::DateTime::from_timestamp(start_utc_ts, 0)?.naive_utc();
                let mut local = timezone.utc_to_local(start_utc);
                let mut rewound_fold = false;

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
                            // For wildcard-hour schedules starting inside the first pass of a
                            // fall-back fold (e.g. `*/5 * * * *` at 01:56 EDT or `0 * * * *` at
                            // 01:01 EDT), step across the transition into the second pass instead
                            // of jumping over the repeated hour to 02:00.
                            if *hour_any
                                && !rewound_fold
                                && let LocalResolution::Fold(first, _second) = timezone.resolve_local(local)
                                && start_utc <= first
                            {
                                let after_first_pass_utc = first + (next_hour_start(local) - local);
                                local = timezone.utc_to_local(after_first_pass_utc);
                                rewound_fold = true;
                                continue;
                            }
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
                            // Only wildcard-hour schedules fire on the second pass of a fold;
                            // fixed-hour schedules (e.g. `30 1 * * *`) never fire twice on fall-back.
                            if *hour_any && second > after_utc {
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
// Timezone resolver backed by `chrono` + `chrono-tz` (embedded IANA TZDB)
// ---------------------------------------------------------------------------

/// Timezone for recurring schedules: UTC, a fixed UTC offset (`+05:30`), or an
/// embedded IANA timezone (`America/Toronto`, `Australia/Sydney`, etc.).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeZone {
    Utc,
    FixedOffset(FixedOffset),
    Iana(chrono_tz::Tz),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
        if let Some(secs) = parse_fixed_offset(trimmed)
            && let Some(offset) = FixedOffset::east_opt(secs)
        {
            return Ok(TimeZone::FixedOffset(offset));
        }
        let tz: chrono_tz::Tz = trimmed.parse().map_err(|_| Error::Other(format!("unknown timezone '{trimmed}'")))?;
        Ok(TimeZone::Iana(tz))
    }

    pub fn offset_at_utc(&self, utc_ts: i64) -> i32 {
        match self {
            TimeZone::Utc => 0,
            TimeZone::FixedOffset(off) => off.local_minus_utc(),
            TimeZone::Iana(tz) => chrono::DateTime::from_timestamp(utc_ts, 0).map(|dt| dt.with_timezone(tz).offset().fix().local_minus_utc()).unwrap_or(0),
        }
    }

    pub fn utc_to_local(&self, utc: DateTime) -> DateTime {
        match self {
            TimeZone::Utc => utc,
            TimeZone::FixedOffset(off) => utc.and_utc().with_timezone(off).naive_local(),
            TimeZone::Iana(tz) => utc.and_utc().with_timezone(tz).naive_local(),
        }
    }

    fn resolve_local(&self, local: DateTime) -> LocalResolution {
        match self {
            TimeZone::Utc => LocalResolution::Unique(local),
            TimeZone::FixedOffset(off) => match off.from_local_datetime(&local) {
                LocalResult::Single(dt) => LocalResolution::Unique(dt.naive_utc()),
                LocalResult::Ambiguous(a, b) => LocalResolution::Fold(a.naive_utc(), b.naive_utc()),
                LocalResult::None => LocalResolution::Gap(local - TimeDelta::seconds(off.local_minus_utc() as i64)),
            },
            TimeZone::Iana(tz) => match tz.from_local_datetime(&local) {
                LocalResult::Single(dt) => LocalResolution::Unique(dt.naive_utc()),
                LocalResult::Ambiguous(earliest, latest) => LocalResolution::Fold(earliest.naive_utc(), latest.naive_utc()),
                LocalResult::None => {
                    // Spring-forward gap: use the pre-transition offset (3 hours earlier in
                    // local wall time) to shift forward by the exact transition delta in all
                    // hemispheres and for any DST delta (e.g. 1h or 30m).
                    let probe = local - TimeDelta::hours(3);
                    let pre_offset_secs = match tz.from_local_datetime(&probe) {
                        LocalResult::Single(dt) => dt.offset().fix().local_minus_utc(),
                        LocalResult::Ambiguous(a, _) => a.offset().fix().local_minus_utc(),
                        LocalResult::None => 0,
                    };
                    LocalResolution::Gap(local - TimeDelta::seconds(pre_offset_secs as i64))
                }
            },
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
        assert!(Schedule::parse("0 0 31 2 *", None).is_err());
        assert!(Schedule::parse("0 0 31 4 *", None).is_err());
        let leap = Schedule::parse("0 0 29 2 *", None).unwrap();
        assert_eq!(leap.next_after(dt(2026, 1, 1, 0, 0, 0)), dt(2028, 2, 29, 0, 0, 0));
    }

    #[test]
    fn resolves_iana_timezones_past_2037_and_across_hemispheres() {
        let toronto = Schedule::parse("every day at 3am America/Toronto", None).unwrap();
        assert_eq!(toronto.next_after(dt(2026, 1, 15, 7, 0, 0)), dt(2026, 1, 15, 8, 0, 0));
        assert_eq!(toronto.next_after(dt(2026, 7, 15, 6, 0, 0)), dt(2026, 7, 15, 7, 0, 0));
        // Past 2037 (where fat TZif transition tables stop).
        assert_eq!(toronto.next_after(dt(2040, 7, 15, 6, 0, 0)), dt(2040, 7, 15, 7, 0, 0));
        assert_eq!(toronto.next_after(dt(2040, 1, 15, 7, 0, 0)), dt(2040, 1, 15, 8, 0, 0));

        let sydney = TimeZone::load("Australia/Sydney").unwrap();
        assert_eq!(sydney.offset_at_utc(dt(2026, 1, 15, 12, 0, 0).and_utc().timestamp()), 39_600);
        assert_eq!(sydney.offset_at_utc(dt(2026, 7, 15, 12, 0, 0).and_utc().timestamp()), 36_000);
        assert_eq!(sydney.offset_at_utc(dt(2040, 11, 15, 12, 0, 0).and_utc().timestamp()), 39_600);

        let fixed = TimeZone::load("+05:30").unwrap();
        assert_eq!(fixed.offset_at_utc(dt(2026, 6, 1, 0, 0, 0).and_utc().timestamp()), 19_800);
        assert!(TimeZone::load("Not/A_Zone").is_err());
    }

    #[test]
    fn handles_dst_spring_forward_and_fall_back_without_double_fire_on_restart() {
        // Toronto spring-forward: 2026-03-08 02:00 -> 03:00 (07:00Z).
        let toronto_gap = Schedule::parse("30 2 * * * America/Toronto", None).unwrap();
        assert_eq!(toronto_gap.next_after(dt(2026, 3, 8, 5, 0, 0)), dt(2026, 3, 8, 7, 30, 0));

        // Sydney spring-forward: 2026-10-04 02:00 -> 03:00 (2026-10-03 16:00Z).
        let sydney = TimeZone::load("Australia/Sydney").unwrap();
        assert_eq!(sydney.local_to_utc(dt(2026, 10, 4, 2, 30, 0)), dt(2026, 10, 3, 16, 30, 0));

        // Lord Howe Island 30-min spring-forward: 2026-10-04 02:00 (+10:30) -> 02:30 (+11:00).
        let lhi = TimeZone::load("Australia/Lord_Howe").unwrap();
        assert_eq!(lhi.local_to_utc(dt(2026, 10, 4, 2, 15, 0)), dt(2026, 10, 3, 15, 45, 0));

        // Toronto fall-back: 2026-11-01 01:00..01:59 repeats (05:00Z..05:59Z EDT, 06:00Z..06:59Z EST).
        // 1. `*/5 * * * *` runs continuously through the repeated hour (zero 65-min hole).
        let every_5m = Schedule::parse("*/5 * * * * America/Toronto", None).unwrap();
        assert_eq!(every_5m.next_after(dt(2026, 11, 1, 5, 55, 0)), dt(2026, 11, 1, 6, 0, 0));
        assert_eq!(every_5m.next_after(dt(2026, 11, 1, 6, 0, 0)), dt(2026, 11, 1, 6, 5, 0));

        // 2. `0 * * * *` (hourly) fires every 60 minutes (05:00Z -> 06:00Z -> 07:00Z).
        let hourly = Schedule::parse("0 * * * * America/Toronto", None).unwrap();
        assert_eq!(hourly.next_after(dt(2026, 11, 1, 5, 0, 0)), dt(2026, 11, 1, 6, 0, 0));
        assert_eq!(hourly.next_after(dt(2026, 11, 1, 6, 0, 0)), dt(2026, 11, 1, 7, 0, 0));

        // 3. `30 1 * * *` (daily at 1:30am) fires ONCE on Nov 1 (05:30Z) and NEVER double-fires
        //    even if a scheduler restarts at 05:31Z or `tick_recurring_tasks` probes at 06:29:59Z!
        let daily_130 = Schedule::parse("30 1 * * * America/Toronto", None).unwrap();
        assert_eq!(daily_130.next_after(dt(2026, 11, 1, 5, 0, 0)), dt(2026, 11, 1, 5, 30, 0));
        assert_eq!(daily_130.next_after(dt(2026, 11, 1, 5, 30, 0)), dt(2026, 11, 2, 6, 30, 0));
        assert_eq!(daily_130.next_after(dt(2026, 11, 1, 5, 31, 0)), dt(2026, 11, 2, 6, 30, 0));
        assert_eq!(daily_130.next_after(dt(2026, 11, 1, 6, 29, 59)), dt(2026, 11, 2, 6, 30, 0));

        // 4. Lord Howe Island 30-min fall-back: 2026-04-05 02:00 (+11:00) -> 01:30 (+10:30).
        //    01:30..01:59 repeats (14:30Z..14:59Z LHDT, 15:00Z..15:29Z LHST).
        let lhi_5m = Schedule::parse("*/5 * * * * Australia/Lord_Howe", None).unwrap();
        assert_eq!(lhi_5m.next_after(dt(2026, 4, 4, 14, 55, 0)), dt(2026, 4, 4, 15, 0, 0));
        assert_eq!(lhi_5m.next_after(dt(2026, 4, 4, 15, 0, 0)), dt(2026, 4, 4, 15, 5, 0));
    }
}
