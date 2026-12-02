//! Zero-dependency recurring schedule parser (5-field cron + Solid Queue / Fugit
//! natural English phrases) and POSIX TZif v2/v3 IANA timezone resolver.

use std::path::PathBuf;
use std::time::Duration;

use chrono::{Datelike, NaiveDate, NaiveDateTime, TimeDelta, Timelike};

use crate::DateTime;
use crate::error::{Error, Result};

/// A parsed recurring schedule, either a fixed sub-minute interval or a
/// calendar cron expression evaluated in a [`TimeZone`].
#[derive(Debug, Clone)]
pub enum Schedule {
    /// Fixed interval (e.g. `every 10 seconds`).
    Interval { secs: u64, raw: String },
    /// Standard 5-field cron evaluated in `timezone`.
    Cron { minute: Vec<u32>, hour: Vec<u32>, dom: Vec<u32>, month: Vec<u32>, dow: Vec<u32>, dom_any: bool, dow_any: bool, timezone: TimeZone, raw: String },
}

impl Schedule {
    /// Parses a 5-field cron string, `@hourly`/`@daily`/`@weekly`/`@monthly`/`@yearly`,
    /// or natural English phrasing (`every 5 minutes`, `every hour at minute 12`,
    /// `every day at 3am America/Toronto`, `every monday at 9:30am`).
    pub fn parse(input: &str, default_tz: Option<&str>) -> Result<Self> {
        let raw = input.trim().to_string();
        if raw.is_empty() {
            return Err(Error::Other("recurring schedule cannot be empty".into()));
        }

        let lower = raw.to_ascii_lowercase();
        if lower.starts_with("every ") {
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
            Schedule::Interval { raw, .. } | Schedule::Cron { raw, .. } => raw,
        }
    }

    /// Returns the next UTC execution timestamp strictly after `after_utc`.
    pub fn next_after(&self, after_utc: DateTime) -> DateTime {
        match self {
            Schedule::Interval { secs, .. } => {
                let s = (*secs).max(1) as i64;
                let ts = after_utc.and_utc().timestamp();
                let next_ts = ((ts / s) + 1) * s;
                chrono::DateTime::from_timestamp(next_ts, 0).map(|dt| dt.naive_utc()).unwrap_or_else(|| after_utc + TimeDelta::seconds(s))
            }
            Schedule::Cron { minute, hour, dom, month, dow, dom_any, dow_any, timezone, .. } => {
                // Start from the next whole minute in UTC, convert to local wall-clock time.
                let base_ts = after_utc.and_utc().timestamp();
                let start_utc_ts = ((base_ts / 60) + 1) * 60;
                let start_utc = chrono::DateTime::from_timestamp(start_utc_ts, 0).map(|dt| dt.naive_utc()).unwrap_or(after_utc);
                let mut local = timezone.utc_to_local(start_utc);

                // Search up to 8 years (handles leap-day Feb 29 schedules).
                let max_year = local.year() + 8;
                while local.year() <= max_year {
                    if !month.contains(&local.month()) {
                        local = next_month_start(local);
                        continue;
                    }
                    let d_match = dom.contains(&local.day());
                    let w_match = dow.contains(&local.weekday().num_days_from_sunday());
                    let day_ok = match (*dom_any, *dow_any) {
                        (true, true) => true,
                        (false, true) => d_match,
                        (true, false) => w_match,
                        (false, false) => d_match || w_match,
                    };
                    if !day_ok {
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

                    // Convert candidate local wall-clock back to UTC; ensure strictly > after_utc.
                    let candidate_utc = timezone.local_to_utc(local);
                    if candidate_utc > after_utc {
                        return candidate_utc;
                    }
                    local += TimeDelta::minutes(1);
                }
                after_utc + TimeDelta::days(1)
            }
        }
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
    // Strip optional trailing timezone token if the last token looks like a TZ (contains '/' or is UTC/GMT/offset).
    let (body_parts, tz_name) = if parts.len() >= 3 && looks_like_timezone(parts[parts.len() - 1]) {
        (&parts[1..parts.len() - 1], Some(parts[parts.len() - 1]))
    } else {
        (&parts[1..], default_tz)
    };
    let lower: Vec<String> = body_parts.iter().map(|s| s.to_ascii_lowercase()).collect();
    let refs: Vec<&str> = lower.iter().map(String::as_str).collect();

    match refs.as_slice() {
        ["second"] => Ok(Schedule::Interval { secs: 1, raw: raw.to_string() }),
        [n, "second" | "seconds"] => {
            let n: u64 = n.parse().map_err(|_| Error::Other(format!("invalid schedule interval: {raw}")))?;
            if n == 0 {
                return Err(Error::Other(format!("schedule interval must be > 0: {raw}")));
            }
            Ok(Schedule::Interval { secs: n, raw: raw.to_string() })
        }
        ["minute"] => parse_cron_fields("* * * * *", tz_name, raw.to_string()),
        [n, "minute" | "minutes"] => {
            let n: u32 = n.parse().map_err(|_| Error::Other(format!("invalid schedule interval: {raw}")))?;
            if n == 0 || n > 59 {
                return Err(Error::Other(format!("invalid minute interval {n}: {raw}")));
            }
            let expr = if n == 1 { "* * * * *".into() } else { format!("*/{n} * * * *") };
            parse_cron_fields(&expr, tz_name, raw.to_string())
        }
        ["hour"] => parse_cron_fields("0 * * * *", tz_name, raw.to_string()),
        [n, "hour" | "hours"] => {
            let n: u32 = n.parse().map_err(|_| Error::Other(format!("invalid schedule interval: {raw}")))?;
            if n == 0 || n > 23 {
                return Err(Error::Other(format!("invalid hour interval {n}: {raw}")));
            }
            let expr = if n == 1 { "0 * * * *".into() } else { format!("0 */{n} * * *") };
            parse_cron_fields(&expr, tz_name, raw.to_string())
        }
        ["hour", "at", "minute", m] => {
            let m: u32 = m.parse().map_err(|_| Error::Other(format!("invalid minute in schedule: {raw}")))?;
            if m > 59 {
                return Err(Error::Other(format!("minute out of range in schedule: {raw}")));
            }
            parse_cron_fields(&format!("{m} * * * *"), tz_name, raw.to_string())
        }
        ["day"] => parse_cron_fields("0 0 * * *", tz_name, raw.to_string()),
        ["day", "at", time_str] => {
            let (h, m) = parse_clock_time(time_str).ok_or_else(|| Error::Other(format!("invalid time '{time_str}' in schedule: {raw}")))?;
            parse_cron_fields(&format!("{m} {h} * * *"), tz_name, raw.to_string())
        }
        [day_name] if parse_weekday_name(day_name).is_some() => {
            let dow = parse_weekday_name(day_name).unwrap();
            parse_cron_fields(&format!("0 0 * * {dow}"), tz_name, raw.to_string())
        }
        [day_name, "at", time_str] if parse_weekday_name(day_name).is_some() => {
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

    Ok(Schedule::Cron { minute, hour, dom, month, dow, dom_any: fields[2] == "*", dow_any: fields[4] == "*", timezone, raw })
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
// Minimal RFC 8536 TZif v2/v3 timezone resolver (zero external dependencies)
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

    /// Converts a local wall-clock time to UTC. During DST spring-forward gaps,
    /// shifts forward by the transition delta; during fall-back folds, picks the
    /// earlier (first) occurrence.
    pub fn local_to_utc(&self, local: DateTime) -> DateTime {
        let local_ts = local.and_utc().timestamp();
        // Two-step fixed-point iteration resolves DST boundaries cleanly.
        let guess1 = local_ts - self.offset_at_utc(local_ts) as i64;
        let offset2 = self.offset_at_utc(guess1) as i64;
        let utc_ts = local_ts - offset2;
        chrono::DateTime::from_timestamp(utc_ts, 0).map(|dt| dt.naive_utc()).unwrap_or(local)
    }
}

impl TzifZone {
    fn offset_at_utc(&self, utc_ts: i64) -> i32 {
        match self.transitions.binary_search_by_key(&utc_ts, |&(t, _)| t) {
            Ok(idx) => self.transitions[idx].1,
            Err(0) => self.initial_offset,
            Err(idx) => self.transitions[idx - 1].1,
        }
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
    let timecnt = read_be_u32(data, start + 32)? as usize;
    let typecnt = read_be_u32(data, start + 36)? as usize;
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
    let mut transitions = Vec::with_capacity(timecnt);
    for (t, ti) in times.into_iter().zip(type_indices) {
        let utoff = *offsets.get(ti).ok_or_else(|| Error::Other("TZif type index out of bounds".into()))?;
        transitions.push((t, utoff));
    }
    Ok(TzifZone { transitions, initial_offset: offsets[0] })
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
        // 2026-06-01 is Monday
        assert_eq!(s6.next_after(dt(2026, 6, 1, 9, 0, 0)), dt(2026, 6, 1, 9, 30, 0));
        assert_eq!(s6.next_after(dt(2026, 6, 1, 9, 30, 0)), dt(2026, 6, 8, 9, 30, 0));

        assert!(Schedule::parse("", None).is_err());
        assert!(Schedule::parse("not a schedule", None).is_err());
        assert!(Schedule::parse("every 0 minutes", None).is_err());
    }

    #[test]
    fn resolves_iana_timezone_with_dst_transitions() {
        // America/Toronto: EST (-5h) in winter, EDT (-4h) in summer.
        let s = Schedule::parse("every day at 3am America/Toronto", None).unwrap();
        // Jan 15 (EST, UTC-5): 3am Toronto = 08:00 UTC.
        assert_eq!(s.next_after(dt(2026, 1, 15, 7, 0, 0)), dt(2026, 1, 15, 8, 0, 0));
        // July 15 (EDT, UTC-4): 3am Toronto = 07:00 UTC.
        assert_eq!(s.next_after(dt(2026, 7, 15, 6, 0, 0)), dt(2026, 7, 15, 7, 0, 0));

        let s_half = Schedule::parse("every day at 4:30am America/Toronto", None).unwrap();
        assert_eq!(s_half.next_after(dt(2026, 7, 15, 8, 0, 0)), dt(2026, 7, 15, 8, 30, 0));
    }
}
