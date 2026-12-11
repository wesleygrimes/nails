//! `ActiveStorage::LogSubscriber`: structured, colored Rails-style logs for
//! storage service operations and previews.

use std::time::Instant;

const CYAN: &str = "36";
const GREEN: &str = "32";
const BLUE: &str = "34";
const RED: &str = "31";

fn log_event(service: &str, started: Instant, color: &str, message: &str) {
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    nails::log(format!("  \x1b[1;{CYAN}m{service} Storage ({ms:.1}ms)\x1b[0m \x1b[1;{color}m{message}\x1b[0m"));
}

pub fn instrument_upload<T>(service: &str, key: &str, checksum: Option<&str>, f: impl FnOnce() -> T) -> T {
    let started = Instant::now();
    let res = f();
    let msg = match checksum {
        Some(c) => format!("Uploaded file to key: {key} (checksum: {c})"),
        None => format!("Uploaded file to key: {key}"),
    };
    log_event(service, started, GREEN, &msg);
    res
}

pub fn instrument_download<T>(service: &str, key: &str, f: impl FnOnce() -> T) -> T {
    let started = Instant::now();
    let res = f();
    log_event(service, started, BLUE, &format!("Downloaded file from key: {key}"));
    res
}

pub fn instrument_delete<T>(service: &str, key: &str, f: impl FnOnce() -> T) -> T {
    let started = Instant::now();
    let res = f();
    log_event(service, started, RED, &format!("Deleted file from key: {key}"));
    res
}

pub fn instrument_delete_prefixed<T>(service: &str, prefix: &str, f: impl FnOnce() -> T) -> T {
    let started = Instant::now();
    let res = f();
    log_event(service, started, RED, &format!("Deleted files by key prefix: {prefix}"));
    res
}

pub fn instrument_exist<T>(service: &str, key: &str, f: impl FnOnce() -> T) -> T {
    let started = Instant::now();
    let res = f();
    log_event(service, started, BLUE, &format!("Checked if file exists at key: {key}"));
    res
}

pub fn instrument_url<T>(service: &str, key: &str, f: impl FnOnce() -> T) -> T {
    let started = Instant::now();
    let res = f();
    log_event(service, started, BLUE, &format!("Generated URL for file at key: {key}"));
    res
}

pub fn instrument_mirror<T>(service: &str, key: &str, checksum: Option<&str>, f: impl FnOnce() -> T) -> T {
    let started = Instant::now();
    let res = f();
    let msg = match checksum {
        Some(c) => format!("Mirrored file at key: {key} (checksum: {c})"),
        None => format!("Mirrored file at key: {key}"),
    };
    log_event(service, started, GREEN, &msg);
    res
}

pub fn instrument_preview<T>(service: &str, key: &str, f: impl FnOnce() -> T) -> T {
    let started = Instant::now();
    let res = f();
    log_event(service, started, BLUE, &format!("Previewed file from key: {key}"));
    res
}
