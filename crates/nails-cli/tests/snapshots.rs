//! Snapshot tests for `nails new` and every `nails generate` generator.
//!
//! Run `INSTA_UPDATE=always mise test nails-framework-cli` after an intentional
//! template change, then inspect `git diff` to verify the updated snapshots.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::process::Command;

use tempfile::TempDir;

const NAILS_BIN: &str = env!("CARGO_BIN_EXE_nails");
const VERSION: &str = env!("CARGO_PKG_VERSION");

fn run_nails(cwd: &Path, args: &[&str]) {
    let output = Command::new(NAILS_BIN)
        .args(args)
        .current_dir(cwd)
        .env("NAILS_PATH", "/workspace/crates/nails")
        .env("NAILS_QUEUE_PATH", "/workspace/crates/nails-queue")
        .env("NAILS_CABLE_PATH", "/workspace/crates/nails-cable")
        .env("NAILS_STORAGE_PATH", "/workspace/crates/nails-storage")
        .output()
        .expect("run nails binary");
    assert!(
        output.status.success(),
        "nails {:?} failed:\nstdout:\n{}\nstderr:\n{}",
        args,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

fn collect_files(root: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
        let mut entries: Vec<_> = std::fs::read_dir(dir).expect("read dir").flatten().collect();
        entries.sort_by_key(std::fs::DirEntry::file_name);
        for entry in entries {
            let path = entry.path();
            if path.file_name().is_some_and(|n| n == ".git") {
                continue;
            }
            if path.is_dir() {
                walk(base, &path, out);
            } else {
                let rel = path.strip_prefix(base).expect("relative path").to_string_lossy().replace('\\', "/");
                out.insert(rel, std::fs::read(&path).expect("read file"));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

/// Replaces non-deterministic values (keys, migration timestamps, sample dates,
/// package version) so snapshots stay stable across machines and releases.
fn render_files(files: &BTreeMap<String, Vec<u8>>) -> String {
    let mut timestamps = BTreeSet::new();
    for path in files.keys() {
        if let Some(rest) = path.strip_prefix("db/migrate/")
            && rest.len() > 14
            && rest.as_bytes()[..14].iter().all(u8::is_ascii_digit)
            && rest.as_bytes()[14] == b'_'
        {
            timestamps.insert(rest[..14].to_string());
        }
    }
    let ts_map: Vec<(String, String)> = timestamps.into_iter().enumerate().map(|(i, ts)| (ts, format!("{:014}", i + 1))).collect();

    let mut out = String::new();
    for (raw_path, bytes) in files {
        let mut path = raw_path.clone();
        for (real, norm) in &ts_map {
            path = path.replace(real, norm);
        }
        let mut body = match path.as_str() {
            "config/master.key" => "<MASTER_KEY>\n".to_string(),
            "config/credentials.yml.enc" => "<ENCRYPTED_CREDENTIALS>\n".to_string(),
            _ => String::from_utf8_lossy(bytes).into_owned(),
        };
        for (real, norm) in &ts_map {
            body = body.replace(real, norm);
        }
        if path == "README.md" {
            body = body.replace(VERSION, "<VERSION>");
        }
        if path.starts_with("test/fixtures/") && path.ends_with(".yml") {
            body = redact_fixture_dates(&body);
        }
        out.push_str(&format!("=== {path} ===\n"));
        out.push_str(&body);
        if !body.is_empty() && !body.ends_with('\n') {
            out.push('\n');
        }
        out.push('\n');
    }
    out
}

fn redact_fixture_dates(body: &str) -> String {
    let mut out = String::with_capacity(body.len());
    for line in body.lines() {
        if let Some((prefix, val)) = line.split_once(": ") {
            if is_datetime_sample(val) {
                out.push_str(prefix);
                out.push_str(": <DATETIME>\n");
                continue;
            }
            if is_date_sample(val) {
                out.push_str(prefix);
                out.push_str(": <DATE>\n");
                continue;
            }
        }
        out.push_str(line);
        out.push('\n');
    }
    out
}

fn is_date_sample(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 10
        && b[0..4].iter().all(u8::is_ascii_digit)
        && b[4] == b'-'
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[7] == b'-'
        && b[8..10].iter().all(u8::is_ascii_digit)
}

fn is_datetime_sample(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 19
        && is_date_sample(&s[..10])
        && b[10] == b' '
        && b[11..13].iter().all(u8::is_ascii_digit)
        && b[13] == b':'
        && b[14..16].iter().all(u8::is_ascii_digit)
        && b[16] == b':'
        && b[17..19].iter().all(u8::is_ascii_digit)
}

fn new_app(new_args: &[&str]) -> (TempDir, std::path::PathBuf) {
    let tmp = TempDir::new().expect("temp dir");
    let mut args = vec!["new", "blog"];
    args.extend_from_slice(new_args);
    run_nails(tmp.path(), &args);
    let app = tmp.path().join("blog");
    (tmp, app)
}

fn diff_generator(new_args: &[&str], gen_args: &[&str]) -> String {
    let (_tmp, app) = new_app(new_args);
    let before = collect_files(&app);
    let mut args = vec!["generate"];
    args.extend_from_slice(gen_args);
    run_nails(&app, &args);
    let after = collect_files(&app);
    let changed: BTreeMap<String, Vec<u8>> = after.into_iter().filter(|(k, v)| before.get(k) != Some(v)).collect();
    render_files(&changed)
}

#[test]
fn snapshot_new_app() {
    let (_tmp, app) = new_app(&[]);
    insta::assert_snapshot!(render_files(&collect_files(&app)));
}

#[test]
fn snapshot_new_app_api_postgres_redis() {
    let (_tmp, default_app) = new_app(&[]);
    let (_tmp2, variant_app) = new_app(&["--api", "-d", "postgresql", "--cable", "redis"]);
    let default_files = collect_files(&default_app);
    let variant_files = collect_files(&variant_app);

    let removed: Vec<&str> = default_files.keys().filter(|k| !variant_files.contains_key(*k)).map(String::as_str).collect();
    let changed: BTreeMap<String, Vec<u8>> =
        variant_files.into_iter().filter(|(k, v)| k != "config/master.key" && k != "config/credentials.yml.enc" && default_files.get(k) != Some(v)).collect();

    let mut out = String::from("=== removed ===\n");
    for path in removed {
        out.push_str(path);
        out.push('\n');
    }
    out.push('\n');
    out.push_str(&render_files(&changed));
    insta::assert_snapshot!(out);
}

#[test]
fn snapshot_generate_scaffold() {
    insta::assert_snapshot!(diff_generator(
        &[],
        &[
            "scaffold",
            "Post",
            "title:string",
            "body:text",
            "published:boolean",
            "price:decimal{10,2}",
            "published_at:datetime",
            "publish_on:date",
            "author:references"
        ]
    ));
}

#[test]
fn snapshot_generate_scaffold_api() {
    insta::assert_snapshot!(diff_generator(&["--api"], &["scaffold", "Post", "title:string", "body:text"]));
}

#[test]
fn snapshot_generate_model() {
    insta::assert_snapshot!(diff_generator(&[], &["model", "Comment", "post:references", "body:text"]));
}

#[test]
fn snapshot_generate_migration() {
    insta::assert_snapshot!(diff_generator(&[], &["migration", "AddSlugToPosts", "slug:string"]));
}

#[test]
fn snapshot_generate_controller() {
    insta::assert_snapshot!(diff_generator(&[], &["controller", "Pages", "home", "about"]));
}

#[test]
fn snapshot_generate_job() {
    insta::assert_snapshot!(diff_generator(&[], &["job", "ProcessPost", "--queue", "mailers"]));
}

#[test]
fn snapshot_generate_channel() {
    insta::assert_snapshot!(diff_generator(&[], &["channel", "Chat", "speak"]));
}

#[test]
fn snapshot_generate_mailer() {
    insta::assert_snapshot!(diff_generator(&[], &["mailer", "User", "welcome"]));
}

#[test]
fn snapshot_generate_script() {
    insta::assert_snapshot!(diff_generator(&[], &["script", "backfill"]));
}

#[test]
fn snapshot_generate_system_test() {
    insta::assert_snapshot!(diff_generator(&[], &["system_test", "posts"]));
}

#[test]
fn snapshot_generate_authentication() {
    insta::assert_snapshot!(diff_generator(&[], &["authentication"]));
}
