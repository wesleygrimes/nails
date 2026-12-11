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
        .env("NAILS_CACHE_PATH", "/workspace/crates/nails-cache")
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

#[test]
fn activestorage_js_md5_and_direct_upload_retry_guards() {
    if Command::new("node").arg("--version").output().is_err() {
        return;
    }
    let dir = TempDir::new().expect("tempdir");
    run_nails(dir.path(), &["new", "js_check", "--no-git"]);
    let js_path = dir.path().join("js_check/public/assets/activestorage.js");
    let script = r#"
import fs from "node:fs";
import crypto from "node:crypto";
import assert from "node:assert/strict";

const src = fs.readFileSync(process.argv[1], "utf8");
// Evaluate md5Base64 against Node's native crypto MD5 on RFC 1321 + multi-block inputs
const modSrc = src.replace("export function start()", "export { md5Base64, handleFormSubmit }; export function start()");
const tmpFile = process.argv[1] + ".mjs";
fs.writeFileSync(tmpFile, modSrc);
const mod = await import("file://" + tmpFile);

for (const input of ["", "a", "abc", "message digest", "abcdefghijklmnopqrstuvwxyz", "x".repeat(200)]) {
  const bytes = new TextEncoder().encode(input);
  const expected = crypto.createHash("md5").update(bytes).digest("base64");
  assert.equal(mod.md5Base64(bytes), expected, `MD5 mismatch for len=${input.length}`);
}

// Verify handleFormSubmit blocks double-submit while in flight and cleans up hidden inputs on partial failure
class FakeElement {
  constructor(tag) {
    this.tagName = tag;
    this.attributes = new Map();
    this.dataset = {};
    this.disabled = false;
    this.children = [];
    this.parent = null;
    this.name = "";
    this.value = "";
    this.type = "";
  }
  setAttribute(k, v) { this.attributes.set(k, v); }
  hasAttribute(k) { return this.attributes.has(k); }
  removeAttribute(k) { this.attributes.delete(k); }
  dispatchEvent() {}
  insertAdjacentElement(_pos, el) {
    el.parent = this.parent;
    this.parent.children.push(el);
  }
  remove() {
    if (this.parent) this.parent.children = this.parent.children.filter((c) => c !== this);
  }
}
class FakeForm extends FakeElement {
  constructor() { super("FORM"); this.submitted = 0; this.requestedSubmits = []; this.submitEvents = []; }
  querySelectorAll() { return this.fileInputs.filter((i) => !i.disabled); }
  submit() { this.submitted += 1; }
  requestSubmit(submitter) {
    this.requestedSubmits.push(submitter ?? null);
    let prevented = false;
    const ev = { target: this, submitter: submitter ?? null, preventDefault: () => { prevented = true; } };
    mod.handleFormSubmit(ev);
    this.submitEvents.push({ submitter: submitter ?? null, prevented });
  }
}
globalThis.HTMLFormElement = FakeForm;
globalThis.CustomEvent = class { constructor(type, opts) { this.type = type; this.detail = opts?.detail; } };
globalThis.document = {
  createElement: (tag) => new FakeElement(tag),
  querySelector: () => null,
  addEventListener: () => {},
};
let attempt = 0;
let createdIds = 0;
globalThis.XMLHttpRequest = class {
  constructor() { this.listeners = {}; this.upload = { addEventListener: () => {} }; }
  open(method, url) { this.method = method; this.url = url; }
  setRequestHeader() {}
  addEventListener(ev, fn) { this.listeners[ev] = fn; }
  send() {
    if (this.method === "POST") {
      createdIds += 1;
      // Fail the 2nd file on the first attempt, succeed all files on retry
      if (attempt === 1 && createdIds === 2) {
        this.status = 500;
      } else {
        this.status = 200;
        this.response = { signed_id: `blob-${createdIds}`, direct_upload: { url: "/put", headers: {} } };
      }
      queueMicrotask(() => this.listeners.load());
    } else {
      this.status = 204;
      queueMicrotask(() => this.listeners.load());
    }
  }
};

const form = new FakeForm();
const input = new FakeElement("INPUT");
input.parent = form;
input.name = "post[docs][]";
input.dataset.directUploadUrl = "/direct_uploads";
input.files = [
  { name: "a.txt", type: "text/plain", size: 1, arrayBuffer: async () => new Uint8Array([65]).buffer, slice: () => new Uint8Array([65]) },
  { name: "b.txt", type: "text/plain", size: 1, arrayBuffer: async () => new Uint8Array([66]).buffer, slice: () => new Uint8Array([66]) },
];
form.fileInputs = [input];

// Attempt 1: file 1 succeeds, file 2 fails; double-submit mid-flight must be prevented
attempt = 1;
let prevented = false;
mod.handleFormSubmit({ target: form, preventDefault: () => { prevented = true; } });
assert.equal(prevented, true);
assert.equal(form.hasAttribute("data-direct-uploads-processing"), true);
let doubleSubmitPrevented = false;
mod.handleFormSubmit({ target: form, preventDefault: () => { doubleSubmitPrevented = true; } });
assert.equal(doubleSubmitPrevented, true, "second submit while in flight must be blocked");

await new Promise((r) => setTimeout(r, 30));
assert.equal(form.hasAttribute("data-direct-uploads-processing"), false);
assert.equal(form.children.length, 0, "hidden input from partial failure must be removed before retry");
assert.equal(input.disabled, false);

// Attempt 2: retry succeeds with exactly 2 hidden inputs and calls requestSubmit with original submitter
attempt = 2;
const publishButton = { form, name: "commit", value: "Publish", disabled: false };
mod.handleFormSubmit({ target: form, submitter: publishButton, preventDefault: () => {} });
await new Promise((r) => setTimeout(r, 30));
assert.equal(form.submitted, 0, "should use requestSubmit rather than submit() so submitter and Turbo listeners run");
assert.equal(form.requestedSubmits.length, 1);
assert.equal(form.requestedSubmits[0], publishButton, "requestSubmit must receive the original submitter button");
assert.equal(form.submitEvents.length, 1);
assert.equal(form.submitEvents[0].prevented, false, "second submit event after uploads finish must not be prevented");
assert.equal(form.children.length, 2, "retry must submit exactly 2 hidden inputs");
fs.unlinkSync(tmpFile);
"#;
    let output = Command::new("node").args(["--input-type=module", "-e", script, js_path.to_str().unwrap()]).output().expect("run node");
    assert!(
        output.status.success(),
        "activestorage.js node check failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn snapshot_generate_action_mailbox_install() {
    insta::assert_snapshot!(diff_generator(&[], &["action_mailbox:install"]));
}

#[test]
fn snapshot_generate_mailbox() {
    insta::assert_snapshot!(diff_generator(&[], &["mailbox", "Support"]));
}
