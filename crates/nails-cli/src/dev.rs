//! `nails server` in development: build the app, run it, and rebuild +
//! restart when Rust sources change. Templates and public/ files are read per
//! request, so editing them needs no restart. When a build fails, the port
//! serves the compiler output (refreshing itself) until the code compiles.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{JoinHandle, sleep};
use std::time::{Duration, Instant, SystemTime};

const WATCHED: [&str; 4] = ["app", "config", "db", "src"];
const RESTART_MARKERS: [&str; 2] = ["tmp/caching-dev.txt", "tmp/restart.txt"];

pub fn server(root: &Path, args: &[String]) -> Result<(), String> {
    let port = flag(args, &["-p", "--port"]).or_else(|| std::env::var("PORT").ok()).unwrap_or_else(|| "3000".into());
    let bind = flag(args, &["-b", "--binding"]).unwrap_or_else(|| "127.0.0.1".into());
    let addr = format!("{bind}:{port}");
    let bin = root.join("target/debug").join(crate::package_name(root)?);

    println!("=> Nails dev server: watching {} for changes (Ctrl-C to stop)", WATCHED.join("/, ") + "/");
    let mut snapshot = scan(root);
    let mut markers = scan_restart_markers(root);
    let mut child: Option<Child> = None;
    let mut error_page: Option<ErrorPage> = None;
    let mut needs_build = true;

    loop {
        if needs_build {
            let started = Instant::now();
            match build(root) {
                Ok(()) => {
                    stop_child(&mut child);
                    if let Some(page) = error_page.take() {
                        page.stop();
                    }
                    println!("=> Compiled in {:.1}s", started.elapsed().as_secs_f64());
                    let spawned = Command::new(&bin).args(args).current_dir(root).spawn().map_err(|e| format!("could not start {}: {e}", bin.display()))?;
                    child = Some(spawned);
                }
                Err(output) => {
                    eprintln!("{output}");
                    eprintln!("=> Build failed; serving the error at http://{addr} until it compiles.");
                    stop_child(&mut child);
                    if error_page.is_none() {
                        error_page = ErrorPage::start(&addr, &output);
                    } else if let Some(page) = &error_page {
                        page.update(&output);
                    }
                }
            }
        } else {
            stop_child(&mut child);
            let spawned = Command::new(&bin).args(args).current_dir(root).spawn().map_err(|e| format!("could not start {}: {e}", bin.display()))?;
            child = Some(spawned);
        }

        // Wait for a source or restart-marker change.
        loop {
            sleep(Duration::from_millis(400));
            if let Some(c) = child.as_mut()
                && let Ok(Some(status)) = c.try_wait()
            {
                eprintln!("=> Server exited ({status}); waiting for changes...");
                child = None;
            }
            let now = scan(root);
            if now != snapshot {
                sleep(Duration::from_millis(150)); // let editors finish writing
                let settled = scan(root);
                let changed = settled
                    .iter()
                    .find(|(p, t)| snapshot.get(*p) != Some(t))
                    .map(|(p, _)| p.clone())
                    .or_else(|| snapshot.keys().find(|p| !settled.contains_key(*p)).cloned());
                snapshot = settled;
                let what = changed.map_or_default(|p| p.strip_prefix(root).unwrap_or(&p).display().to_string());
                println!("\n=> {what} changed; rebuilding...");
                needs_build = true;
                break;
            }
            let now_markers = scan_restart_markers(root);
            if now_markers != markers {
                let changed = RESTART_MARKERS.iter().find(|m| now_markers.get(**m) != markers.get(**m)).copied().unwrap_or("tmp/restart.txt");
                markers = now_markers;
                if error_page.is_none() {
                    println!("\n=> {changed} changed; restarting...");
                    needs_build = false;
                    break;
                }
            }
        }
    }
}

fn scan_restart_markers(root: &Path) -> BTreeMap<&'static str, Option<SystemTime>> {
    RESTART_MARKERS.iter().map(|&rel| (rel, std::fs::metadata(root.join(rel)).and_then(|m| m.modified()).ok())).collect()
}

fn flag(args: &[String], names: &[&str]) -> Option<String> {
    args.iter().position(|a| names.contains(&a.as_str())).and_then(|i| args.get(i + 1).cloned())
}

/// Modification times of every watched .rs/.toml file.
fn scan(root: &Path) -> BTreeMap<PathBuf, SystemTime> {
    fn walk(dir: &Path, out: &mut BTreeMap<PathBuf, SystemTime>) {
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.extension().is_some_and(|e| e == "rs" || e == "toml")
                && let Ok(t) = entry.metadata().and_then(|m| m.modified())
            {
                out.insert(path, t);
            }
        }
    }
    let mut out = BTreeMap::new();
    for dir in WATCHED {
        walk(&root.join(dir), &mut out);
    }
    if let Ok(t) = std::fs::metadata(root.join("Cargo.toml")).and_then(|m| m.modified()) {
        out.insert(root.join("Cargo.toml"), t);
    }
    out
}

fn build(root: &Path) -> Result<(), String> {
    println!("=> Building...");
    let output = Command::new("cargo")
        .args(["build", "--quiet", "--color", "always"])
        .current_dir(root)
        .stderr(Stdio::piped())
        .output()
        .map_err(|e| format!("could not run cargo: {e}"))?;
    if output.status.success() { Ok(()) } else { Err(String::from_utf8_lossy(&output.stderr).into_owned()) }
}

/// Stops the app gracefully (SIGINT, like Ctrl-C), killing it after 3s.
fn stop_child(child: &mut Option<Child>) {
    let Some(mut c) = child.take() else { return };
    let _ = Command::new("kill").args(["-INT", &c.id().to_string()]).status();
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if let Ok(Some(_)) = c.try_wait() {
            return;
        }
        sleep(Duration::from_millis(50));
    }
    let _ = c.kill();
    let _ = c.wait();
}

fn strip_ansi(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            for c in chars.by_ref() {
                if c.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

fn escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

/// A tiny HTTP responder showing the compile error on every request.
struct ErrorPage {
    stop: Arc<AtomicBool>,
    body: Arc<std::sync::Mutex<String>>,
    handle: JoinHandle<()>,
}

impl ErrorPage {
    fn render(output: &str) -> String {
        format!(
            "<!DOCTYPE html><html><head><title>Compile error</title><meta http-equiv=\"refresh\" content=\"2\"><style>body{{font-family:system-ui,sans-serif;margin:0}}header{{background:#c52f24;color:#fff;padding:1rem 2rem}}h1{{margin:0;font-size:1.4rem}}main{{padding:1rem 2rem}}pre{{background:#f6f6f6;padding:1rem;white-space:pre-wrap}}</style></head><body><header><h1>Nails: the app failed to compile</h1></header><main><p>Fix the error below; this page reloads when the build succeeds.</p><pre>{}</pre></main></body></html>",
            escape(&strip_ansi(output))
        )
    }

    fn start(addr: &str, output: &str) -> Option<Self> {
        // The old server may take a moment to release the port.
        let listener = (0..40).find_map(|_| {
            TcpListener::bind(addr).ok().or_else(|| {
                sleep(Duration::from_millis(50));
                None
            })
        })?;
        listener.set_nonblocking(true).ok()?;
        let stop = Arc::new(AtomicBool::new(false));
        let body = Arc::new(std::sync::Mutex::new(Self::render(output)));
        let (s, b) = (stop.clone(), body.clone());
        let handle = std::thread::spawn(move || {
            while !s.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_millis(200)));
                        let mut buf = [0u8; 4096];
                        let _ = stream.read(&mut buf);
                        let page = b.lock().unwrap().clone();
                        let _ = write!(
                            stream,
                            "HTTP/1.1 500 Internal Server Error\r\ncontent-type: text/html; charset=utf-8\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{page}",
                            page.len()
                        );
                    }
                    Err(_) => sleep(Duration::from_millis(50)),
                }
            }
        });
        Some(Self { stop, body, handle })
    }

    fn update(&self, output: &str) {
        *self.body.lock().unwrap() = Self::render(output);
    }

    fn stop(self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = self.handle.join();
    }
}
