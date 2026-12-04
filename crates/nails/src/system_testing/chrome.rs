//! A small Chrome `DevTools` Protocol client: launches headless Chrome and
//! sends commands over its websocket.
//!
//! One background task reads replies and another writes commands, so a call
//! costs about a millisecond. `headless_chrome` shares one socket behind a lock
//! that its reader holds for a 100ms read timeout, which made every call
//! slow.

use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

/// How long one command may take before Chrome is assumed stuck.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);

type Pending = Arc<Mutex<HashMap<u64, mpsc::Sender<Result<Value, String>>>>>;

pub(crate) struct Chrome {
    child: Mutex<Child>,
    profile: PathBuf,
    // Kept alive for the reader and writer tasks.
    _runtime: tokio::runtime::Runtime,
    outgoing: tokio::sync::mpsc::UnboundedSender<String>,
    pending: Pending,
    next_id: AtomicU64,
}

/// `CHROME_PATH`, else the usual install locations.
fn find_chrome() -> Result<PathBuf, String> {
    if let Ok(path) = std::env::var("CHROME_PATH") {
        return Ok(PathBuf::from(path));
    }
    let mac = Path::new("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
    if mac.exists() {
        return Ok(mac.to_path_buf());
    }
    let path = std::env::var_os("PATH").unwrap_or_default();
    for name in ["google-chrome", "google-chrome-stable", "chromium", "chromium-browser", "chrome"] {
        for dir in std::env::split_paths(&path) {
            if dir.join(name).is_file() {
                return Ok(dir.join(name));
            }
        }
    }
    Err("Chrome not found; install it or set CHROME_PATH".into())
}

impl Chrome {
    pub(crate) fn launch() -> Result<Chrome, String> {
        let binary = find_chrome()?;
        let profile = std::env::temp_dir().join(format!("nails-chrome-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&profile);
        let mut child = Command::new(&binary)
            .args([
                "--headless",
                "--remote-debugging-port=0",
                "--no-first-run",
                "--no-default-browser-check",
                "--disable-gpu",
                "--disable-extensions",
                "--disable-background-networking",
                "--disable-sync",
                "--password-store=basic",
                "--use-mock-keychain",
                "--window-size=1400,1400",
            ])
            .arg(format!("--user-data-dir={}", profile.display()))
            .arg("about:blank")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("could not start {}: {e}", binary.display()))?;

        // Chrome prints "DevTools listening on ws://..." to stderr. Keep
        // draining it afterwards so a full pipe never blocks Chrome.
        let stderr = child.stderr.take().expect("piped stderr");
        let (url_tx, url_rx) = mpsc::channel();
        std::thread::spawn(move || {
            let mut url_tx = Some(url_tx);
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if let Some(url) = line.strip_prefix("DevTools listening on ")
                    && let Some(tx) = url_tx.take()
                {
                    let _ = tx.send(url.trim().to_string());
                }
            }
        });
        let Ok(ws_url) = url_rx.recv_timeout(Duration::from_secs(20)) else {
            let _ = child.kill();
            return Err("Chrome started but never printed its DevTools URL".into());
        };

        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().map_err(|e| e.to_string())?;
        let (socket, _) = runtime.block_on(tokio_tungstenite::connect_async(ws_url.as_str())).map_err(|e| format!("could not connect to Chrome: {e}"))?;
        let (mut sink, mut stream) = socket.split();
        let (outgoing, mut outgoing_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        runtime.spawn(async move {
            while let Some(text) = outgoing_rx.recv().await {
                if sink.send(Message::text(text)).await.is_err() {
                    break;
                }
            }
        });
        let pending: Pending = Arc::default();
        let replies = pending.clone();
        runtime.spawn(async move {
            while let Some(Ok(message)) = stream.next().await {
                let Ok(text) = message.to_text() else { continue };
                let Ok(reply) = serde_json::from_str::<Value>(text) else { continue };
                // Events have no id; nothing here needs them.
                let Some(id) = reply.get("id").and_then(Value::as_u64) else { continue };
                let Some(tx) = replies.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&id) else { continue };
                let result = match reply.get("error") {
                    Some(error) => Err(error.get("message").and_then(Value::as_str).unwrap_or("unknown error").to_string()),
                    None => Ok(reply.get("result").cloned().unwrap_or(Value::Null)),
                };
                let _ = tx.send(result);
            }
            // Chrome went away: fail every waiting call instead of letting it time out.
            for (_, tx) in replies.lock().unwrap_or_else(std::sync::PoisonError::into_inner).drain() {
                let _ = tx.send(Err("Chrome closed the connection".into()));
            }
        });

        Ok(Chrome { child: Mutex::new(child), profile, _runtime: runtime, outgoing, pending, next_id: AtomicU64::new(1) })
    }

    /// Sends one command, to the browser or to a page's session, and waits for
    /// its result.
    pub(crate) fn call(&self, session: Option<&str>, method: &str, params: Value) -> Result<Value, String> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel();
        self.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(id, tx);
        let mut command = json!({ "id": id, "method": method, "params": params });
        if let Some(session) = session {
            command["sessionId"] = json!(session);
        }
        if self.outgoing.send(command.to_string()).is_err() {
            return Err("Chrome is not running".into());
        }
        rx.recv_timeout(CALL_TIMEOUT).unwrap_or_else(|_| {
            self.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&id);
            Err(format!("Chrome did not answer {method} within {}s", CALL_TIMEOUT.as_secs()))
        })
    }

    /// Opens a tab with its own session.
    pub(crate) fn new_page(&'static self) -> Result<Page, String> {
        let target = self.call(None, "Target.createTarget", json!({ "url": "about:blank" }))?;
        let target_id = target["targetId"].as_str().ok_or("Target.createTarget returned no targetId")?.to_string();
        let attached = self.call(None, "Target.attachToTarget", json!({ "targetId": target_id, "flatten": true }))?;
        let session_id = attached["sessionId"].as_str().ok_or("Target.attachToTarget returned no sessionId")?.to_string();
        Ok(Page { chrome: self, target_id, session_id })
    }

    /// Closes Chrome and deletes its temporary profile.
    pub(crate) fn quit(&self) {
        let _ = self.outgoing.send(json!({ "id": 0, "method": "Browser.close" }).to_string());
        let mut child = self.child.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        for _ in 0..50 {
            if matches!(child.try_wait(), Ok(Some(_))) {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let _ = child.kill();
        let _ = child.wait();
        let _ = std::fs::remove_dir_all(&self.profile);
    }
}

/// One browser tab.
pub(crate) struct Page {
    chrome: &'static Chrome,
    target_id: String,
    session_id: String,
}

impl Page {
    fn call(&self, method: &str, params: Value) -> Result<Value, String> {
        self.chrome.call(Some(&self.session_id), method, params)
    }

    pub(crate) fn navigate(&self, url: &str) -> Result<(), String> {
        let result = self.call("Page.navigate", json!({ "url": url }))?;
        match result.get("errorText").and_then(Value::as_str) {
            Some(error) => Err(error.to_string()),
            None => Ok(()),
        }
    }

    /// Runs `expression` in the page and returns its value. A thrown
    /// exception is an error.
    pub(crate) fn evaluate(&self, expression: &str) -> Result<Value, String> {
        let result = self.call("Runtime.evaluate", json!({ "expression": expression, "returnByValue": true, "awaitPromise": true }))?;
        if let Some(details) = result.get("exceptionDetails") {
            let message = details["exception"]["description"].as_str().or(details["text"].as_str()).unwrap_or("JavaScript error");
            return Err(message.to_string());
        }
        Ok(result["result"].get("value").cloned().unwrap_or(Value::Null))
    }

    /// A PNG of the whole page.
    pub(crate) fn screenshot(&self) -> Result<Vec<u8>, String> {
        use base64::Engine;
        let result = self.call("Page.captureScreenshot", json!({ "format": "png", "captureBeyondViewport": true }))?;
        let data = result["data"].as_str().ok_or("Page.captureScreenshot returned no data")?;
        base64::engine::general_purpose::STANDARD.decode(data).map_err(|e| e.to_string())
    }
}

impl Drop for Page {
    fn drop(&mut self) {
        let _ = self.chrome.call(None, "Target.closeTarget", json!({ "targetId": self.target_id }));
    }
}
