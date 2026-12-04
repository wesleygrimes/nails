//! `ActionDispatch::SystemTestCase`: tests that drive headless Chrome against
//! the app, served on a random local port, with a Capybara-style API.
//!
//! The browser's requests run on server threads, so system tests can't use the
//! per-thread in-memory databases of the rest of the suite. They share one
//! file database instead, emptied and reloaded from fixtures before each test,
//! and run one at a time.

mod chrome;

use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::app::{AppState, Application};
use crate::record::{ToParam, with_connection};
use chrome::{Chrome, Page};

/// How long finders and assertions retry before failing, like
/// `Capybara.default_max_wait_time`.
const WAIT: Duration = Duration::from_secs(5);

struct Server {
    app: Arc<AppState>,
    base_url: String,
    chrome: Chrome,
}

static SERVER: OnceLock<Server> = OnceLock::new();
static SERIAL: Mutex<()> = Mutex::new(());

unsafe extern "C" {
    fn atexit(callback: extern "C" fn()) -> std::ffi::c_int;
}

/// Statics never drop, so this runs when the test binary exits.
extern "C" fn quit_chrome() {
    if let Some(server) = SERVER.get() {
        server.chrome.quit();
    }
}

fn server(application: fn() -> Application) -> &'static Server {
    SERVER.get_or_init(|| {
        let app = application().boot_for_system_test();
        let addr = crate::app::spawn_test_server(app.clone());
        let chrome = Chrome::launch().unwrap_or_else(|e| panic!("could not start Chrome for system tests: {e}"));
        // SAFETY: registers a plain function with the C runtime; it runs once at exit.
        unsafe { atexit(quit_chrome) };
        Server { app, base_url: format!("http://{addr}"), chrome }
    })
}

/// Empties every table and loads `test/fixtures` again.
fn reset_database(app: &AppState) {
    with_connection(|c| {
        let tables: Vec<String> = c.tables()?.into_iter().filter(|t| t != "schema_migrations").collect();
        c.without_foreign_keys(|| {
            for table in &tables {
                c.execute(&format!("DELETE FROM \"{table}\""), &[])?;
            }
            Ok(())
        })
    })
    .and_then(|()| crate::testing::load_fixtures(&app.root.join("test/fixtures")))
    .expect("reset the system test database");
    crate::mailer::clear_deliveries();
}

/// Quotes `s` as an `XPath` string literal.
fn xpath_literal(s: &str) -> String {
    if !s.contains('\'') {
        format!("'{s}'")
    } else if !s.contains('"') {
        format!("\"{s}\"")
    } else {
        let parts: Vec<String> = s.split('\'').map(|p| format!("'{p}'")).collect();
        format!("concat({})", parts.join(", \"'\", "))
    }
}

/// Quotes `s` as a JavaScript string literal.
fn js(s: &str) -> String {
    serde_json::to_string(s).expect("strings serialize")
}

/// Defines `find(xpath)`: the first visible match, like Capybara, or null.
const FIND: &str = "const find = (xpath) => { const r = document.evaluate(xpath, document, null, XPathResult.ORDERED_NODE_SNAPSHOT_TYPE, null); for (let i = 0; i < r.snapshotLength; i++) { const el = r.snapshotItem(i); if (el.getClientRects().length > 0) return el; } return null; };";

/// Tags the current document before an action, so the next one can be told
/// apart, and notes when a navigation starts.
const MARK_PAGE: &str =
    "window.__nailsPage = true; window.__nailsLeaving = false; window.addEventListener('beforeunload', () => { window.__nailsLeaving = true; });";

/// A browser session against a fresh copy of the fixtures. When a test fails,
/// a screenshot of the page is saved to `tmp/screenshots/`.
pub struct SystemTest {
    server: &'static Server,
    page: Page,
    _serial: MutexGuard<'static, ()>,
}

impl SystemTest {
    pub fn new(application: fn() -> Application) -> Self {
        // A failed test poisons the lock; the next one still runs.
        let serial = SERIAL.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let server = server(application);
        reset_database(&server.app);
        let page = server.chrome.new_page().unwrap_or_else(|e| panic!("could not open a browser tab: {e}"));
        Self { server, page, _serial: serial }
    }

    /// `posts_path` is `t.path("posts")`.
    pub fn path(&self, name: &str) -> String {
        self.server.app.routes.path(name, &[]).unwrap_or_else(|e| panic!("{e}"))
    }

    /// `post_path(@post)` is `t.path_for("post", &post)`.
    pub fn path_for(&self, name: &str, record: &impl ToParam) -> String {
        self.server.app.routes.path(name, &[record.to_param()]).unwrap_or_else(|e| panic!("{e}"))
    }

    /// `execute_script`: runs JavaScript in the page and returns its value.
    #[track_caller]
    pub fn evaluate_script(&self, script: &str) -> Value {
        self.page.evaluate(script).unwrap_or_else(|e| panic!("script failed: {e}"))
    }

    // -----------------------------------------------------------------------
    // Actions
    // -----------------------------------------------------------------------

    /// `visit posts_url`
    #[track_caller]
    pub fn visit(&self, path: &str) {
        let _ = self.page.evaluate(MARK_PAGE);
        if let Err(e) = self.page.navigate(&format!("{}{path}", self.server.base_url)) {
            panic!("could not visit {path}: {e}");
        }
        assert!(self.wait_for_new_page(), "timed out loading {path}");
    }

    /// `click_on "New post"`: a link, button or submit input with this text.
    /// When the click starts a navigation, waits for the next page to load.
    #[track_caller]
    pub fn click_on(&self, text: &str) {
        let q = xpath_literal(text);
        let xpath = format!("//a[normalize-space()={q}] | //button[normalize-space()={q}] | //input[(@type='submit' or @type='button') and @value={q}]");
        let script = format!("(() => {{ {FIND} const el = find({}); if (!el) return false; {MARK_PAGE} el.click(); return true; }})()", js(&xpath));
        assert!(self.act(&script), "Unable to find link or button {text:?}");
        let started = Instant::now();
        while started.elapsed() < Duration::from_millis(100) {
            if self.eval_bool("window.__nailsLeaving !== false") {
                assert!(self.wait_for_new_page(), "timed out loading the page after clicking {text:?}");
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// `fill_in "Title", with: "Hello"`: a field found by its label, name,
    /// id or placeholder.
    #[track_caller]
    pub fn fill_in(&self, locator: &str, with: &str) {
        let set = format!(
            "el.focus(); el.value = {}; el.dispatchEvent(new Event('input', {{ bubbles: true }})); el.dispatchEvent(new Event('change', {{ bubbles: true }}));",
            js(with)
        );
        assert!(self.act_on_field(locator, &set), "Unable to find field {locator:?}");
    }

    /// `check "Published"`
    #[track_caller]
    pub fn check(&self, locator: &str) {
        assert!(self.act_on_field(locator, "if (!el.checked) el.click();"), "Unable to find checkbox {locator:?}");
    }

    /// `uncheck "Published"`
    #[track_caller]
    pub fn uncheck(&self, locator: &str) {
        assert!(self.act_on_field(locator, "if (el.checked) el.click();"), "Unable to find checkbox {locator:?}");
    }

    /// `select "Draft", from: "Status"`
    #[track_caller]
    pub fn select(&self, option: &str, from: &str) {
        let set = format!(
            "const o = [...el.options].find(o => o.text.trim() === {0} || o.value === {0}); if (!o) return false; el.value = o.value; el.dispatchEvent(new Event('change', {{ bubbles: true }}));",
            js(option)
        );
        assert!(self.act_on_field(from, &set), "Unable to find option {option:?} in select box {from:?}");
    }

    /// Saves a PNG of the page to `tmp/screenshots/<name>.png`.
    pub fn take_screenshot(&self, name: &str) -> PathBuf {
        let dir = self.server.app.root.join("tmp/screenshots");
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join(format!("{name}.png"));
        let png = self.page.screenshot().unwrap_or_else(|e| panic!("could not take a screenshot: {e}"));
        std::fs::write(&path, png).unwrap_or_else(|e| panic!("could not save {}: {e}", path.display()));
        path
    }

    // -----------------------------------------------------------------------
    // Assertions (each retries for up to 5 seconds)
    // -----------------------------------------------------------------------

    /// `assert_text "Post was successfully created."`
    #[track_caller]
    pub fn assert_text(&self, text: &str) {
        let found = Self::eventually(|| self.page_text().contains(text));
        assert!(found, "expected to find text {text:?} in {:?}", self.page_text());
    }

    /// `assert_no_text "Hello"`
    #[track_caller]
    pub fn assert_no_text(&self, text: &str) {
        let gone = Self::eventually(|| !self.page_text().contains(text));
        assert!(gone, "expected not to find text {text:?} in {:?}", self.page_text());
    }

    /// `assert_selector "h1"`
    #[track_caller]
    pub fn assert_selector(&self, css: &str) {
        let found = Self::eventually(|| self.visible_count(css, None) > 0);
        assert!(found, "expected to find visible css {css:?}");
    }

    /// `assert_selector "h1", text: "Posts"`
    #[track_caller]
    pub fn assert_selector_with_text(&self, css: &str, text: &str) {
        let found = Self::eventually(|| self.visible_count(css, Some(text)) > 0);
        assert!(found, "expected to find visible css {css:?} with text {text:?}");
    }

    /// `assert_selector "li", count: 2`
    #[track_caller]
    pub fn assert_selector_count(&self, css: &str, n: usize) {
        let matches = Self::eventually(|| self.visible_count(css, None) == n);
        assert!(matches, "expected to find {n} visible css {css:?}, found {}", self.visible_count(css, None));
    }

    /// `assert_no_selector ".error"`
    #[track_caller]
    pub fn assert_no_selector(&self, css: &str) {
        let gone = Self::eventually(|| self.visible_count(css, None) == 0);
        assert!(gone, "expected not to find visible css {css:?}");
    }

    /// `assert_current_path post_path(@post)` (the query string is ignored
    /// unless `path` has one).
    #[track_caller]
    pub fn assert_current_path(&self, path: &str) {
        let with_query = path.contains('?');
        let matches = Self::eventually(|| self.current_path(with_query) == path);
        assert!(matches, "expected the current path to be {path:?}, but was {:?}", self.current_path(true));
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    /// Retries `script` until it returns true. A navigation that destroys the
    /// page mid-script counts as done, so a click is never repeated.
    #[track_caller]
    fn act(&self, script: &str) -> bool {
        Self::eventually(|| match self.page.evaluate(script) {
            Ok(v) => v.as_bool().unwrap_or(false),
            Err(e) if e.contains("context") => true,
            Err(e) => panic!("{e}"),
        })
    }

    /// Runs `body` with `el` bound to the field. `body` may `return false`
    /// to retry.
    #[track_caller]
    fn act_on_field(&self, locator: &str, body: &str) -> bool {
        let q = xpath_literal(locator);
        let field = "(self::input[not(@type='hidden' or @type='submit' or @type='button')] or self::textarea or self::select)";
        let xpath = format!(
            "//*[{field}][@id={q} or @name={q} or @placeholder={q} or @id=//label[normalize-space()={q}]/@for] | //label[normalize-space()={q}]//*[{field}]"
        );
        self.act(&format!("(() => {{ {FIND} const el = find({}); if (!el) return false; {body} return true; }})()", js(&xpath)))
    }

    fn visible_count(&self, css: &str, text: Option<&str>) -> usize {
        let text_check = text.map_or_default(|t| format!(" && el.innerText.includes({})", js(t)));
        let script = format!("[...document.querySelectorAll({})].filter(el => el.getClientRects().length > 0{text_check}).length", js(css));
        match self.page.evaluate(&script) {
            Ok(v) => v.as_u64().unwrap_or(0) as usize,
            Err(e) if e.contains("SyntaxError") => panic!("invalid CSS selector {css:?}: {e}"),
            Err(_) => 0,
        }
    }

    /// Waits for a document without the mark to finish loading.
    fn wait_for_new_page(&self) -> bool {
        Self::eventually(|| self.eval_bool("window.__nailsPage === undefined && document.readyState === 'complete'"))
    }

    fn eval_bool(&self, script: &str) -> bool {
        self.page.evaluate(script).ok().and_then(|v| v.as_bool()).unwrap_or(false)
    }

    fn page_text(&self) -> String {
        self.page.evaluate("document.body ? document.body.innerText : ''").ok().and_then(|v| v.as_str().map(str::to_string)).unwrap_or_default()
    }

    fn current_path(&self, with_query: bool) -> String {
        let script = if with_query { "location.pathname + location.search" } else { "location.pathname" };
        self.page.evaluate(script).ok().and_then(|v| v.as_str().map(str::to_string)).unwrap_or_default()
    }

    fn eventually(mut check: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + WAIT;
        loop {
            if check() {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for SystemTest {
    fn drop(&mut self) {
        if std::thread::panicking() {
            // Test threads are named after the test, like `posts_test::creating_a_post`.
            let name = std::thread::current().name().unwrap_or("system_test").replace("::", "_");
            if let Ok(path) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.take_screenshot(&format!("failures_{name}")))) {
                eprintln!("[Screenshot Image]: {}", path.display());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::xpath_literal;

    #[test]
    fn quotes_xpath_literals() {
        assert_eq!(xpath_literal("New post"), "'New post'");
        assert_eq!(xpath_literal("Don't"), "\"Don't\"");
        assert_eq!(xpath_literal("a'b\"c"), "concat('a', \"'\", 'b\"c')");
    }
}
