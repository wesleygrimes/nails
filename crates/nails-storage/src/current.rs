//! `ActiveStorage::Current`: thread-local `url_options` set per HTTP request
//! by `ActiveStorage::SetCurrent` so `DiskService` can build absolute URLs.

use std::cell::RefCell;

use nails::controller::Request;

/// Equivalent of `ActiveStorage::Current.url_options`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UrlOptions {
    pub protocol: String,
    pub host: String,
    pub port: Option<u16>,
}

impl UrlOptions {
    pub fn new(protocol: impl Into<String>, host: impl Into<String>, port: Option<u16>) -> Self {
        Self { protocol: protocol.into(), host: host.into(), port }
    }

    pub fn from_request(request: &Request) -> Self {
        let protocol = request.protocol().to_string();
        let host = request.host().unwrap_or("localhost").to_string();
        let port = request.port();
        Self { protocol, host, port }
    }

    /// Formats `protocol://host[:port]`, omitting default ports 80/443.
    pub fn base_url(&self) -> String {
        let proto = self.protocol.trim_end_matches("://");
        let default_port = (proto == "http" && self.port == Some(80)) || (proto == "https" && self.port == Some(443));
        match self.port {
            Some(port) if !default_port => format!("{proto}://{}:{port}", self.host),
            _ => format!("{proto}://{}", self.host),
        }
    }
}

thread_local! {
    static URL_OPTIONS: RefCell<Option<UrlOptions>> = const { RefCell::new(None) };
}

/// `ActiveStorage::Current`
pub struct Current;

impl Current {
    pub fn url_options() -> Option<UrlOptions> {
        URL_OPTIONS.with(|cell| cell.borrow().clone())
    }

    pub fn set_url_options(options: Option<UrlOptions>) {
        URL_OPTIONS.with(|cell| *cell.borrow_mut() = options);
    }

    pub fn reset() {
        Self::set_url_options(None);
    }

    /// Runs `f` with `options` installed as `ActiveStorage::Current.url_options`,
    /// restoring the previous value on return or panic.
    pub fn with_url_options<T>(options: UrlOptions, f: impl FnOnce() -> T) -> T {
        struct Restore(Option<UrlOptions>);
        impl Drop for Restore {
            fn drop(&mut self) {
                Current::set_url_options(self.0.take());
            }
        }
        let prev = URL_OPTIONS.with(|cell| cell.replace(Some(options)));
        let _restore = Restore(prev);
        f()
    }
}
