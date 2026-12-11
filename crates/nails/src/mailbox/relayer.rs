//! `ActionMailbox::Relayer` and Exim / Postfix / Qmail CLI ingress tasks.

use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Result of relaying an email to an Action Mailbox Relay ingress (`ActionMailbox::Relayer::Result`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelayerResult {
    pub status_code: String,
    pub message: String,
}

impl RelayerResult {
    pub fn new(status_code: impl Into<String>, message: impl Into<String>) -> Self {
        Self { status_code: status_code.into(), message: message.into() }
    }

    pub fn is_success(&self) -> bool {
        !self.is_failure()
    }

    pub fn is_failure(&self) -> bool {
        self.is_transient_failure() || self.is_permanent_failure()
    }

    pub fn is_transient_failure(&self) -> bool {
        self.status_code.starts_with("4.")
    }

    pub fn is_permanent_failure(&self) -> bool {
        self.status_code.starts_with("5.")
    }
}

/// `ActionMailbox::Relayer`: POSTs raw `message/rfc822` email source over HTTP/HTTPS
/// to the Relay ingress using HTTP Basic authentication.
#[derive(Clone, Debug)]
pub struct Relayer {
    pub url: String,
    pub username: String,
    pub password: String,
    pub open_timeout: Duration,
    pub read_timeout: Duration,
}

impl Relayer {
    pub const CONTENT_TYPE: &'static str = "message/rfc822";

    pub fn new(url: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            username: "actionmailbox".into(),
            password: password.into(),
            open_timeout: Duration::from_secs(1),
            read_timeout: Duration::from_secs(10),
        }
    }

    pub fn username(mut self, username: impl Into<String>) -> Self {
        self.username = username.into();
        self
    }

    pub fn open_timeout(mut self, timeout: Duration) -> Self {
        self.open_timeout = timeout;
        self
    }

    pub fn read_timeout(mut self, timeout: Duration) -> Self {
        self.read_timeout = timeout;
        self
    }

    pub fn user_agent() -> String {
        format!("Action Mailbox relayer v{}", crate::VERSION)
    }

    /// Relays `source` synchronously to the configured URL, mapping HTTP and transport
    /// outcomes to Rails' SMTP enhanced status codes (`2.0.0`, `4.7.0`, `4.4.2`, `4.0.0`).
    pub fn relay(&self, source: impl AsRef<[u8]>) -> RelayerResult {
        let source = source.as_ref().to_vec();
        let relayer = self.clone();
        let run = move || {
            let Ok(rt) = tokio::runtime::Builder::new_current_thread().enable_all().build() else {
                return RelayerResult::new("4.0.0", "Error relaying to ingress: failed to build async runtime");
            };
            rt.block_on(relayer.post(&source))
        };
        // If already inside a Tokio runtime (e.g. async test), run on a dedicated OS thread.
        if tokio::runtime::Handle::try_current().is_ok() {
            std::thread::spawn(run).join().unwrap_or_else(|_| RelayerResult::new("4.0.0", "Error relaying to ingress: worker thread panicked"))
        } else {
            run()
        }
    }

    async fn post(&self, source: &[u8]) -> RelayerResult {
        let parsed = match parse_url(&self.url) {
            Ok(p) => p,
            Err(e) => return RelayerResult::new("4.0.0", format!("Error relaying to ingress: {e}")),
        };
        let auth = B64.encode(format!("{}:{}", self.username, self.password));
        let host_header = match (parsed.https, parsed.port) {
            (false, 80) | (true, 443) => parsed.host.clone(),
            _ => format!("{}:{}", parsed.host, parsed.port),
        };
        let mut req = format!(
            "POST {} HTTP/1.1\r\nHost: {host_header}\r\nContent-Type: {}\r\nUser-Agent: {}\r\nAuthorization: Basic {auth}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            parsed.path_and_query,
            Self::CONTENT_TYPE,
            Self::user_agent(),
            source.len()
        )
        .into_bytes();
        req.extend_from_slice(source);

        let addr = format!("{}:{}", parsed.host, parsed.port);
        let stream = match tokio::time::timeout(self.open_timeout, TcpStream::connect(&addr)).await {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => return RelayerResult::new("4.4.2", format!("Network error relaying to ingress: {e}")),
            Err(_) => return RelayerResult::new("4.4.2", "Timed out relaying to ingress"),
        };

        let response_bytes = if parsed.https {
            match send_https(stream, &parsed.host, &req, self.open_timeout, self.read_timeout).await {
                Ok(b) => b,
                Err(res) => return res,
            }
        } else {
            match send_plain(stream, &req, self.read_timeout).await {
                Ok(b) => b,
                Err(res) => return res,
            }
        };

        let Some(code) = parse_http_status(&response_bytes) else {
            return RelayerResult::new("4.0.0", "Error relaying to ingress: invalid HTTP response");
        };
        match code {
            200..=299 => RelayerResult::new("2.0.0", "Successfully relayed message to ingress"),
            401 => RelayerResult::new("4.7.0", "Invalid credentials for ingress"),
            other => RelayerResult::new("4.0.0", format!("HTTP {other}")),
        }
    }
}

async fn send_plain(mut stream: TcpStream, req: &[u8], read_timeout: Duration) -> std::result::Result<Vec<u8>, RelayerResult> {
    if let Err(e) = stream.write_all(req).await {
        return Err(RelayerResult::new("4.4.2", format!("Network error relaying to ingress: {e}")));
    }
    let mut buf = Vec::new();
    match tokio::time::timeout(read_timeout, stream.read_to_end(&mut buf)).await {
        Ok(Ok(_)) => Ok(buf),
        Ok(Err(e)) => Err(RelayerResult::new("4.4.2", format!("Network error relaying to ingress: {e}"))),
        Err(_) => Err(RelayerResult::new("4.4.2", "Timed out relaying to ingress")),
    }
}

async fn send_https(stream: TcpStream, host: &str, req: &[u8], open_timeout: Duration, read_timeout: Duration) -> std::result::Result<Vec<u8>, RelayerResult> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let config = rustls::ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
    let server_name = rustls::pki_types::ServerName::try_from(host.to_string())
        .map_err(|e| RelayerResult::new("4.0.0", format!("Error relaying to ingress: invalid TLS host {host:?}: {e}")))?;

    let mut tls = match tokio::time::timeout(open_timeout, connector.connect(server_name, stream)).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => return Err(RelayerResult::new("4.4.2", format!("Network error relaying to ingress: {e}"))),
        Err(_) => return Err(RelayerResult::new("4.4.2", "Timed out relaying to ingress")),
    };
    if let Err(e) = tls.write_all(req).await {
        return Err(RelayerResult::new("4.4.2", format!("Network error relaying to ingress: {e}")));
    }
    let mut buf = Vec::new();
    match tokio::time::timeout(read_timeout, tls.read_to_end(&mut buf)).await {
        Ok(Ok(_)) => Ok(buf),
        Ok(Err(e)) => Err(RelayerResult::new("4.4.2", format!("Network error relaying to ingress: {e}"))),
        Err(_) => Err(RelayerResult::new("4.4.2", "Timed out relaying to ingress")),
    }
}

struct ParsedUrl {
    https: bool,
    host: String,
    port: u16,
    path_and_query: String,
}

fn parse_url(url: &str) -> std::result::Result<ParsedUrl, String> {
    let (https, rest) = if let Some(r) = url.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = url.strip_prefix("http://") {
        (false, r)
    } else {
        return Err(format!("unsupported URL scheme in {url:?}"));
    };
    let (authority, path_and_query) = match rest.find('/') {
        Some(i) => (&rest[..i], rest[i..].to_string()),
        None => (rest, "/".to_string()),
    };
    if authority.is_empty() {
        return Err(format!("missing host in {url:?}"));
    }
    let default_port = if https { 443 } else { 80 };
    let (host, port) = if let Some(bracket_end) = authority.rfind(']') {
        let host = authority[..=bracket_end].trim_matches(['[', ']']).to_string();
        let port =
            authority[bracket_end + 1..].strip_prefix(':').map_or(Ok(default_port), |p| p.parse::<u16>().map_err(|_| format!("invalid port in {url:?}")))?;
        (host, port)
    } else if let Some((h, p)) = authority.rsplit_once(':') {
        let port = p.parse::<u16>().map_err(|_| format!("invalid port in {url:?}"))?;
        (h.to_string(), port)
    } else {
        (authority.to_string(), default_port)
    };
    Ok(ParsedUrl { https, host, port, path_and_query })
}

fn parse_http_status(bytes: &[u8]) -> Option<u16> {
    let first_line_end = bytes.windows(2).position(|w| w == b"\r\n").unwrap_or(bytes.len());
    let line = std::str::from_utf8(&bytes[..first_line_end]).ok()?;
    let mut parts = line.split_whitespace();
    let _version = parts.next()?;
    parts.next()?.parse().ok()
}

/// Runs `action_mailbox:ingress:exim|postfix|qmail` matching `actionmailbox/lib/tasks/ingress.rake`.
/// Returns `(output_message, exit_code)`.
pub fn run_ingress_command(subcommand: &str, url: Option<&str>, password: Option<&str>, source: &[u8]) -> (String, i32) {
    let url = url.map(str::trim).filter(|s| !s.is_empty());
    let password = password.map(str::trim).filter(|s| !s.is_empty());

    match subcommand {
        "action_mailbox:ingress:exim" => {
            let (Some(url), Some(password)) = (url, password) else {
                return ("URL and INGRESS_PASSWORD are required".into(), 64); // EX_USAGE
            };
            let result = Relayer::new(url, password).relay(source);
            let code = if result.is_success() {
                0
            } else if result.is_transient_failure() {
                75 // EX_TEMPFAIL
            } else {
                69 // EX_UNAVAILABLE
            };
            (result.message, code)
        }
        "action_mailbox:ingress:postfix" => {
            let (Some(url), Some(password)) = (url, password) else {
                return ("4.3.5 URL and INGRESS_PASSWORD are required".into(), 1);
            };
            let result = Relayer::new(url, password).relay(source);
            let code = i32::from(!result.is_success());
            (format!("{} {}", result.status_code, result.message), code)
        }
        "action_mailbox:ingress:qmail" => {
            let (Some(url), Some(password)) = (url, password) else {
                return ("URL and INGRESS_PASSWORD are required".into(), 111);
            };
            let result = Relayer::new(url, password).relay(source);
            let code = if result.is_success() {
                0
            } else if result.is_transient_failure() {
                111
            } else {
                100
            };
            (result.message, code)
        }
        other => (format!("Unknown Action Mailbox ingress task {other:?}"), 1),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: ActionMailbox::Relayer::Result
    // https://api.rubyonrails.org/v8.1.0/classes/ActionMailbox/Relayer.html
    #[test]
    fn relayer_result_classifies_smtp_status_codes() {
        let ok = RelayerResult::new("2.0.0", "ok");
        assert!(ok.is_success() && !ok.is_failure());
        let transient = RelayerResult::new("4.7.0", "unauth");
        assert!(transient.is_failure() && transient.is_transient_failure() && !transient.is_permanent_failure());
        let permanent = RelayerResult::new("5.1.1", "no user");
        assert!(permanent.is_failure() && permanent.is_permanent_failure() && !permanent.is_transient_failure());
    }

    // Rails: actionmailbox/lib/tasks/ingress.rake
    #[test]
    fn ingress_tasks_report_missing_env_with_mta_exit_codes() {
        assert_eq!(run_ingress_command("action_mailbox:ingress:exim", None, None, b""), ("URL and INGRESS_PASSWORD are required".into(), 64));
        assert_eq!(run_ingress_command("action_mailbox:ingress:postfix", None, None, b""), ("4.3.5 URL and INGRESS_PASSWORD are required".into(), 1));
        assert_eq!(run_ingress_command("action_mailbox:ingress:qmail", None, None, b""), ("URL and INGRESS_PASSWORD are required".into(), 111));
    }
}
