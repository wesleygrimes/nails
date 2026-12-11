//! `ActionMailbox::Relayer` and Exim / Postfix / Qmail CLI ingress tasks.

use std::fmt;
use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;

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
#[derive(Clone)]
pub struct Relayer {
    pub url: String,
    pub username: String,
    pub password: String,
    pub open_timeout: Duration,
    pub read_timeout: Duration,
}

impl fmt::Debug for Relayer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Relayer")
            .field("url", &self.url)
            .field("username", &self.username)
            .field("password", &"[REDACTED]")
            .field("open_timeout", &self.open_timeout)
            .field("read_timeout", &self.read_timeout)
            .finish()
    }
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
        let source = source.as_ref();
        let (https, host, port, path_and_query) = match parse_url(&self.url) {
            Ok(p) => p,
            Err(e) => return RelayerResult::new("4.0.0", format!("Error relaying to ingress: {e}")),
        };
        let auth = B64.encode(format!("{}:{}", self.username, self.password));
        let host_header = match (https, port) {
            (false, 80) | (true, 443) => host.clone(),
            _ => format!("{host}:{port}"),
        };
        let mut req = format!(
            "POST {path_and_query} HTTP/1.1\r\nHost: {host_header}\r\nContent-Type: {}\r\nUser-Agent: {}\r\nAuthorization: Basic {auth}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            Self::CONTENT_TYPE,
            Self::user_agent(),
            source.len()
        )
        .into_bytes();
        req.extend_from_slice(source);

        let Ok(mut addrs) = (host.as_str(), port).to_socket_addrs() else {
            return RelayerResult::new("4.4.2", format!("Network error relaying to ingress: failed to resolve {host}:{port}"));
        };
        let Some(sock_addr) = addrs.next() else {
            return RelayerResult::new("4.4.2", format!("Network error relaying to ingress: no address for {host}:{port}"));
        };
        let mut stream = match TcpStream::connect_timeout(&sock_addr, self.open_timeout) {
            Ok(s) => s,
            Err(e) => return io_err(e),
        };
        let _ = stream.set_read_timeout(Some(self.read_timeout));
        let _ = stream.set_write_timeout(Some(self.read_timeout));

        let response = if https {
            let roots = rustls::RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() };
            let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            let Ok(builder) = rustls::ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions() else {
                return RelayerResult::new("4.0.0", "Error relaying to ingress: TLS initialization failed");
            };
            let config = Arc::new(builder.with_root_certificates(roots).with_no_client_auth());
            let Ok(server_name) = rustls::pki_types::ServerName::try_from(host.clone()) else {
                return RelayerResult::new("4.0.0", format!("Error relaying to ingress: invalid TLS host {host:?}"));
            };
            let Ok(conn) = rustls::ClientConnection::new(config, server_name) else {
                return RelayerResult::new("4.0.0", "Error relaying to ingress: TLS initialization failed");
            };
            exchange(&mut rustls::StreamOwned::new(conn, stream), &req)
        } else {
            exchange(&mut stream, &req)
        };

        let bytes = match response {
            Ok(b) => b,
            Err(e) => return io_err(e),
        };
        let line_end = bytes.windows(2).position(|w| w == b"\r\n").unwrap_or(bytes.len());
        let code = std::str::from_utf8(&bytes[..line_end]).ok().and_then(|l| l.split_whitespace().nth(1)).and_then(|s| s.parse::<u16>().ok());
        match code {
            Some(200..=299) => RelayerResult::new("2.0.0", "Successfully relayed message to ingress"),
            Some(401) => RelayerResult::new("4.7.0", "Invalid credentials for ingress"),
            Some(other) => RelayerResult::new("4.0.0", format!("HTTP {other}")),
            None => RelayerResult::new("4.0.0", "Error relaying to ingress: invalid HTTP response"),
        }
    }
}

fn exchange(stream: &mut (impl Read + Write), req: &[u8]) -> io::Result<Vec<u8>> {
    stream.write_all(req)?;
    let mut buf = Vec::new();
    match stream.read_to_end(&mut buf) {
        Ok(_) => Ok(buf),
        // TLS peers/proxies often close without `close_notify` (`UnexpectedEof`) after sending
        // the complete HTTP response; accept it if we already received a status line.
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof && buf.windows(2).any(|w| w == b"\r\n") => Ok(buf),
        Err(e) => Err(e),
    }
}

fn io_err(e: io::Error) -> RelayerResult {
    if matches!(e.kind(), io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock) {
        RelayerResult::new("4.4.2", "Timed out relaying to ingress")
    } else {
        RelayerResult::new("4.4.2", format!("Network error relaying to ingress: {e}"))
    }
}

fn parse_url(url: &str) -> std::result::Result<(bool, String, u16, String), String> {
    if url.contains(['\r', '\n']) {
        return Err(format!("invalid newline in URL {url:?}"));
    }
    let (https, rest) = url
        .strip_prefix("https://")
        .map(|r| (true, r))
        .or_else(|| url.strip_prefix("http://").map(|r| (false, r)))
        .ok_or_else(|| format!("unsupported URL scheme in {url:?}"))?;
    let (authority, path_and_query) = rest.find('/').map_or((rest, "/".to_string()), |i| (&rest[..i], rest[i..].to_string()));
    if authority.is_empty() {
        return Err(format!("missing host in {url:?}"));
    }
    let default_port = if https { 443 } else { 80 };
    let (host, port) = if let Some(rest_v6) = authority.strip_prefix('[') {
        let Some((addr, suffix)) = rest_v6.split_once(']') else {
            return Err(format!("unclosed IPv6 literal in {url:?}"));
        };
        let port = if suffix.is_empty() {
            default_port
        } else if let Some(p) = suffix.strip_prefix(':') {
            p.parse().map_err(|_| format!("invalid port in {url:?}"))?
        } else {
            return Err(format!("invalid IPv6 host suffix in {url:?}"));
        };
        (addr.to_string(), port)
    } else if let Some((h, p)) = authority.rsplit_once(':') {
        (h.to_string(), p.parse().map_err(|_| format!("invalid port in {url:?}"))?)
    } else {
        (authority.to_string(), default_port)
    };
    Ok((https, host, port, path_and_query))
}

/// Runs `action_mailbox:ingress:exim|postfix|qmail` matching `actionmailbox/lib/tasks/ingress.rake`.
/// Returns `(output_message, exit_code)`.
pub fn run_ingress_command(subcommand: &str, url: Option<&str>, password: Option<&str>, source: &[u8]) -> (String, i32) {
    let url = url.map(str::trim).filter(|s| !s.is_empty());
    let password = password.map(str::trim).filter(|s| !s.is_empty());
    let Some((url, password)) = url.zip(password) else {
        return match subcommand {
            "action_mailbox:ingress:exim" => ("URL and INGRESS_PASSWORD are required".into(), 64),
            "action_mailbox:ingress:postfix" => ("4.3.5 URL and INGRESS_PASSWORD are required".into(), 1),
            "action_mailbox:ingress:qmail" => ("URL and INGRESS_PASSWORD are required".into(), 111),
            other => (format!("Unknown Action Mailbox ingress task {other:?}"), 1),
        };
    };
    let result = Relayer::new(url, password).relay(source);
    match subcommand {
        "action_mailbox:ingress:exim" => (
            result.message.clone(),
            if result.is_success() {
                0
            } else if result.is_transient_failure() {
                75
            } else {
                69
            },
        ),
        "action_mailbox:ingress:postfix" => (format!("{} {}", result.status_code, result.message), i32::from(!result.is_success())),
        "action_mailbox:ingress:qmail" => (
            result.message.clone(),
            if result.is_success() {
                0
            } else if result.is_transient_failure() {
                111
            } else {
                100
            },
        ),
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

    #[test]
    fn relayer_redacts_password_in_debug_and_validates_urls() {
        let relayer = Relayer::new("https://example.com/relay", "super-secret-pw");
        let debug = format!("{relayer:?}");
        assert!(!debug.contains("super-secret-pw"), "{debug}");
        assert!(debug.contains("[REDACTED]"), "{debug}");

        assert_eq!(parse_url("http://[::1]:3000/relay").unwrap(), (false, "::1".into(), 3000, "/relay".into()));
        assert_eq!(parse_url("https://[::1]/relay").unwrap(), (true, "::1".into(), 443, "/relay".into()));
        assert!(parse_url("http://[::1]junk/relay").is_err());
        assert!(parse_url("http://example.com/relay\r\nX-Injected: 1").is_err());
    }

    #[test]
    fn exchange_preserves_status_line_on_unclean_tls_eof() {
        struct UncleanEofStream {
            response: &'static [u8],
            sent: bool,
        }
        impl Write for UncleanEofStream {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        impl Read for UncleanEofStream {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                if self.sent {
                    Err(io::Error::new(io::ErrorKind::UnexpectedEof, "peer closed without close_notify"))
                } else {
                    self.sent = true;
                    let n = self.response.len().min(buf.len());
                    buf[..n].copy_from_slice(&self.response[..n]);
                    Ok(n)
                }
            }
        }

        let mut ok_stream = UncleanEofStream { response: b"HTTP/1.1 204 No Content\r\n\r\n", sent: false };
        let bytes = exchange(&mut ok_stream, b"POST / HTTP/1.1\r\n\r\n").unwrap();
        assert!(bytes.starts_with(b"HTTP/1.1 204"));

        let mut empty_stream = UncleanEofStream { response: b"", sent: true };
        assert!(exchange(&mut empty_stream, b"POST / HTTP/1.1\r\n\r\n").is_err());
    }
}
