//! Action Mailbox HTTP ingresses (Relay, Postmark, `SendGrid`, Mailgun, Mandrill).
//!
//! Mounted at both `/rails/action_mailbox/*` (Rails parity) and `/nails/action_mailbox/*`.
//! Requests bypass CSRF protection and require the matching [`Ingress`] to be configured.

use std::collections::BTreeMap;
use std::str::FromStr;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use hmac::{Hmac, KeyInit, Mac};
use jiff::SignedDuration;
use sha1::Sha1;
use sha2::Sha256;

use crate::controller::{Request, Response};
use crate::error::{Error, Result};
use crate::session::constant_time_eq;

use super::base::MailboxError;
use super::config;
use super::inbound_email::InboundEmail;

/// A parsed `multipart/form-data` field (shared by ingresses and the dev conductor).
#[derive(Clone, Debug)]
pub(crate) struct MultipartField {
    pub name: String,
    pub filename: Option<String>,
    pub content_type: Option<String>,
    pub body: Vec<u8>,
}

/// Parses an HTTP `multipart/form-data` body preserving raw part bytes verbatim
/// (no UTF-8 decoding or charset transcoding on part payloads).
pub(crate) fn parse_multipart_form(content_type: &str, body: &[u8]) -> Vec<MultipartField> {
    let Some(boundary) = extract_boundary(content_type) else {
        return Vec::new();
    };
    let mut delim = Vec::with_capacity(boundary.len() + 2);
    delim.extend_from_slice(b"--");
    delim.extend_from_slice(boundary.as_bytes());

    let Some(first) = find_bytes(body, &delim) else {
        return Vec::new();
    };
    let mut rest = &body[first + delim.len()..];
    let mut fields = Vec::new();

    loop {
        if rest.starts_with(b"--") {
            break;
        }
        if let Some(after) = rest.strip_prefix(b"\r\n") {
            rest = after;
        } else if let Some(after) = rest.strip_prefix(b"\n") {
            rest = after;
        } else {
            break;
        }

        let Some(next) = find_bytes(rest, &delim) else {
            break;
        };
        let mut part = &rest[..next];
        if let Some(trimmed) = part.strip_suffix(b"\r\n") {
            part = trimmed;
        } else if let Some(trimmed) = part.strip_suffix(b"\n") {
            part = trimmed;
        }
        rest = &rest[next + delim.len()..];

        let Some((header_bytes, field_body)) = split_headers_and_body(part) else {
            continue;
        };
        let headers_str = String::from_utf8_lossy(header_bytes);
        let mut name: Option<String> = None;
        let mut filename: Option<String> = None;
        let mut part_ct: Option<String> = None;

        for line in headers_str.lines() {
            let Some((hname, hval)) = line.split_once(':') else {
                continue;
            };
            let hname = hname.trim();
            let hval = hval.trim();
            if hname.eq_ignore_ascii_case("content-disposition") {
                name = extract_header_param(hval, "name");
                filename = extract_header_param(hval, "filename");
            } else if hname.eq_ignore_ascii_case("content-type") {
                let media = hval.split(';').next().unwrap_or(hval).trim();
                if !media.is_empty() {
                    part_ct = Some(media.to_ascii_lowercase());
                }
            }
        }

        if let Some(name) = name {
            fields.push(MultipartField { name, filename, content_type: part_ct, body: field_body.to_vec() });
        }
    }
    fields
}

fn extract_boundary(content_type: &str) -> Option<String> {
    extract_header_param(content_type, "boundary").filter(|b| !b.is_empty())
}

fn extract_header_param(header: &str, key: &str) -> Option<String> {
    for segment in header.split(';').skip(1) {
        let Some((k, v)) = segment.split_once('=') else {
            continue;
        };
        if !k.trim().eq_ignore_ascii_case(key) {
            continue;
        }
        let v = v.trim();
        if let Some(inner) = v.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
            let mut out = String::with_capacity(inner.len());
            let mut chars = inner.chars();
            while let Some(c) = chars.next() {
                if c == '\\'
                    && let Some(escaped) = chars.next()
                {
                    out.push(escaped);
                } else {
                    out.push(c);
                }
            }
            return Some(out);
        }
        return Some(v.to_string());
    }
    None
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || needle.len() > haystack.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn split_headers_and_body(part: &[u8]) -> Option<(&[u8], &[u8])> {
    let crlf = find_bytes(part, b"\r\n\r\n");
    let lf = find_bytes(part, b"\n\n");
    match (crlf, lf) {
        (Some(c), Some(l)) if l < c => Some((&part[..l], &part[l + 2..])),
        (Some(c), _) => Some((&part[..c], &part[c + 4..])),
        (None, Some(l)) => Some((&part[..l], &part[l + 2..])),
        (None, None) => None,
    }
}

fn decode_form_component(raw: &[u8]) -> Vec<u8> {
    let replaced: Vec<u8> = raw.iter().map(|&b| if b == b'+' { b' ' } else { b }).collect();
    percent_encoding::percent_decode(&replaced).collect()
}

/// Configured inbound email ingress (`config.action_mailbox.ingress`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ingress {
    Relay,
    Postmark,
    Sendgrid,
    Mailgun,
    Mandrill,
}

impl Ingress {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Relay => "relay",
            Self::Postmark => "postmark",
            Self::Sendgrid => "sendgrid",
            Self::Mailgun => "mailgun",
            Self::Mandrill => "mandrill",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "relay" => Some(Self::Relay),
            "postmark" => Some(Self::Postmark),
            "sendgrid" => Some(Self::Sendgrid),
            "mailgun" => Some(Self::Mailgun),
            "mandrill" => Some(Self::Mandrill),
            _ => None,
        }
    }
}

impl FromStr for Ingress {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s).ok_or_else(|| Error::Mailbox(MailboxError::Other(format!("unknown Action Mailbox ingress {s:?}"))))
    }
}

/// Dispatches an Action Mailbox ingress HTTP request if the path matches any
/// `/rails/action_mailbox/*` or `/nails/action_mailbox/*` route.
pub(crate) fn handle_ingress(request: &Request, body: &[u8]) -> Option<Response> {
    let sub = request.path.strip_prefix("/rails/action_mailbox").or_else(|| request.path.strip_prefix("/nails/action_mailbox"))?;
    let ingress = match (request.method.as_str(), sub) {
        ("POST", "/relay/inbound_emails") => Ingress::Relay,
        ("POST", "/postmark/inbound_emails") => Ingress::Postmark,
        ("POST", "/sendgrid/inbound_emails") => Ingress::Sendgrid,
        ("POST", "/mailgun/inbound_emails/mime") => Ingress::Mailgun,
        ("GET" | "HEAD" | "POST", "/mandrill/inbound_emails") => Ingress::Mandrill,
        _ => return None,
    };

    // `before_action :ensure_configured` must run BEFORE any ingress handler executes.
    let configured = config().ingress.or_else(|| std::env::var("NAILS_ACTION_MAILBOX_INGRESS").ok().and_then(|v| Ingress::parse(&v)));
    if configured != Some(ingress) {
        return Some(head(404));
    }

    let resp = match (ingress, request.method.as_str()) {
        (Ingress::Relay, _) => handle_relay(request, body),
        (Ingress::Postmark, _) => handle_postmark(request, body),
        (Ingress::Sendgrid, _) => handle_sendgrid(request, body),
        (Ingress::Mailgun, _) => handle_mailgun(request, body),
        (Ingress::Mandrill, "GET" | "HEAD") => Ok(head(200)),
        (Ingress::Mandrill, _) => handle_mandrill(request, body),
    };

    Some(match resp {
        Ok(response) => response,
        Err(err) => {
            crate::log(format!("ActionMailbox ingress error ({}): {err}", err.class_name()));
            Response::text(500, format!("{}: {err}", err.class_name()))
        }
    })
}

fn head(status: u16) -> Response {
    Response { status, headers: Vec::new(), body: Vec::new() }
}

fn unauthorized() -> Response {
    Response::text(401, "HTTP Basic: Access denied.\n").header("www-authenticate", "Basic realm=\"Action Mailbox\"")
}

fn resolve_secret(configured: Option<String>, cred_key: &str, env_vars: &[&str]) -> Option<String> {
    configured
        .filter(|s| !s.is_empty())
        .or_else(|| crate::credentials().get(cred_key).filter(|s| !s.is_empty()))
        .or_else(|| env_vars.iter().find_map(|v| std::env::var(v).ok().filter(|s| !s.is_empty())))
}

fn authenticate_by_password(request: &Request) -> Result<Option<Response>> {
    let expected =
        resolve_secret(config().ingress_password, "action_mailbox.ingress_password", &["NAILS_INBOUND_EMAIL_PASSWORD", "RAILS_INBOUND_EMAIL_PASSWORD"])
            .ok_or_else(|| Error::Mailbox(MailboxError::MissingCredentials("Missing required ingress credentials".into())))?;

    let ok = request
        .header("authorization")
        .and_then(|a| a.strip_prefix("Basic ").or_else(|| a.strip_prefix("basic ")))
        .and_then(|enc| B64.decode(enc.trim()).ok())
        .and_then(|raw| String::from_utf8(raw).ok())
        .and_then(|pair| pair.split_once(':').map(|(u, p)| (u.to_string(), p.to_string())))
        .is_some_and(|(u, p)| constant_time_eq(u.as_bytes(), b"actionmailbox") && constant_time_eq(p.as_bytes(), expected.as_bytes()));
    Ok((!ok).then(unauthorized))
}

fn prepend_original_to(recipients: &[&[u8]], raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(raw.len() + recipients.len() * 32);
    for r in recipients {
        out.extend_from_slice(b"X-Original-To: ");
        out.extend_from_slice(r);
        out.push(b'\n');
    }
    out.extend_from_slice(raw);
    out
}

fn extract_post_params(request: &Request, body: &[u8]) -> BTreeMap<String, Vec<u8>> {
    let ct = request.header("content-type").unwrap_or("");
    let lower = ct.to_ascii_lowercase();
    let mut map = BTreeMap::new();
    if lower.starts_with("multipart/form-data") {
        for field in parse_multipart_form(ct, body) {
            map.insert(field.name, field.body);
        }
    } else if lower.starts_with("application/json") {
        if let Ok(serde_json::Value::Object(obj)) = serde_json::from_slice::<serde_json::Value>(body) {
            for (k, v) in obj {
                let bytes = v.as_str().map_or_else(|| v.to_string().into_bytes(), |s| s.as_bytes().to_vec());
                map.insert(k, bytes);
            }
        }
    } else {
        for pair in body.split(|&b| b == b'&').filter(|p| !p.is_empty()) {
            let (raw_k, raw_v) = pair.iter().position(|&b| b == b'=').map_or((pair, &[][..]), |i| (&pair[..i], &pair[i + 1..]));
            let key = String::from_utf8_lossy(&decode_form_component(raw_k)).into_owned();
            map.insert(key, decode_form_component(raw_v));
        }
    }
    map
}

fn handle_relay(request: &Request, body: &[u8]) -> Result<Response> {
    if let Some(resp) = authenticate_by_password(request)? {
        return Ok(resp);
    }
    let media = request.header("content-type").unwrap_or("").split(';').next().unwrap_or("").trim();
    if !media.eq_ignore_ascii_case("message/rfc822") {
        return Ok(head(415));
    }
    if body.is_empty() {
        return Ok(head(422));
    }
    let _ = InboundEmail::create_and_extract_message_id(body)?;
    Ok(head(204))
}

fn handle_postmark(request: &Request, body: &[u8]) -> Result<Response> {
    if let Some(resp) = authenticate_by_password(request)? {
        return Ok(resp);
    }
    let Ok(serde_json::Value::Object(map)) = serde_json::from_slice::<serde_json::Value>(body) else {
        return Ok(head(422));
    };
    let Some(raw_email) = map.get("RawEmail").and_then(serde_json::Value::as_str) else {
        return Ok(head(422));
    };
    let orig = match map.get("OriginalRecipient") {
        Some(v) => match v.as_str() {
            Some(s) => vec![s.as_bytes()],
            None => return Ok(head(422)),
        },
        None => Vec::new(),
    };
    let _ = InboundEmail::create_and_extract_message_id(prepend_original_to(&orig, raw_email.as_bytes()))?;
    Ok(head(204))
}

fn handle_sendgrid(request: &Request, body: &[u8]) -> Result<Response> {
    if let Some(resp) = authenticate_by_password(request)? {
        return Ok(resp);
    }
    let ct = request.header("content-type").unwrap_or("");
    if ct.to_ascii_lowercase().starts_with("application/json")
        && let Ok(serde_json::Value::Object(obj)) = serde_json::from_slice::<serde_json::Value>(body)
        && obj.get("email").is_some_and(|v| !v.is_string())
    {
        return Ok(head(422));
    }
    let params = extract_post_params(request, body);
    let Some(raw_email) = params.get("email").filter(|b| !b.is_empty()) else {
        return Ok(head(422));
    };
    let mut origs: Vec<String> = Vec::new();
    if let Some(env_bytes) = params.get("envelope") {
        let Ok(serde_json::Value::Object(env)) = serde_json::from_slice::<serde_json::Value>(env_bytes) else {
            return Ok(head(422));
        };
        let Some(serde_json::Value::Array(to_list)) = env.get("to") else {
            return Ok(head(422));
        };
        for item in to_list.iter().rev() {
            let Some(s) = item.as_str() else { return Ok(head(422)) };
            origs.push(s.to_string());
        }
    }
    let orig_slices: Vec<&[u8]> = origs.iter().map(String::as_bytes).collect();
    let _ = InboundEmail::create_and_extract_message_id(prepend_original_to(&orig_slices, raw_email))?;
    Ok(head(204))
}

fn handle_mailgun(request: &Request, body: &[u8]) -> Result<Response> {
    let key = resolve_secret(config().mailgun_signing_key, "action_mailbox.mailgun_signing_key", &["MAILGUN_INGRESS_SIGNING_KEY"]).ok_or_else(|| {
        Error::Mailbox(MailboxError::MissingCredentials(
            "Missing required Mailgun Signing key. Set action_mailbox.mailgun_signing_key in credentials or MAILGUN_INGRESS_SIGNING_KEY.".into(),
        ))
    })?;

    let ct = request.header("content-type").unwrap_or("");
    let json_obj = ct
        .to_ascii_lowercase()
        .starts_with("application/json")
        .then(|| serde_json::from_slice::<serde_json::Value>(body).ok().and_then(|v| v.as_object().cloned()))
        .flatten();

    let params = extract_post_params(request, body);
    let (Some(ts), Some(tok), Some(sig)) = (params.get("timestamp"), params.get("token"), params.get("signature")) else {
        return Ok(head(422));
    };
    if !mailgun_authenticated(&key, &String::from_utf8_lossy(ts), &String::from_utf8_lossy(tok), &String::from_utf8_lossy(sig)) {
        return Ok(head(401));
    }
    if let Some(obj) = &json_obj
        && (obj.get("body-mime").is_some_and(|v| !v.is_string()) || obj.get("recipient").is_some_and(|v| !v.is_string()))
    {
        return Ok(head(422));
    }
    let Some(raw_email) = params.get("body-mime").filter(|b| !b.is_empty()) else {
        return Ok(head(422));
    };
    let orig: Vec<&[u8]> = params.get("recipient").map(Vec::as_slice).into_iter().collect();
    let _ = InboundEmail::create_and_extract_message_id(prepend_original_to(&orig, raw_email))?;
    Ok(head(204))
}

/// Validates a Mailgun webhook HMAC-SHA256 signature and ±2-minute timestamp window.
pub(crate) fn mailgun_authenticated(key: &str, timestamp: &str, token: &str, signature: &str) -> bool {
    let Ok(ts_secs) = timestamp.trim().parse::<i64>() else {
        return false;
    };
    let Ok(now_ts) = jiff::tz::Offset::UTC.to_timestamp(crate::now()) else {
        return false;
    };
    let drift = SignedDuration::from_secs(120);
    if ts_secs < (now_ts - drift).as_second() || ts_secs > (now_ts + drift).as_second() {
        return false;
    }
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(key.as_bytes()) else {
        return false;
    };
    mac.update(timestamp.as_bytes());
    mac.update(token.as_bytes());
    constant_time_eq(signature.as_bytes(), hex::encode(mac.finalize().into_bytes()).as_bytes())
}

fn handle_mandrill(request: &Request, body: &[u8]) -> Result<Response> {
    let key = resolve_secret(config().mandrill_api_key, "action_mailbox.mandrill_api_key", &["MANDRILL_INGRESS_API_KEY"]).ok_or_else(|| {
        Error::Mailbox(MailboxError::MissingCredentials(
            "Missing required Mandrill API key. Set action_mailbox.mandrill_api_key in credentials or MANDRILL_INGRESS_API_KEY.".into(),
        ))
    })?;

    let post_params = extract_post_params(request, body);
    let given_sig = request.header("x-mandrill-signature").unwrap_or("");
    if given_sig.is_empty() || !mandrill_authenticated(request, &post_params, &key, given_sig) {
        return Ok(head(401));
    }

    let Some(events_bytes) = post_params.get("mandrill_events") else {
        return Ok(head(422));
    };
    let Ok(serde_json::Value::Array(events)) = serde_json::from_slice::<serde_json::Value>(events_bytes) else {
        return Ok(head(422));
    };

    let mut raw_emails = Vec::new();
    for event in &events {
        let Some(obj) = event.as_object() else { return Ok(head(422)) };
        if obj.get("event").and_then(serde_json::Value::as_str) != Some("inbound") {
            continue;
        }
        let Some(raw_msg) = obj.get("msg").and_then(|m| m.get("raw_msg")).and_then(serde_json::Value::as_str) else {
            return Ok(head(422));
        };
        raw_emails.push(raw_msg);
    }

    for raw_email in raw_emails {
        let _ = InboundEmail::create_and_extract_message_id(raw_email.as_bytes())?;
    }
    Ok(head(200))
}

fn mandrill_authenticated(request: &Request, post_params: &BTreeMap<String, Vec<u8>>, key: &str, given_signature: &str) -> bool {
    let query = if request.query_string.is_empty() { String::new() } else { format!("?{}", request.query_string) };
    let mut payload = format!("{}{}{query}", request.base_url(), request.path).into_bytes();
    for (k, v) in post_params {
        payload.extend_from_slice(k.as_bytes());
        payload.extend_from_slice(v);
    }
    let Ok(mut mac) = Hmac::<Sha1>::new_from_slice(key.as_bytes()) else {
        return false;
    };
    mac.update(&payload);
    constant_time_eq(given_signature.as_bytes(), B64.encode(mac.finalize().into_bytes()).as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: ActionMailbox::Ingresses::Mailgun::InboundEmailsController::Authenticator
    // https://api.rubyonrails.org/v8.1.0/classes/ActionMailbox/Ingresses/Mailgun/InboundEmailsController.html
    #[test]
    fn mailgun_authenticator_checks_hmac_and_two_minute_window() {
        let key = "test-mailgun-key";
        let now_secs = jiff::tz::Offset::UTC.to_timestamp(crate::now()).unwrap().as_second();
        let token = "random-50-char-token";
        let sign = |ts: i64| {
            let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).unwrap();
            mac.update(ts.to_string().as_bytes());
            mac.update(token.as_bytes());
            hex::encode(mac.finalize().into_bytes())
        };
        assert!(mailgun_authenticated(key, &now_secs.to_string(), token, &sign(now_secs)));
        assert!(!mailgun_authenticated(key, &now_secs.to_string(), token, "bad-sig"));
        assert!(!mailgun_authenticated(key, &(now_secs - 180).to_string(), token, &sign(now_secs - 180)));
        assert!(!mailgun_authenticated(key, &(now_secs + 180).to_string(), token, &sign(now_secs + 180)));
    }
}
