//! Action Mailbox ingress endpoints for Relay, Postmark, `SendGrid`, Mailgun, and Mandrill.
//!
//! Mounted at both `/rails/action_mailbox/*` (exact Rails paths) and `/nails/action_mailbox/*`.
//! Forgery protection (CSRF) is skipped for all ingress endpoints, matching `ActionMailbox::BaseController`.

use std::collections::BTreeMap;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use hmac::{Hmac, KeyInit, Mac};
use jiff::SignedDuration;
use sha1::Sha1;
use sha2::Sha256;

use crate::controller::{Request, Response};
use crate::error::{Error, Result};
use crate::mailbox::base::MailboxError;
use crate::mailbox::config_snapshot;
use crate::mailbox::inbound_email::InboundEmail;

/// Supported Action Mailbox ingress providers (`config.action_mailbox.ingress`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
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

/// A parsed `multipart/form-data` upload field (used by ingresses and the dev conductor).
#[derive(Clone, Debug)]
pub(crate) struct MultipartField {
    pub(crate) name: String,
    pub(crate) filename: Option<String>,
    #[allow(dead_code)]
    pub(crate) content_type: Option<String>,
    pub(crate) data: Vec<u8>,
}

/// Parses an HTTP `multipart/form-data` body given the request `Content-Type` header.
pub(crate) fn parse_multipart_form(content_type: &str, body: &[u8]) -> Vec<MultipartField> {
    let Some(boundary) = extract_boundary(content_type) else {
        return Vec::new();
    };
    let delim = format!("--{boundary}");
    let delim_bytes = delim.as_bytes();
    let mut positions = Vec::new();
    let mut pos = 0;
    while pos + delim_bytes.len() <= body.len() {
        let Some(rel) = body[pos..].windows(delim_bytes.len()).position(|w| w == delim_bytes) else {
            break;
        };
        let abs = pos + rel;
        let after = abs + delim_bytes.len();
        let is_end = body.get(after..after + 2) == Some(b"--");
        let line_end = if body.get(after..after + 2) == Some(b"\r\n") {
            after + 2
        } else if body.get(after) == Some(&b'\n') {
            after + 1
        } else {
            after
        };
        positions.push((abs, line_end, is_end));
        if is_end {
            break;
        }
        pos = line_end;
    }

    let mut fields = Vec::new();
    for pair in positions.windows(2) {
        let (_, start, is_end) = pair[0];
        if is_end {
            break;
        }
        let next_delim = pair[1].0;
        let end = if next_delim >= 2 && &body[next_delim - 2..next_delim] == b"\r\n" {
            next_delim - 2
        } else if next_delim >= 1 && body[next_delim - 1] == b'\n' {
            next_delim - 1
        } else {
            next_delim
        };
        if start > end {
            continue;
        }
        let slice = &body[start..end];
        let (header_slice, data_slice) = if let Some(idx) = slice.windows(4).position(|w| w == b"\r\n\r\n") {
            (&slice[..idx], &slice[idx + 4..])
        } else if let Some(idx) = slice.windows(2).position(|w| w == b"\n\n") {
            (&slice[..idx], &slice[idx + 2..])
        } else {
            continue;
        };
        let header_text = String::from_utf8_lossy(header_slice);
        let mut name = None;
        let mut filename = None;
        let mut part_ct = None;
        for line in header_text.lines() {
            if let Some((k, v)) = line.split_once(':') {
                let k = k.trim();
                let v = v.trim();
                if k.eq_ignore_ascii_case("content-disposition") {
                    for seg in v.split(';').skip(1) {
                        if let Some((pk, pv)) = seg.trim().split_once('=') {
                            let val = pv.trim().trim_matches('"').to_string();
                            if pk.trim().eq_ignore_ascii_case("name") {
                                name = Some(val);
                            } else if pk.trim().eq_ignore_ascii_case("filename") {
                                filename = Some(val);
                            }
                        }
                    }
                } else if k.eq_ignore_ascii_case("content-type") {
                    part_ct = Some(v.to_string());
                }
            }
        }
        if let Some(name) = name {
            fields.push(MultipartField { name, filename, content_type: part_ct, data: data_slice.to_vec() });
        }
    }
    fields
}

fn extract_boundary(content_type: &str) -> Option<String> {
    for seg in content_type.split(';').skip(1) {
        if let Some((k, v)) = seg.trim().split_once('=')
            && k.trim().eq_ignore_ascii_case("boundary")
        {
            let b = v.trim().trim_matches('"');
            if !b.is_empty() {
                return Some(b.to_string());
            }
        }
    }
    None
}

/// Constant-time byte comparison (`ActiveSupport::SecurityUtils.secure_compare`).
pub(crate) fn secure_compare(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Dispatches an Action Mailbox ingress HTTP request if the path matches any
/// `/rails/action_mailbox/*` or `/nails/action_mailbox/*` route.
pub(crate) fn handle_ingress(request: &Request, body: &[u8]) -> Option<Response> {
    let sub = request.path.strip_prefix("/rails/action_mailbox").or_else(|| request.path.strip_prefix("/nails/action_mailbox"))?;
    let method = request.method.as_str();

    let (ingress, resp) = match (method, sub) {
        ("POST", "/relay/inbound_emails") => (Ingress::Relay, handle_relay(request, body)),
        ("POST", "/postmark/inbound_emails") => (Ingress::Postmark, handle_postmark(request, body)),
        ("POST", "/sendgrid/inbound_emails") => (Ingress::Sendgrid, handle_sendgrid(request, body)),
        ("POST", "/mailgun/inbound_emails/mime") => (Ingress::Mailgun, handle_mailgun(request, body)),
        ("GET" | "HEAD", "/mandrill/inbound_emails") => (Ingress::Mandrill, handle_mandrill_health_check()),
        ("POST", "/mandrill/inbound_emails") => (Ingress::Mandrill, handle_mandrill(request, body)),
        _ => return None,
    };

    // `before_action :ensure_configured`
    if configured_ingress() != Some(ingress) {
        return Some(head(404));
    }

    match resp {
        Ok(response) => Some(response),
        Err(err) => {
            crate::log(format!("ActionMailbox ingress error ({}): {err}", err.class_name()));
            Some(Response::text(500, format!("{}: {err}", err.class_name())))
        }
    }
}

fn configured_ingress() -> Option<Ingress> {
    let cfg = config_snapshot();
    if cfg.ingress.is_some() {
        return cfg.ingress;
    }
    std::env::var("NAILS_ACTION_MAILBOX_INGRESS").ok().and_then(|v| Ingress::parse(&v))
}

fn head(status: u16) -> Response {
    Response { status, headers: Vec::new(), body: Vec::new() }
}

fn unauthorized() -> Response {
    Response::text(401, "HTTP Basic: Access denied.\n").header("www-authenticate", "Basic realm=\"Action Mailbox\"")
}

fn ingress_password() -> Option<String> {
    let cfg = config_snapshot();
    if let Some(pw) = cfg.ingress_password
        && !pw.is_empty()
    {
        return Some(pw);
    }
    if let Some(pw) = crate::credentials().get("action_mailbox.ingress_password")
        && !pw.is_empty()
    {
        return Some(pw);
    }
    std::env::var("NAILS_INBOUND_EMAIL_PASSWORD")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| std::env::var("RAILS_INBOUND_EMAIL_PASSWORD").ok().filter(|s| !s.is_empty()))
}

fn authenticate_by_password(request: &Request) -> Result<Option<Response>> {
    let Some(expected_password) = ingress_password() else {
        return Err(Error::Mailbox(MailboxError::MissingCredentials("Missing required ingress credentials".into())));
    };
    let Some(auth) = request.header("authorization") else {
        return Ok(Some(unauthorized()));
    };
    let Some(encoded) = auth.strip_prefix("Basic ").or_else(|| auth.strip_prefix("basic ")) else {
        return Ok(Some(unauthorized()));
    };
    let Ok(decoded) = B64.decode(encoded.trim()) else {
        return Ok(Some(unauthorized()));
    };
    let Ok(pair) = std::str::from_utf8(&decoded) else {
        return Ok(Some(unauthorized()));
    };
    let Some((user, pass)) = pair.split_once(':') else {
        return Ok(Some(unauthorized()));
    };
    let user_ok = secure_compare(user.as_bytes(), b"actionmailbox");
    let pass_ok = secure_compare(pass.as_bytes(), expected_password.as_bytes());
    if user_ok && pass_ok { Ok(None) } else { Ok(Some(unauthorized())) }
}

// ---------------------------------------------------------------------------
// 1. Relay ingress (`POST /rails/action_mailbox/relay/inbound_emails`)
// ---------------------------------------------------------------------------

fn handle_relay(request: &Request, body: &[u8]) -> Result<Response> {
    if let Some(resp) = authenticate_by_password(request)? {
        return Ok(resp);
    }
    let media_type = request.header("content-type").unwrap_or("").split(';').next().unwrap_or("").trim();
    if !media_type.eq_ignore_ascii_case("message/rfc822") {
        return Ok(head(415));
    }
    if body.is_empty() {
        return Ok(head(422));
    }
    let _ = InboundEmail::create_and_extract_message_id(body)?;
    Ok(head(204))
}

// ---------------------------------------------------------------------------
// 2. Postmark ingress (`POST /rails/action_mailbox/postmark/inbound_emails`)
// ---------------------------------------------------------------------------

fn handle_postmark(request: &Request, body: &[u8]) -> Result<Response> {
    if let Some(resp) = authenticate_by_password(request)? {
        return Ok(resp);
    }
    let Ok(serde_json::Value::Object(map)) = serde_json::from_slice::<serde_json::Value>(body) else {
        crate::log("Malformed Postmark payload");
        return Ok(head(422));
    };
    let Some(raw_val) = map.get("RawEmail") else {
        crate::log(
            "param is missing or the value is empty: RawEmail\n\nWhen configuring your Postmark inbound webhook, be sure to check the box labeled \"Include raw email content in JSON payload\".",
        );
        return Ok(head(422));
    };
    let Some(raw_email) = raw_val.as_str() else {
        crate::log("Malformed Postmark raw email");
        return Ok(head(422));
    };
    let mut source = Vec::with_capacity(raw_email.len() + 64);
    if let Some(orig_val) = map.get("OriginalRecipient") {
        let Some(orig) = orig_val.as_str() else {
            crate::log("Malformed Postmark original recipient");
            return Ok(head(422));
        };
        source.extend_from_slice(b"X-Original-To: ");
        source.extend_from_slice(orig.as_bytes());
        source.push(b'\n');
    }
    source.extend_from_slice(raw_email.as_bytes());
    let _ = InboundEmail::create_and_extract_message_id(source)?;
    Ok(head(204))
}

// ---------------------------------------------------------------------------
// 3. SendGrid ingress (`POST /rails/action_mailbox/sendgrid/inbound_emails`)
// ---------------------------------------------------------------------------

fn extract_post_params(request: &Request, body: &[u8]) -> BTreeMap<String, Vec<u8>> {
    let ct = request.header("content-type").unwrap_or("");
    let mut map = BTreeMap::new();
    if ct.to_ascii_lowercase().starts_with("multipart/form-data") {
        for field in parse_multipart_form(ct, body) {
            map.insert(field.name, field.data);
        }
    } else if ct.to_ascii_lowercase().starts_with("application/json") {
        if let Ok(serde_json::Value::Object(obj)) = serde_json::from_slice::<serde_json::Value>(body) {
            for (k, v) in obj {
                if let Some(s) = v.as_str() {
                    map.insert(k, s.as_bytes().to_vec());
                } else {
                    map.insert(k, v.to_string().into_bytes());
                }
            }
        }
    } else {
        for (k, v) in form_urlencoded::parse(body) {
            map.insert(k.into_owned(), v.into_owned().into_bytes());
        }
    }
    map
}

fn handle_sendgrid(request: &Request, body: &[u8]) -> Result<Response> {
    if let Some(resp) = authenticate_by_password(request)? {
        return Ok(resp);
    }
    let ct = request.header("content-type").unwrap_or("");
    // Reject non-string JSON values for `email` explicitly (matching SendGrid controller).
    if ct.to_ascii_lowercase().starts_with("application/json")
        && let Ok(serde_json::Value::Object(obj)) = serde_json::from_slice::<serde_json::Value>(body)
        && let Some(v) = obj.get("email")
        && !v.is_string()
    {
        crate::log("Malformed SendGrid raw email");
        return Ok(head(422));
    }

    let params = extract_post_params(request, body);
    let Some(raw_email) = params.get("email") else {
        return Ok(head(422));
    };
    if raw_email.is_empty() {
        return Ok(head(422));
    }

    let mut source = Vec::with_capacity(raw_email.len() + 64);
    if let Some(env_bytes) = params.get("envelope") {
        let Ok(serde_json::Value::Object(envelope)) = serde_json::from_slice::<serde_json::Value>(env_bytes) else {
            crate::log("Malformed SendGrid envelope");
            return Ok(head(422));
        };
        let Some(serde_json::Value::Array(to_list)) = envelope.get("to") else {
            crate::log("Malformed SendGrid envelope");
            return Ok(head(422));
        };
        let mut recipients = Vec::with_capacity(to_list.len());
        for item in to_list {
            let Some(s) = item.as_str() else {
                crate::log("Malformed SendGrid envelope");
                return Ok(head(422));
            };
            recipients.push(s);
        }
        // Matches `envelope_recipients.each { |to| raw_email.prepend("X-Original-To: ", to, "\n") }`.
        for to in recipients.into_iter().rev() {
            source.extend_from_slice(b"X-Original-To: ");
            source.extend_from_slice(to.as_bytes());
            source.push(b'\n');
        }
    }
    source.extend_from_slice(raw_email);
    let _ = InboundEmail::create_and_extract_message_id(source)?;
    Ok(head(204))
}

// ---------------------------------------------------------------------------
// 4. Mailgun ingress (`POST /rails/action_mailbox/mailgun/inbound_emails/mime`)
// ---------------------------------------------------------------------------

fn mailgun_signing_key() -> Option<String> {
    let cfg = config_snapshot();
    if let Some(k) = cfg.mailgun_signing_key
        && !k.is_empty()
    {
        return Some(k);
    }
    if let Some(k) = crate::credentials().get("action_mailbox.mailgun_signing_key")
        && !k.is_empty()
    {
        return Some(k);
    }
    std::env::var("MAILGUN_INGRESS_SIGNING_KEY").ok().filter(|s| !s.is_empty())
}

fn handle_mailgun(request: &Request, body: &[u8]) -> Result<Response> {
    let Some(key) = mailgun_signing_key() else {
        return Err(Error::Mailbox(MailboxError::MissingCredentials(
            "Missing required Mailgun Signing key. Set action_mailbox.mailgun_signing_key in your application's encrypted credentials or provide the MAILGUN_INGRESS_SIGNING_KEY environment variable.".into(),
        )));
    };
    let ct = request.header("content-type").unwrap_or("");
    let json_obj = if ct.to_ascii_lowercase().starts_with("application/json") {
        serde_json::from_slice::<serde_json::Value>(body).ok().and_then(|v| v.as_object().cloned())
    } else {
        None
    };

    let params = extract_post_params(request, body);
    let (Some(ts_bytes), Some(tok_bytes), Some(sig_bytes)) = (params.get("timestamp"), params.get("token"), params.get("signature")) else {
        return Ok(head(422));
    };
    let ts_str = String::from_utf8_lossy(ts_bytes);
    let tok_str = String::from_utf8_lossy(tok_bytes);
    let sig_str = String::from_utf8_lossy(sig_bytes);

    if !mailgun_authenticated(&key, &ts_str, &tok_str, &sig_str) {
        return Ok(head(401));
    }

    if let Some(obj) = &json_obj {
        if obj.get("body-mime").is_some_and(|v| !v.is_string()) {
            crate::log("Malformed Mailgun raw email");
            return Ok(head(422));
        }
        if obj.get("recipient").is_some_and(|v| !v.is_string()) {
            crate::log("Malformed Mailgun recipient");
            return Ok(head(422));
        }
    }

    let Some(raw_email) = params.get("body-mime") else {
        return Ok(head(422));
    };
    if raw_email.is_empty() {
        return Ok(head(422));
    }

    let mut source = Vec::with_capacity(raw_email.len() + 64);
    if let Some(recipient) = params.get("recipient") {
        source.extend_from_slice(b"X-Original-To: ");
        source.extend_from_slice(recipient);
        source.push(b'\n');
    }
    source.extend_from_slice(raw_email);
    let _ = InboundEmail::create_and_extract_message_id(source)?;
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
    let min_secs = (now_ts - drift).as_second();
    let max_secs = (now_ts + drift).as_second();
    if ts_secs < min_secs || ts_secs > max_secs {
        return false;
    }
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(key.as_bytes()) else {
        return false;
    };
    mac.update(timestamp.as_bytes());
    mac.update(token.as_bytes());
    let expected = hex::encode(mac.finalize().into_bytes());
    secure_compare(signature.as_bytes(), expected.as_bytes())
}

// ---------------------------------------------------------------------------
// 5. Mandrill ingress (`GET|HEAD|POST /rails/action_mailbox/mandrill/inbound_emails`)
// ---------------------------------------------------------------------------

fn mandrill_api_key() -> Option<String> {
    let cfg = config_snapshot();
    if let Some(k) = cfg.mandrill_api_key
        && !k.is_empty()
    {
        return Some(k);
    }
    if let Some(k) = crate::credentials().get("action_mailbox.mandrill_api_key")
        && !k.is_empty()
    {
        return Some(k);
    }
    std::env::var("MANDRILL_INGRESS_API_KEY").ok().filter(|s| !s.is_empty())
}

fn handle_mandrill_health_check() -> Result<Response> {
    Ok(head(200))
}

fn handle_mandrill(request: &Request, body: &[u8]) -> Result<Response> {
    let Some(key) = mandrill_api_key() else {
        return Err(Error::Mailbox(MailboxError::MissingCredentials(
            "Missing required Mandrill API key. Set action_mailbox.mandrill_api_key in your application's encrypted credentials or provide the MANDRILL_INGRESS_API_KEY environment variable.".into(),
        )));
    };

    let post_params = extract_post_params(request, body);
    let given_sig = request.header("x-mandrill-signature").unwrap_or("");
    if given_sig.is_empty() || !mandrill_authenticated(request, &post_params, &key, given_sig) {
        return Ok(head(401));
    }

    let Some(events_bytes) = post_params.get("mandrill_events") else {
        return Ok(head(422));
    };
    let Ok(serde_json::Value::Array(events)) = serde_json::from_slice::<serde_json::Value>(events_bytes) else {
        crate::log("Malformed Mandrill events payload");
        return Ok(head(422));
    };

    let mut raw_emails = Vec::new();
    for event in &events {
        let Some(obj) = event.as_object() else {
            crate::log("Malformed Mandrill events payload");
            return Ok(head(422));
        };
        if obj.get("event").and_then(serde_json::Value::as_str) != Some("inbound") {
            continue;
        }
        let Some(msg) = obj.get("msg").and_then(serde_json::Value::as_object) else {
            crate::log("Malformed Mandrill events payload");
            return Ok(head(422));
        };
        let Some(raw_msg) = msg.get("raw_msg").and_then(serde_json::Value::as_str) else {
            crate::log("Malformed Mandrill events payload");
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
    let url = format!("{}{}{query}", request.base_url(), request.path);
    let mut payload = url.into_bytes();
    // `BTreeMap` iterates keys in sorted order, matching `request.POST.sort.flatten.join`.
    for (k, v) in post_params {
        payload.extend_from_slice(k.as_bytes());
        payload.extend_from_slice(v);
    }
    let Ok(mut mac) = Hmac::<Sha1>::new_from_slice(key.as_bytes()) else {
        return false;
    };
    mac.update(&payload);
    let expected = B64.encode(mac.finalize().into_bytes());
    secure_compare(given_signature.as_bytes(), expected.as_bytes())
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
        let stale = now_secs - 180;
        assert!(!mailgun_authenticated(key, &stale.to_string(), token, &sign(stale)));
        let future = now_secs + 180;
        assert!(!mailgun_authenticated(key, &future.to_string(), token, &sign(future)));
    }
}
