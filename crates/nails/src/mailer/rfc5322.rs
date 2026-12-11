//! RFC 5322 / MIME parsing and address formatting shared by Action Mailer and Action Mailbox.
//!
//! Covers the Ruby `Mail` gem behaviors Action Mailbox and Action Mailer rely on:
//! `Mail.from_source` (CRLF normalization), `Mail::Address` parsing/equality,
//! `mail_ext/addresses.rb`, `mail_ext/recipients.rb`, RFC 2047 encoded-word header
//! decoding, and recursive MIME multipart / transfer-encoding decoding.

use std::collections::BTreeMap;
use std::fmt;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use serde::{Deserialize, Serialize};

/// A parsed RFC 5322 email address (`"Display Name <user@example.com>"`).
///
/// Equality compares the formatted string representation, matching
/// `actionmailbox/lib/action_mailbox/mail_ext/address_equality.rb`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MailAddress {
    pub display_name: Option<String>,
    pub address: String,
}

impl MailAddress {
    /// Creates an address from a raw email address and optional display name.
    pub fn new(address: impl Into<String>, display_name: Option<String>) -> Self {
        let display_name = display_name.map(|n| n.trim().to_string()).filter(|n| !n.is_empty());
        Self { display_name, address: address.into().trim().to_string() }
    }

    /// Parses a single RFC 5322 address specification (`"Name <a@b>"` or `"a@b"`).
    pub fn parse(input: &str) -> Option<Self> {
        Self::parse_list(input).into_iter().next()
    }

    /// Parses a comma-separated RFC 5322 address list, handling quoted display names,
    /// parenthesized comments, RFC 2047 encoded-words, and group syntax.
    pub fn parse_list(input: &str) -> Vec<Self> {
        let mut out = Vec::new();
        for item in split_address_list(input) {
            let trimmed = item.trim();
            if trimmed.is_empty() {
                continue;
            }
            // Strip RFC 5322 group prefix ("Group Name: a@b, c@d;").
            if let Some(colon) = find_unquoted_outside_angles(trimmed, b':') {
                let inner = trimmed[colon + 1..].trim().trim_end_matches(';');
                out.extend(Self::parse_list(inner));
                continue;
            }
            if let Some(addr) = parse_single_address(trimmed) {
                out.push(addr);
            }
        }
        out
    }

    /// The local part before `@`.
    pub fn local(&self) -> &str {
        self.address.split_once('@').map_or(self.address.as_str(), |(l, _)| l)
    }

    /// The domain part after `@`, if present.
    pub fn domain(&self) -> Option<&str> {
        self.address.split_once('@').map(|(_, d)| d)
    }
}

impl fmt::Display for MailAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.display_name {
            Some(name) if !name.trim().is_empty() => {
                let formatted_name = format_display_name(name.trim());
                write!(f, "{formatted_name} <{}>", self.address)
            }
            _ => f.write_str(&self.address),
        }
    }
}

impl PartialEq for MailAddress {
    fn eq(&self, other: &Self) -> bool {
        self.to_string() == other.to_string()
    }
}

impl Eq for MailAddress {}

/// `ActionMailer::Base.email_address_with_name(address, name)`.
///
/// Formats `"Name <address>"` (quoting names containing RFC 5322 specials),
/// or returns just `address` when `name` is `None` or blank.
pub fn email_address_with_name(address: &str, name: Option<&str>) -> String {
    MailAddress::new(address, name.map(ToString::to_string)).to_string()
}

fn format_display_name(name: &str) -> String {
    let needs_quotes = name.bytes().any(|b| matches!(b, b'(' | b')' | b'<' | b'>' | b'@' | b',' | b';' | b':' | b'\\' | b'"' | b'.' | b'[' | b']'));
    if needs_quotes {
        let escaped = name.replace('\\', "\\\\").replace('"', "\\\"");
        format!("\"{escaped}\"")
    } else {
        name.to_string()
    }
}

/// Normalizes lone LF bytes to CRLF without altering existing CRLF sequences,
/// matching `Mail::Utilities.binary_unsafe_to_crlf` used by `Mail.from_source`.
pub fn normalize_crlf(source: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(source.len() + 64);
    let mut prev = 0u8;
    for &b in source {
        if b == b'\n' && prev != b'\r' {
            out.push(b'\r');
        }
        out.push(b);
        prev = b;
    }
    out
}

/// A parsed MIME part inside a [`ParsedMail`].
#[derive(Clone, Debug, PartialEq)]
pub struct MailPart {
    pub headers: Vec<(String, String)>,
    pub content_type: String,
    pub content_type_params: BTreeMap<String, String>,
    pub content_disposition: Option<String>,
    pub filename: Option<String>,
    pub content_id: Option<String>,
    pub content_transfer_encoding: Option<String>,
    pub body: Vec<u8>,
    pub parts: Vec<MailPart>,
}

impl MailPart {
    /// Returns the first header value matching `name` (case-insensitive).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }

    /// Lowercased MIME type without parameters (e.g. `"text/html"`, `"application/pdf"`).
    pub fn mime_type(&self) -> &str {
        &self.content_type
    }

    /// Charset parameter from `Content-Type`, if declared.
    pub fn charset(&self) -> Option<&str> {
        self.content_type_params.get("charset").map(String::as_str)
    }

    /// Decodes the body bytes into a Rust `String` using the part's declared charset.
    pub fn decoded_text(&self) -> String {
        decode_charset(&self.body, self.charset())
    }

    /// Whether this part is an attachment (`Content-Disposition: attachment`, or has a filename,
    /// or has a non-text/non-multipart content type with a disposition).
    pub fn is_attachment(&self) -> bool {
        matches!(self.content_disposition.as_deref(), Some("attachment"))
            || (self.filename.is_some() && !self.content_type.starts_with("multipart/"))
            || self.is_inline()
    }

    /// Whether this part has `Content-Disposition: inline` (and either a `Content-ID` or filename).
    pub fn is_inline(&self) -> bool {
        matches!(self.content_disposition.as_deref(), Some("inline")) && (self.content_id.is_some() || self.filename.is_some())
    }

    /// Content-ID stripped of surrounding angle brackets (`<logo.png>` -> `"logo.png"`).
    pub fn cid(&self) -> Option<&str> {
        self.content_id.as_deref()
    }

    fn collect_all<'a>(&'a self, out: &mut Vec<&'a MailPart>) {
        out.push(self);
        for child in &self.parts {
            child.collect_all(out);
        }
    }
}

/// A parsed RFC 5322 / MIME email message, matching Ruby `Mail::Message`
/// plus Rails' `ActionMailbox` `mail_ext` extensions.
#[derive(Clone, Debug, PartialEq)]
pub struct ParsedMail {
    pub headers: Vec<(String, String)>,
    pub content_type: String,
    pub content_type_params: BTreeMap<String, String>,
    pub body: Vec<u8>,
    pub parts: Vec<MailPart>,
    pub raw_source: Vec<u8>,
}

impl ParsedMail {
    /// `Mail.from_source(source)`: normalizes lone LF to CRLF and parses headers,
    /// addresses, and MIME parts.
    pub fn from_source(source: impl AsRef<[u8]>) -> Self {
        let raw_source = normalize_crlf(source.as_ref());
        let (header_bytes, body_bytes) = split_headers_and_body(&raw_source);
        let headers = parse_headers(header_bytes);
        let (content_type, content_type_params) = parse_content_type(find_header(&headers, "content-type").unwrap_or("text/plain; charset=UTF-8"));
        let transfer_encoding = find_header(&headers, "content-transfer-encoding").map(|v| v.trim().to_ascii_lowercase());

        let (body, parts) = if content_type.starts_with("multipart/") {
            if let Some(boundary) = content_type_params.get("boundary") {
                (Vec::new(), parse_multipart(body_bytes, boundary))
            } else {
                (decode_transfer_encoding(body_bytes, transfer_encoding.as_deref()), Vec::new())
            }
        } else {
            (decode_transfer_encoding(body_bytes, transfer_encoding.as_deref()), Vec::new())
        };

        Self { headers, content_type, content_type_params, body, parts, raw_source }
    }

    /// First header matching `name` (case-insensitive).
    pub fn header(&self, name: &str) -> Option<&str> {
        find_header(&self.headers, name)
    }

    /// Every header matching `name` (case-insensitive), preserving order.
    pub fn headers_named(&self, name: &str) -> Vec<&str> {
        self.headers.iter().filter(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str()).collect()
    }

    /// Extracted `Message-ID` without surrounding `<...>`, matching Ruby `Mail::Message#message_id`.
    /// Returns `None` if absent or malformed (contains whitespace or no `@`).
    pub fn message_id(&self) -> Option<String> {
        let raw = self.header("message-id")?.trim();
        parse_msg_id(raw)
    }

    /// Extracted `In-Reply-To` message IDs (without `<...>`).
    pub fn in_reply_to(&self) -> Vec<String> {
        self.headers_named("in-reply-to").into_iter().flat_map(parse_msg_id_list).collect()
    }

    /// Extracted `References` message IDs (without `<...>`).
    pub fn references(&self) -> Vec<String> {
        self.headers_named("references").into_iter().flat_map(parse_msg_id_list).collect()
    }

    /// RFC 2047 decoded `Subject` header.
    pub fn subject(&self) -> Option<String> {
        self.header("subject").map(decode_rfc2047)
    }

    /// Raw `Date` header value.
    pub fn date(&self) -> Option<&str> {
        self.header("date")
    }

    /// Lowercased top-level MIME type.
    pub fn mime_type(&self) -> &str {
        &self.content_type
    }

    /// Declared top-level charset, if any.
    pub fn charset(&self) -> Option<&str> {
        self.content_type_params.get("charset").map(String::as_str)
    }

    /// `mail.from`: email addresses from `From`.
    pub fn from(&self) -> Vec<String> {
        self.addresses_for("from").into_iter().map(|a| a.address).collect()
    }

    /// `mail.to`: email addresses from `To`.
    pub fn to(&self) -> Vec<String> {
        self.to_addresses().into_iter().map(|a| a.address).collect()
    }

    /// `mail.cc`: email addresses from `Cc`.
    pub fn cc(&self) -> Vec<String> {
        self.cc_addresses().into_iter().map(|a| a.address).collect()
    }

    /// `mail.bcc`: email addresses from `Bcc`.
    pub fn bcc(&self) -> Vec<String> {
        self.bcc_addresses().into_iter().map(|a| a.address).collect()
    }

    /// `mail.reply_to`: email addresses from `Reply-To`.
    pub fn reply_to(&self) -> Vec<String> {
        self.addresses_for("reply-to").into_iter().map(|a| a.address).collect()
    }

    /// `mail.from_address` (`actionmailbox/lib/action_mailbox/mail_ext/addresses.rb`).
    pub fn from_address(&self) -> Option<MailAddress> {
        self.addresses_for("from").into_iter().next()
    }

    /// `mail.reply_to_address` (`actionmailbox/lib/action_mailbox/mail_ext/addresses.rb`).
    pub fn reply_to_address(&self) -> Option<MailAddress> {
        self.addresses_for("reply-to").into_iter().next()
    }

    /// `mail.to_addresses`.
    pub fn to_addresses(&self) -> Vec<MailAddress> {
        self.addresses_for("to")
    }

    /// `mail.cc_addresses`.
    pub fn cc_addresses(&self) -> Vec<MailAddress> {
        self.addresses_for("cc")
    }

    /// `mail.bcc_addresses`.
    pub fn bcc_addresses(&self) -> Vec<MailAddress> {
        self.addresses_for("bcc")
    }

    /// `mail.x_original_to_addresses`.
    pub fn x_original_to_addresses(&self) -> Vec<MailAddress> {
        self.addresses_for("x-original-to")
    }

    /// `mail.x_forwarded_to_addresses`.
    pub fn x_forwarded_to_addresses(&self) -> Vec<MailAddress> {
        self.addresses_for("x-forwarded-to")
    }

    /// `mail.recipients_addresses`: `to + cc + bcc + x_original_to + x_forwarded_to`.
    pub fn recipients_addresses(&self) -> Vec<MailAddress> {
        let mut all = self.to_addresses();
        all.extend(self.cc_addresses());
        all.extend(self.bcc_addresses());
        all.extend(self.x_original_to_addresses());
        all.extend(self.x_forwarded_to_addresses());
        all
    }

    /// `mail.recipients` (`actionmailbox/lib/action_mailbox/mail_ext/recipients.rb`):
    /// addresses from `To`, `Cc`, `Bcc`, `X-Original-To`, and `X-Forwarded-To`.
    pub fn recipients(&self) -> Vec<String> {
        let mut out = self.to();
        out.extend(self.cc());
        out.extend(self.bcc());
        for v in self.headers_named("x-original-to") {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                // Keep exact header string if bare, or parsed address if angle-bracketed.
                let parsed = MailAddress::parse_list(trimmed);
                if parsed.is_empty() {
                    out.push(trimmed.to_string());
                } else {
                    out.extend(parsed.into_iter().map(|a| a.address));
                }
            }
        }
        for v in self.headers_named("x-forwarded-to") {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                let parsed = MailAddress::parse_list(trimmed);
                if parsed.is_empty() {
                    out.push(trimmed.to_string());
                } else {
                    out.extend(parsed.into_iter().map(|a| a.address));
                }
            }
        }
        out
    }

    /// Whether the top-level message is multipart.
    pub fn is_multipart(&self) -> bool {
        self.content_type.starts_with("multipart/") && !self.parts.is_empty()
    }

    /// All nested MIME parts in depth-first order.
    pub fn all_parts(&self) -> Vec<&MailPart> {
        let mut out = Vec::new();
        for part in &self.parts {
            part.collect_all(&mut out);
        }
        out
    }

    /// First non-attachment `text/plain` part.
    pub fn text_part(&self) -> Option<&MailPart> {
        self.all_parts().into_iter().find(|p| p.content_type == "text/plain" && !p.is_attachment())
    }

    /// First non-attachment `text/html` part.
    pub fn html_part(&self) -> Option<&MailPart> {
        self.all_parts().into_iter().find(|p| p.content_type == "text/html" && !p.is_attachment())
    }

    /// Plain-text body, whether single-part `text/plain` or multipart `text_part`.
    pub fn text_body(&self) -> Option<String> {
        if let Some(part) = self.text_part() {
            return Some(part.decoded_text());
        }
        if !self.is_multipart() && self.content_type == "text/plain" {
            return Some(decode_charset(&self.body, self.charset()));
        }
        None
    }

    /// HTML body, whether single-part `text/html` or multipart `html_part`.
    pub fn html_body(&self) -> Option<String> {
        if let Some(part) = self.html_part() {
            return Some(part.decoded_text());
        }
        if !self.is_multipart() && self.content_type == "text/html" {
            return Some(decode_charset(&self.body, self.charset()));
        }
        None
    }

    /// Decoded body text: single-part body, else `text_body`, else `html_body`, else empty.
    pub fn decoded_body(&self) -> String {
        if self.is_multipart() { self.text_body().or_else(|| self.html_body()).unwrap_or_default() } else { decode_charset(&self.body, self.charset()) }
    }

    /// All attachment parts (both regular and inline).
    pub fn attachments(&self) -> Vec<&MailPart> {
        self.all_parts().into_iter().filter(|p| p.is_attachment()).collect()
    }

    /// Only inline attachments.
    pub fn inline_attachments(&self) -> Vec<&MailPart> {
        self.all_parts().into_iter().filter(|p| p.is_inline()).collect()
    }

    /// Finds an attachment part by its Content-ID (`cid:`).
    pub fn part_by_cid(&self, cid: &str) -> Option<&MailPart> {
        let needle = cid.trim().trim_start_matches('<').trim_end_matches('>');
        self.all_parts().into_iter().find(|p| p.is_attachment() && p.cid() == Some(needle))
    }

    fn addresses_for(&self, header_name: &str) -> Vec<MailAddress> {
        self.headers_named(header_name).into_iter().flat_map(MailAddress::parse_list).collect()
    }
}

fn find_header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
}

fn split_headers_and_body(bytes: &[u8]) -> (&[u8], &[u8]) {
    if bytes.starts_with(b"\r\n") {
        return (&[], &bytes[2..]);
    }
    for i in 0..bytes.len().saturating_sub(3) {
        if &bytes[i..i + 4] == b"\r\n\r\n" {
            return (&bytes[..i], &bytes[i + 4..]);
        }
    }
    (bytes, &[])
}

fn parse_headers(header_bytes: &[u8]) -> Vec<(String, String)> {
    let text = String::from_utf8_lossy(header_bytes);
    let mut headers: Vec<(String, String)> = Vec::new();
    for line in text.split("\r\n") {
        if line.is_empty() {
            continue;
        }
        if line.starts_with(' ') || line.starts_with('\t') {
            // RFC 5322 obs-fold continuation line.
            if let Some((_, val)) = headers.last_mut() {
                val.push(' ');
                val.push_str(line.trim());
            }
            continue;
        }
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim();
            if !name.is_empty() {
                headers.push((name.to_string(), value.trim().to_string()));
            }
        }
    }
    headers
}

fn parse_content_type(raw: &str) -> (String, BTreeMap<String, String>) {
    let mut segments = split_semicolon_params(raw);
    let mime = segments.first().map_or("text/plain", |s| s.trim()).to_ascii_lowercase();
    let mime = if mime.is_empty() { "text/plain".to_string() } else { mime };
    let mut params = BTreeMap::new();
    for seg in segments.drain(..).skip(1) {
        if let Some((k, v)) = seg.split_once('=') {
            let key = k.trim().to_ascii_lowercase();
            let val = unquote(v.trim());
            if !key.is_empty() {
                params.insert(key, val);
            }
        }
    }
    (mime, params)
}

fn parse_content_disposition(raw: &str) -> (Option<String>, Option<String>) {
    let segments = split_semicolon_params(raw);
    let disp = segments.first().map(|s| s.trim().to_ascii_lowercase()).filter(|s| !s.is_empty());
    let mut filename = None;
    let mut filename_star = None;
    for seg in segments.iter().skip(1) {
        if let Some((k, v)) = seg.split_once('=') {
            let key = k.trim().to_ascii_lowercase();
            let val = unquote(v.trim());
            if key == "filename" {
                filename = Some(decode_rfc2047(&val));
            } else if key == "filename*" {
                filename_star = Some(decode_rfc2231_param(&val));
            }
        }
    }
    (disp, filename_star.or(filename))
}

fn decode_rfc2231_param(val: &str) -> String {
    // RFC 2231/5987: charset'language'percent-encoded-value
    if let Some((_charset_lang, encoded)) = val.split_once("''") {
        return percent_encoding::percent_decode_str(encoded).decode_utf8_lossy().into_owned();
    }
    if let Some(idx) = val.rfind('\'') {
        return percent_encoding::percent_decode_str(&val[idx + 1..]).decode_utf8_lossy().into_owned();
    }
    val.to_string()
}

fn split_semicolon_params(input: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut escape = false;
    for c in input.chars() {
        if escape {
            current.push(c);
            escape = false;
            continue;
        }
        match c {
            '\\' if in_quotes => {
                current.push(c);
                escape = true;
            }
            '"' => {
                in_quotes = !in_quotes;
                current.push(c);
            }
            ';' if !in_quotes => {
                out.push(std::mem::take(&mut current));
            }
            _ => current.push(c),
        }
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
}

fn unquote(s: &str) -> String {
    if s.len() >= 2 && s.starts_with('"') && s.ends_with('"') {
        let inner = &s[1..s.len() - 1];
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(c) = chars.next() {
            if c == '\\' {
                if let Some(next) = chars.next() {
                    out.push(next);
                }
            } else {
                out.push(c);
            }
        }
        out
    } else {
        s.to_string()
    }
}

fn parse_multipart(body: &[u8], boundary: &str) -> Vec<MailPart> {
    if boundary.is_empty() {
        return Vec::new();
    }
    let delim = format!("--{boundary}");
    let delim_bytes = delim.as_bytes();
    let mut parts = Vec::new();

    // Find all boundary line starts.
    let mut positions = Vec::new();
    let mut pos = 0;
    while pos + delim_bytes.len() <= body.len() {
        if let Some(rel) = find_subslice(&body[pos..], delim_bytes) {
            let abs = pos + rel;
            let at_line_start = abs == 0 || (abs >= 2 && &body[abs - 2..abs] == b"\r\n");
            let after = abs + delim_bytes.len();
            if at_line_start {
                let is_end = body.get(after..after + 2) == Some(b"--");
                let line_end = find_subslice(&body[after..], b"\r\n").map_or(body.len(), |n| after + n + 2);
                positions.push((abs, line_end, is_end));
                if is_end {
                    break;
                }
                pos = line_end;
                continue;
            }
            pos = abs + 1;
        } else {
            break;
        }
    }

    for window in positions.windows(2) {
        let (_, start, is_end) = window[0];
        if is_end {
            break;
        }
        let (next_delim, _, _) = window[1];
        // Trim the CRLF immediately preceding the next boundary delimiter.
        let end = if next_delim >= 2 && &body[next_delim - 2..next_delim] == b"\r\n" { next_delim - 2 } else { next_delim };
        if start <= end {
            parts.push(parse_part(&body[start..end]));
        }
    }
    parts
}

fn parse_part(raw: &[u8]) -> MailPart {
    let (header_bytes, body_bytes) = split_headers_and_body(raw);
    let headers = parse_headers(header_bytes);
    let (content_type, content_type_params) = parse_content_type(find_header(&headers, "content-type").unwrap_or("text/plain; charset=US-ASCII"));
    let (content_disposition, disp_filename) = find_header(&headers, "content-disposition").map_or((None, None), parse_content_disposition);
    let filename = disp_filename.or_else(|| content_type_params.get("name").map(|n| decode_rfc2047(n)));
    let content_id = find_header(&headers, "content-id").map(|v| v.trim().trim_start_matches('<').trim_end_matches('>').to_string()).filter(|s| !s.is_empty());
    let content_transfer_encoding = find_header(&headers, "content-transfer-encoding").map(|v| v.trim().to_ascii_lowercase());

    let (body, parts) = if content_type.starts_with("multipart/") {
        if let Some(boundary) = content_type_params.get("boundary") {
            (Vec::new(), parse_multipart(body_bytes, boundary))
        } else {
            (decode_transfer_encoding(body_bytes, content_transfer_encoding.as_deref()), Vec::new())
        }
    } else {
        (decode_transfer_encoding(body_bytes, content_transfer_encoding.as_deref()), Vec::new())
    };

    MailPart { headers, content_type, content_type_params, content_disposition, filename, content_id, content_transfer_encoding, body, parts }
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || needle.len() > haystack.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn decode_transfer_encoding(body: &[u8], encoding: Option<&str>) -> Vec<u8> {
    match encoding {
        Some("base64") => decode_base64_mime(body),
        Some("quoted-printable") => decode_quoted_printable(body),
        _ => body.to_vec(),
    }
}

/// Decodes MIME base64 (ignoring embedded CRLF/spaces).
pub(crate) fn decode_base64_mime(input: &[u8]) -> Vec<u8> {
    let cleaned: Vec<u8> = input.iter().copied().filter(|b| !b.is_ascii_whitespace()).collect();
    B64.decode(&cleaned).unwrap_or_else(|_| input.to_vec())
}

/// Decodes MIME quoted-printable encoding (RFC 2045 §6.7).
pub(crate) fn decode_quoted_printable(input: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len());
    let mut i = 0;
    while i < input.len() {
        if input[i] == b'=' {
            if i + 2 < input.len() && input[i + 1] == b'\r' && input[i + 2] == b'\n' {
                i += 3;
                continue;
            }
            if i + 1 < input.len() && input[i + 1] == b'\n' {
                i += 2;
                continue;
            }
            if i + 2 < input.len()
                && let (Some(hi), Some(lo)) = (hex_val(input[i + 1]), hex_val(input[i + 2]))
            {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(input[i]);
        i += 1;
    }
    out
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn decode_charset(bytes: &[u8], charset: Option<&str>) -> String {
    let cs = charset.unwrap_or("utf-8").to_ascii_lowercase();
    if matches!(cs.as_str(), "iso-8859-1" | "latin1" | "latin-1" | "windows-1252" | "cp1252") {
        bytes.iter().map(|&b| char::from(b)).collect()
    } else {
        String::from_utf8_lossy(bytes).into_owned()
    }
}

/// Decodes RFC 2047 encoded-words (`=?UTF-8?Q?...?=` and `=?UTF-8?B?...?=`).
pub fn decode_rfc2047(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    let mut last_was_encoded = false;

    while let Some(start) = rest.find("=?") {
        let prefix = &rest[..start];
        if !last_was_encoded || !prefix.chars().all(char::is_whitespace) {
            out.push_str(prefix);
        }
        let after_start = &rest[start + 2..];
        let Some((decoded, consumed)) = parse_encoded_word(after_start) else {
            out.push_str("=?");
            rest = after_start;
            last_was_encoded = false;
            continue;
        };
        out.push_str(&decoded);
        rest = &after_start[consumed..];
        last_was_encoded = true;
    }
    out.push_str(rest);
    out
}

fn parse_encoded_word(s: &str) -> Option<(String, usize)> {
    let q1 = s.find('?')?;
    let charset = &s[..q1];
    let after_q1 = &s[q1 + 1..];
    let q2 = after_q1.find('?')?;
    let encoding = &after_q1[..q2];
    if encoding.len() != 1 {
        return None;
    }
    let after_q2 = &after_q1[q2 + 1..];
    let end = after_q2.find("?=")?;
    let encoded_text = &after_q2[..end];
    if encoded_text.contains(char::is_whitespace) {
        return None;
    }
    let bytes = match encoding.as_bytes()[0].to_ascii_uppercase() {
        b'B' => B64.decode(encoded_text.as_bytes()).ok()?,
        b'Q' => {
            let replaced: Vec<u8> = encoded_text.bytes().map(|b| if b == b'_' { b' ' } else { b }).collect();
            decode_quoted_printable(&replaced)
        }
        _ => return None,
    };
    let consumed = q1 + 1 + q2 + 1 + end + 2;
    Some((decode_charset(&bytes, Some(charset)), consumed))
}

fn parse_msg_id(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let candidate = if let (Some(open), Some(close)) = (trimmed.find('<'), trimmed.rfind('>')) {
        if close <= open + 1 {
            return None;
        }
        &trimmed[open + 1..close]
    } else {
        trimmed
    };
    let candidate = candidate.trim();
    if candidate.is_empty() || !candidate.contains('@') || candidate.chars().any(char::is_whitespace) {
        return None;
    }
    Some(candidate.to_string())
}

fn parse_msg_id_list(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = raw;
    while let Some(open) = rest.find('<') {
        let after = &rest[open + 1..];
        let Some(close) = after.find('>') else { break };
        if let Some(id) = parse_msg_id(&after[..close]) {
            out.push(id);
        }
        rest = &after[close + 1..];
    }
    if out.is_empty()
        && let Some(single) = parse_msg_id(raw)
    {
        out.push(single);
    }
    out
}

fn split_address_list(input: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut escape = false;
    let mut paren_depth = 0usize;
    let mut in_angles = false;

    for c in input.chars() {
        if escape {
            current.push(c);
            escape = false;
            continue;
        }
        match c {
            '\\' if in_quotes => {
                current.push(c);
                escape = true;
            }
            '"' if paren_depth == 0 => {
                in_quotes = !in_quotes;
                current.push(c);
            }
            '(' if !in_quotes => {
                paren_depth += 1;
                current.push(c);
            }
            ')' if !in_quotes && paren_depth > 0 => {
                paren_depth -= 1;
                current.push(c);
            }
            '<' if !in_quotes && paren_depth == 0 => {
                in_angles = true;
                current.push(c);
            }
            '>' if !in_quotes && paren_depth == 0 => {
                in_angles = false;
                current.push(c);
            }
            ',' if !in_quotes && paren_depth == 0 && !in_angles => {
                out.push(std::mem::take(&mut current));
            }
            _ => current.push(c),
        }
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
}

fn find_unquoted_outside_angles(s: &str, needle: u8) -> Option<usize> {
    let mut in_quotes = false;
    let mut escape = false;
    let mut in_angles = false;
    for (i, b) in s.bytes().enumerate() {
        if escape {
            escape = false;
            continue;
        }
        match b {
            b'\\' if in_quotes => escape = true,
            b'"' => in_quotes = !in_quotes,
            _ if b == needle && !in_quotes && !in_angles => return Some(i),
            b'<' if !in_quotes => in_angles = true,
            b'>' if !in_quotes => in_angles = false,
            _ => {}
        }
    }
    None
}

fn strip_comments(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut in_quotes = false;
    let mut escape = false;
    let mut depth = 0usize;
    for c in s.chars() {
        if escape {
            if depth == 0 {
                out.push(c);
            }
            escape = false;
            continue;
        }
        match c {
            '\\' if in_quotes => {
                if depth == 0 {
                    out.push(c);
                }
                escape = true;
            }
            '"' if depth == 0 => {
                in_quotes = !in_quotes;
                out.push(c);
            }
            '(' if !in_quotes => depth += 1,
            ')' if !in_quotes && depth > 0 => depth -= 1,
            _ if depth == 0 => out.push(c),
            _ => {}
        }
    }
    out
}

fn parse_single_address(raw: &str) -> Option<MailAddress> {
    let cleaned = strip_comments(raw);
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(open) = find_unquoted_outside_angles(trimmed, b'<') {
        let after = &trimmed[open + 1..];
        let close = after.rfind('>')?;
        let addr = after[..close].trim();
        if addr.is_empty() {
            return None;
        }
        let name_raw = trimmed[..open].trim();
        let display_name = if name_raw.is_empty() { None } else { Some(decode_rfc2047(&unquote(name_raw))) };
        return Some(MailAddress::new(addr, display_name));
    }
    let addr = trimmed.trim_matches('"').trim();
    if addr.is_empty() { None } else { Some(MailAddress::new(addr, None)) }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: ActionMailer::Base.email_address_with_name
    // https://api.rubyonrails.org/v8.1.0/classes/ActionMailer/Base.html#method-c-email_address_with_name
    #[test]
    fn email_address_with_name_formats_and_quotes() {
        assert_eq!(email_address_with_name("ada@example.com", Some("Ada Lovelace")), "Ada Lovelace <ada@example.com>");
        assert_eq!(email_address_with_name("ada@example.com", Some("Lovelace, Ada")), "\"Lovelace, Ada\" <ada@example.com>");
        assert_eq!(email_address_with_name("ada@example.com", Some("   ")), "ada@example.com");
        assert_eq!(email_address_with_name("ada@example.com", None), "ada@example.com");
    }

    // Rails: ActionMailbox::mail_ext (addresses, recipients, address_equality, from_source)
    // https://api.rubyonrails.org/v8.1.0/classes/ActionMailbox/InboundEmail.html
    #[test]
    fn parses_addresses_recipients_and_multipart_attachments() {
        let raw = concat!(
            "From: \"Baggins, Bilbo\" <bilbo@bagend.com>\n",
            "To: David Heinemeier Hansson <david@loudthinking.com>, \"Sam\" <sam@example.com>\n",
            "Cc: cc@example.com\n",
            "Bcc: bcc@example.com\n",
            "Reply-To: Replies <replies@example.com>\n",
            "X-Original-To: orig@example.com\n",
            "X-Forwarded-To: fwd@example.com\n",
            "Message-ID: <abc-123@example.com>\n",
            "Subject: =?UTF-8?Q?Hello_World=21?=\n",
            "Content-Type: multipart/mixed; boundary=\"mix\"\n",
            "\n",
            "--mix\n",
            "Content-Type: multipart/alternative; boundary=\"alt\"\n",
            "\n",
            "--alt\n",
            "Content-Type: text/plain; charset=UTF-8\n",
            "Content-Transfer-Encoding: quoted-printable\n",
            "\n",
            "Hello=20plain!\n",
            "--alt\n",
            "Content-Type: text/html; charset=UTF-8\n",
            "\n",
            "<p>Hello html!</p>\n",
            "--alt--\n",
            "--mix\n",
            "Content-Type: image/png; name=\"logo.png\"\n",
            "Content-Disposition: inline; filename=\"logo.png\"\n",
            "Content-ID: <logo@example.com>\n",
            "Content-Transfer-Encoding: base64\n",
            "\n",
            "UE5H\n",
            "--mix--\n"
        );
        let mail = ParsedMail::from_source(raw);
        assert_eq!(mail.message_id().as_deref(), Some("abc-123@example.com"));
        assert_eq!(mail.subject().as_deref(), Some("Hello World!"));
        assert_eq!(mail.from_address(), Some(MailAddress::new("bilbo@bagend.com", Some("Baggins, Bilbo".into()))));
        assert_eq!(mail.reply_to_address(), Some(MailAddress::new("replies@example.com", Some("Replies".into()))));
        assert_eq!(
            mail.recipients(),
            vec!["david@loudthinking.com", "sam@example.com", "cc@example.com", "bcc@example.com", "orig@example.com", "fwd@example.com"]
        );
        assert_eq!(mail.recipients_addresses().len(), 6);
        assert_eq!(mail.text_body().as_deref(), Some("Hello plain!"));
        assert_eq!(mail.html_body().as_deref(), Some("<p>Hello html!</p>"));
        assert_eq!(mail.attachments().len(), 1);
        assert_eq!(mail.inline_attachments().len(), 1);
        let logo = mail.part_by_cid("logo@example.com").expect("inline cid");
        assert_eq!(logo.body, b"PNG");
        assert_eq!(logo.filename.as_deref(), Some("logo.png"));
    }
}
