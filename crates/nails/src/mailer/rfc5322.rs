//! RFC 5322 email & MIME parsing backed by [`mail_parser`], plus RFC 5322
//! address formatting (`ActionMailer::Base#email_address_with_name`) and
//! `multipart/form-data` parsing for Action Mailbox ingresses and the conductor.

use std::fmt;

use mail_parser::{Address, ContentType, HeaderForm, HeaderName, MessageParser, MessagePart, MimeHeaders, PartType};

/// A parsed RFC 5322 email address (`"Display Name" <local@domain>`).
#[derive(Clone, Debug, Eq)]
pub struct MailAddress {
    pub display_name: Option<String>,
    pub address: String,
}

impl MailAddress {
    /// Parses a single RFC 5322 mailbox specification.
    pub fn parse(raw: &str) -> Option<Self> {
        Self::parse_list(raw).into_iter().next()
    }

    /// Parses a comma-separated RFC 5322 address list.
    pub fn parse_list(raw: &str) -> Vec<Self> {
        let synthetic = format!("To: {raw}\r\n\r\n");
        let Some(msg) = MessageParser::default().parse(synthetic.as_bytes()) else {
            return Vec::new();
        };
        msg.to().map_or_default(addresses_from_mp)
    }

    pub fn local(&self) -> &str {
        self.address.split_once('@').map_or(self.address.as_str(), |(l, _)| l)
    }

    pub fn domain(&self) -> Option<&str> {
        self.address.split_once('@').map(|(_, d)| d)
    }

    /// Formats as `"Display Name" <addr>` or bare `addr` (`Mail::Address#format`).
    pub fn format(&self) -> String {
        email_address_with_name(&self.address, self.display_name.as_deref())
    }
}

impl fmt::Display for MailAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.format())
    }
}

/// Case-insensitive comparison on the addr-spec (matches Rails `Mail::Address#==`).
impl PartialEq for MailAddress {
    fn eq(&self, other: &Self) -> bool {
        self.address.eq_ignore_ascii_case(&other.address)
    }
}

/// `ActionMailer::Base#email_address_with_name(address, name)`.
pub fn email_address_with_name(address: &str, name: Option<&str>) -> String {
    let addr = address.trim();
    let Some(name) = name.map(str::trim).filter(|n| !n.is_empty()) else {
        return addr.to_string();
    };
    let formatted = if name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b' ' | b'-' | b'_' | b'\'')) {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('\\', "\\\\").replace('"', "\\\""))
    };
    format!("{formatted} <{addr}>")
}

/// Normalizes bare `\n` and `\r` line endings to `\r\n` (RFC 5322 §2.3).
pub fn normalize_crlf(source: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(source.len() + source.len() / 32);
    let mut i = 0;
    while i < source.len() {
        match source[i] {
            b'\r' => {
                out.extend_from_slice(b"\r\n");
                i += usize::from(source.get(i + 1) == Some(&b'\n')) + 1;
            }
            b'\n' => {
                out.extend_from_slice(b"\r\n");
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    out
}

/// A parsed MIME part (leaf or attachment).
#[derive(Clone, Debug)]
pub struct MailPart {
    pub content_type: String,
    pub charset: Option<String>,
    pub content_disposition: Option<String>,
    pub filename: Option<String>,
    pub content_id: Option<String>,
    pub body: Vec<u8>,
}

impl MailPart {
    pub fn decoded_text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    pub fn is_attachment(&self) -> bool {
        self.content_disposition.as_deref().is_some_and(|d| d.eq_ignore_ascii_case("attachment"))
            || (self.filename.is_some() && !self.content_type.starts_with("multipart/"))
    }

    pub fn is_inline(&self) -> bool {
        self.content_disposition.as_deref().is_some_and(|d| d.eq_ignore_ascii_case("inline")) || self.content_id.is_some()
    }
}

/// A parsed RFC 5322 email message (`ActionMailbox::InboundEmail#mail`).
#[derive(Clone, Debug)]
pub struct ParsedMail {
    pub raw_source: Vec<u8>,
    pub headers: Vec<(String, String)>,
    pub content_type: String,
    pub charset: Option<String>,
    text_body: Option<String>,
    html_body: Option<String>,
    message_id: Option<String>,
    in_reply_to: Vec<String>,
    references: Vec<String>,
    subject: Option<String>,
    from: Vec<MailAddress>,
    reply_to: Vec<MailAddress>,
    to: Vec<MailAddress>,
    cc: Vec<MailAddress>,
    bcc: Vec<MailAddress>,
    x_original_to: Vec<MailAddress>,
    x_forwarded_to: Vec<MailAddress>,
    parts: Vec<MailPart>,
    body: Vec<u8>,
    multipart: bool,
}

impl ParsedMail {
    /// Parses a raw RFC 5322 byte stream.
    pub fn from_source(source: &[u8]) -> Self {
        let Some(msg) = MessageParser::default().parse(source) else {
            return Self {
                raw_source: source.to_vec(),
                headers: Vec::new(),
                content_type: "text/plain".into(),
                charset: None,
                text_body: Some(String::from_utf8_lossy(source).into_owned()),
                html_body: None,
                message_id: None,
                in_reply_to: Vec::new(),
                references: Vec::new(),
                subject: None,
                from: Vec::new(),
                reply_to: Vec::new(),
                to: Vec::new(),
                cc: Vec::new(),
                bcc: Vec::new(),
                x_original_to: Vec::new(),
                x_forwarded_to: Vec::new(),
                parts: Vec::new(),
                body: source.to_vec(),
                multipart: false,
            };
        };

        let headers: Vec<(String, String)> = msg.headers_raw().map(|(k, v)| (k.to_string(), unfold_header(v))).collect();
        let (content_type, charset) = extract_content_type(msg.content_type());
        let multipart = msg.root_part().is_multipart();

        let text_body = msg.text_bodies().find_map(|p| match &p.body {
            PartType::Text(t) => Some(t.to_string()),
            _ => None,
        });
        let html_body = msg.html_bodies().find_map(|p| match &p.body {
            PartType::Html(h) => Some(h.to_string()),
            _ => None,
        });

        let parts: Vec<MailPart> = msg.parts.iter().skip(usize::from(multipart)).filter(|p| !p.is_multipart()).map(part_from_mp).collect();
        let body = if multipart { Vec::new() } else { msg.root_part().contents().to_vec() };

        Self {
            raw_source: source.to_vec(),
            headers,
            content_type,
            charset,
            text_body,
            html_body,
            message_id: msg.message_id().map(str::to_string),
            in_reply_to: text_list_from_hv(msg.in_reply_to()),
            references: text_list_from_hv(msg.references()),
            subject: msg.subject().map(str::to_string),
            from: msg.from().map_or_default(addresses_from_mp),
            reply_to: msg.reply_to().map_or_default(addresses_from_mp),
            to: msg.all_to().flat_map(addresses_from_mp).collect(),
            cc: msg.all_cc().flat_map(addresses_from_mp).collect(),
            bcc: msg.all_bcc().flat_map(addresses_from_mp).collect(),
            x_original_to: custom_addresses(&msg, "X-Original-To"),
            x_forwarded_to: custom_addresses(&msg, "X-Forwarded-To"),
            parts,
            body,
            multipart,
        }
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }

    pub fn headers_named(&self, name: &str) -> Vec<&str> {
        self.headers.iter().filter(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str()).collect()
    }

    /// `Message-ID` without surrounding angle brackets.
    pub fn message_id(&self) -> Option<&str> {
        self.message_id.as_deref()
    }

    pub fn in_reply_to(&self) -> &[String] {
        &self.in_reply_to
    }

    pub fn references(&self) -> &[String] {
        &self.references
    }

    pub fn subject(&self) -> Option<&str> {
        self.subject.as_deref()
    }

    pub fn date(&self) -> Option<&str> {
        self.header("Date")
    }

    pub fn from_addresses(&self) -> &[MailAddress] {
        &self.from
    }

    pub fn from(&self) -> Vec<&str> {
        self.from.iter().map(|a| a.address.as_str()).collect()
    }

    pub fn reply_to_addresses(&self) -> &[MailAddress] {
        &self.reply_to
    }

    pub fn to_addresses(&self) -> &[MailAddress] {
        &self.to
    }

    pub fn to(&self) -> Vec<&str> {
        self.to.iter().map(|a| a.address.as_str()).collect()
    }

    pub fn cc_addresses(&self) -> &[MailAddress] {
        &self.cc
    }

    pub fn cc(&self) -> Vec<&str> {
        self.cc.iter().map(|a| a.address.as_str()).collect()
    }

    pub fn bcc_addresses(&self) -> &[MailAddress] {
        &self.bcc
    }

    pub fn bcc(&self) -> Vec<&str> {
        self.bcc.iter().map(|a| a.address.as_str()).collect()
    }

    pub fn x_original_to_addresses(&self) -> &[MailAddress] {
        &self.x_original_to
    }

    pub fn x_forwarded_to_addresses(&self) -> &[MailAddress] {
        &self.x_forwarded_to
    }

    /// All recipient `MailAddress` values in Rails order:
    /// `To`, `Cc`, `Bcc`, `X-Original-To`, `X-Forwarded-To`.
    pub fn recipients_addresses(&self) -> Vec<&MailAddress> {
        self.to.iter().chain(&self.cc).chain(&self.bcc).chain(&self.x_original_to).chain(&self.x_forwarded_to).collect()
    }

    /// All recipient email address strings (`Mail::Message#recipients`).
    pub fn recipients(&self) -> Vec<&str> {
        self.recipients_addresses().into_iter().map(|a| a.address.as_str()).collect()
    }

    pub fn is_multipart(&self) -> bool {
        self.multipart
    }

    pub fn parts(&self) -> &[MailPart] {
        &self.parts
    }

    pub fn text_body(&self) -> Option<&str> {
        self.text_body.as_deref()
    }

    pub fn html_body(&self) -> Option<&str> {
        self.html_body.as_deref()
    }

    pub fn decoded_body(&self) -> String {
        if self.multipart {
            self.text_body.clone().or_else(|| self.html_body.clone()).unwrap_or_default()
        } else {
            String::from_utf8_lossy(&self.body).into_owned()
        }
    }

    pub fn attachments(&self) -> Vec<&MailPart> {
        self.parts.iter().filter(|p| p.is_attachment()).collect()
    }

    pub fn part_by_cid(&self, cid: &str) -> Option<&MailPart> {
        let target = cid.trim().trim_start_matches("cid:").trim_matches(|c| c == '<' || c == '>');
        self.parts.iter().find(|p| p.content_id.as_deref().is_some_and(|c| c == target))
    }
}

/// A parsed `multipart/form-data` field (shared by Action Mailbox ingresses and the dev conductor).
#[derive(Clone, Debug)]
pub(crate) struct MultipartField {
    pub name: String,
    pub filename: Option<String>,
    pub content_type: Option<String>,
    pub body: Vec<u8>,
}

/// Parses an HTTP `multipart/form-data` body by delegating to `mail_parser`.
pub(crate) fn parse_multipart_form(content_type: &str, body: &[u8]) -> Vec<MultipartField> {
    let mut synthetic = Vec::with_capacity(content_type.len() + body.len() + 20);
    synthetic.extend_from_slice(b"Content-Type: ");
    synthetic.extend_from_slice(content_type.as_bytes());
    synthetic.extend_from_slice(b"\r\n\r\n");
    synthetic.extend_from_slice(body);

    let Some(msg) = MessageParser::default().parse(&synthetic) else {
        return Vec::new();
    };
    msg.parts
        .iter()
        .skip(1)
        .filter_map(|part| {
            let disp = part.content_disposition()?;
            let name = disp.attribute("name")?.to_string();
            let filename = disp.attribute("filename").map(str::to_string);
            let ct = part.content_type().map(|c| format_ct(c));
            Some(MultipartField { name, filename, content_type: ct, body: part.contents().to_vec() })
        })
        .collect()
}

fn addresses_from_mp(addr: &Address<'_>) -> Vec<MailAddress> {
    addr.iter()
        .filter_map(|a| {
            let address = a.address.as_deref()?.trim();
            if address.is_empty() {
                return None;
            }
            let display_name = a.name.as_deref().map(str::trim).filter(|n| !n.is_empty()).map(str::to_string);
            Some(MailAddress { display_name, address: address.to_string() })
        })
        .collect()
}

fn custom_addresses(msg: &mail_parser::Message<'_>, header: &str) -> Vec<MailAddress> {
    msg.header_as(HeaderName::from(header), HeaderForm::Addresses).iter().filter_map(|v| v.as_address()).flat_map(addresses_from_mp).collect()
}

fn text_list_from_hv(hv: &mail_parser::HeaderValue<'_>) -> Vec<String> {
    hv.as_text_list().map_or_default(|l| l.iter().map(std::string::ToString::to_string).collect())
}

fn format_ct(ct: &ContentType<'_>) -> String {
    match ct.subtype() {
        Some(sub) => format!("{}/{sub}", ct.ctype()).to_ascii_lowercase(),
        None => ct.ctype().to_ascii_lowercase(),
    }
}

fn extract_content_type(ct: Option<&ContentType<'_>>) -> (String, Option<String>) {
    match ct {
        Some(c) => (format_ct(c), c.attribute("charset").map(str::to_string)),
        None => ("text/plain".into(), None),
    }
}

fn part_from_mp(part: &MessagePart<'_>) -> MailPart {
    let (content_type, charset) = extract_content_type(part.content_type());
    let disp = part.content_disposition();
    let content_disposition = disp.map(|d| d.ctype().to_ascii_lowercase());
    let filename = disp.and_then(|d| d.attribute("filename")).or_else(|| part.content_type().and_then(|c| c.attribute("name"))).map(str::to_string);
    let content_id = part.content_id().map(|c| c.trim().trim_matches(|ch| ch == '<' || ch == '>').to_string());
    MailPart { content_type, charset, content_disposition, filename, content_id, body: part.contents().to_vec() }
}

fn unfold_header(raw: &str) -> String {
    raw.replace("\r\n", "\n").lines().map(str::trim).filter(|l| !l.is_empty()).collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn email_address_with_name_quotes_special_chars() {
        assert_eq!(email_address_with_name("user@example.com", Some("Jane Doe")), "Jane Doe <user@example.com>");
        assert_eq!(email_address_with_name("user@example.com", Some("Doe, Jane")), "\"Doe, Jane\" <user@example.com>");
        assert_eq!(email_address_with_name("user@example.com", None), "user@example.com");
    }

    #[test]
    fn parses_addresses_recipients_and_multipart_attachments() {
        let raw = concat!(
            "From: =?UTF-8?B?SsO8cmdlbg==?= <jurgen@example.com>\r\n",
            "To: \"Support, Team\" <support@example.com>, billing@example.com\r\n",
            "Cc: cc@example.com\r\n",
            "Bcc: secret@example.com\r\n",
            "X-Original-To: orig@example.com\r\n",
            "X-Forwarded-To: fwd@example.com\r\n",
            "Message-ID: <abc-123@example.com>\r\n",
            "In-Reply-To: <prev-1@example.com>\r\n",
            "Subject: =?UTF-8?Q?Hello_=E2=9C=93?=\r\n",
            "Content-Type: multipart/mixed; boundary=\"mix\"\r\n",
            "\r\n",
            "--mix\r\n",
            "Content-Type: multipart/alternative; boundary=\"alt\"\r\n",
            "\r\n",
            "--alt\r\n",
            "Content-Type: text/plain; charset=utf-8\r\n",
            "Content-Transfer-Encoding: quoted-printable\r\n",
            "\r\n",
            "Hello=20World=0A\r\n",
            "--alt\r\n",
            "Content-Type: text/html; charset=utf-8\r\n",
            "\r\n",
            "<p>Hello <b>World</b></p>\r\n",
            "--alt--\r\n",
            "--mix\r\n",
            "Content-Type: text/plain; name=\"note.txt\"\r\n",
            "Content-Disposition: attachment; filename=\"note.txt\"\r\n",
            "Content-Transfer-Encoding: base64\r\n",
            "\r\n",
            "SGVsbG8gYXR0YWNobWVudCE=\r\n",
            "--mix--\r\n",
        );

        let mail = ParsedMail::from_source(raw.as_bytes());
        assert_eq!(mail.message_id(), Some("abc-123@example.com"));
        assert_eq!(mail.in_reply_to(), &["prev-1@example.com"]);
        assert_eq!(mail.subject(), Some("Hello ✓"));
        assert_eq!(mail.from_addresses()[0].display_name.as_deref(), Some("Jürgen"));
        assert_eq!(mail.from(), vec!["jurgen@example.com"]);
        assert_eq!(
            mail.recipients(),
            vec!["support@example.com", "billing@example.com", "cc@example.com", "secret@example.com", "orig@example.com", "fwd@example.com"]
        );
        assert_eq!(mail.text_body().unwrap().trim(), "Hello World");
        assert_eq!(mail.html_body().unwrap().trim(), "<p>Hello <b>World</b></p>");
        let atts = mail.attachments();
        assert_eq!(atts.len(), 1);
        assert_eq!(atts[0].filename.as_deref(), Some("note.txt"));
        assert_eq!(atts[0].decoded_text(), "Hello attachment!");
    }
}
