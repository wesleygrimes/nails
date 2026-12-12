//! Core Action Mailer domain types: [`Mail`], [`Message`], [`Attachment`],
//! [`Collector`], [`MailerDefaults`], [`DeliveryOptions`], and RFC 5322 rendering.

use std::fmt;
use std::time::Duration;

use lettre::message::header::{ContentTransferEncoding, ContentType, Header, HeaderName, HeaderValue};
use lettre::message::{MultiPart, SinglePart};
use minijinja::Value;
use serde::{Deserialize, Serialize};

use crate::DateTime;
use crate::error::{Error, Result};
use crate::jobs::Job;

/// Errors produced by Action Mailer (`ActionMailer::*`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MailError {
    AlreadyProcessed(String),
    InvalidDeliveryMethod(String),
    LateAttachment(String),
    UnknownMailer(String),
    MissingTemplate(String),
    Delivery(String),
    InvalidMessage(String),
}

impl MailError {
    pub fn class_name(&self) -> &'static str {
        match self {
            Self::MissingTemplate(_) => "ActionView::MissingTemplate",
            Self::AlreadyProcessed(_) | Self::InvalidDeliveryMethod(_) | Self::LateAttachment(_) => "RuntimeError",
            Self::UnknownMailer(_) => "ActionMailer::UnknownMailerError",
            Self::Delivery(_) => "ActionMailer::DeliveryError",
            Self::InvalidMessage(_) => "Mail::Field::ParseError",
        }
    }
}

impl fmt::Display for MailError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyProcessed(m)
            | Self::InvalidDeliveryMethod(m)
            | Self::LateAttachment(m)
            | Self::UnknownMailer(m)
            | Self::MissingTemplate(m)
            | Self::Delivery(m)
            | Self::InvalidMessage(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for MailError {}

/// Default MIME part ordering matching `ActionMailer::Base.default_params[:parts_order]`.
pub const DEFAULT_PARTS_ORDER: &[&str] = &["text/plain", "text/enriched", "text/html"];

/// Default headers and rendering options (`default from: ..., reply_to: ...`).
#[derive(Clone, Debug, Default)]
pub struct MailerDefaults {
    pub from: Option<String>,
    pub reply_to: Option<String>,
    pub sender: Option<String>,
    pub return_path: Option<String>,
    pub to: Vec<String>,
    pub cc: Vec<String>,
    pub bcc: Vec<String>,
    pub subject: Option<String>,
    pub charset: Option<String>,
    pub content_type: Option<String>,
    pub mime_version: Option<String>,
    pub parts_order: Option<Vec<String>>,
    pub headers: Vec<(String, String)>,
}

impl MailerDefaults {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from(mut self, address: impl Into<String>) -> Self {
        self.from = Some(address.into());
        self
    }

    pub fn reply_to(mut self, address: impl Into<String>) -> Self {
        self.reply_to = Some(address.into());
        self
    }

    pub fn sender(mut self, address: impl Into<String>) -> Self {
        self.sender = Some(address.into());
        self
    }

    pub fn return_path(mut self, address: impl Into<String>) -> Self {
        self.return_path = Some(address.into());
        self
    }

    pub fn to(mut self, address: impl Into<String>) -> Self {
        self.to.push(address.into());
        self
    }

    pub fn cc(mut self, address: impl Into<String>) -> Self {
        self.cc.push(address.into());
        self
    }

    pub fn bcc(mut self, address: impl Into<String>) -> Self {
        self.bcc.push(address.into());
        self
    }

    pub fn subject(mut self, subject: impl Into<String>) -> Self {
        self.subject = Some(subject.into());
        self
    }

    pub fn charset(mut self, charset: impl Into<String>) -> Self {
        self.charset = Some(charset.into());
        self
    }

    pub fn content_type(mut self, ct: impl Into<String>) -> Self {
        self.content_type = Some(ct.into());
        self
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    pub fn parts_order<I, S>(mut self, order: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.parts_order = Some(order.into_iter().map(Into::into).collect());
        self
    }
}

/// `ActionMailer::MessageDelivery#deliver_later(wait:, wait_until:, queue:, priority:)`.
#[derive(Clone, Debug, Default)]
pub struct DeliveryOptions {
    pub wait: Option<Duration>,
    pub wait_until: Option<DateTime>,
    pub queue: Option<String>,
    pub priority: Option<i32>,
}

impl DeliveryOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn wait(mut self, duration: Duration) -> Self {
        self.wait = Some(duration);
        self
    }

    pub fn wait_until(mut self, at: DateTime) -> Self {
        self.wait_until = Some(at);
        self
    }

    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }

    pub fn priority(mut self, priority: i32) -> Self {
        self.priority = Some(priority);
        self
    }

    pub(crate) fn apply_to<J: Job>(&self, job: J) -> crate::jobs::JobBuilder<J> {
        let mut b = job.set();
        if let Some(wait) = self.wait {
            b = b.wait(wait);
        }
        if let Some(at) = self.wait_until {
            b = b.wait_until(at);
        }
        if let Some(queue) = &self.queue {
            b = b.queue(queue.clone());
        }
        if let Some(priority) = self.priority {
            b = b.priority(priority);
        }
        b
    }
}

/// An explicit MIME part added via [`Collector`] (`mail.format(|f| ...)`).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct CustomPart {
    pub content_type: String,
    pub body: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub charset: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_transfer_encoding: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub headers: Vec<(String, String)>,
}

impl CustomPart {
    pub fn new(content_type: impl Into<String>, body: impl Into<String>) -> Self {
        Self { content_type: content_type.into(), body: body.into(), charset: None, content_transfer_encoding: None, headers: Vec::new() }
    }
}

/// `ActionMailer::Collector`: collects explicit MIME parts inside `Mail::format(|format| ...)`.
#[derive(Clone, Debug, Default)]
pub struct Collector {
    pub(crate) parts: Vec<CollectedPart>,
}

#[derive(Clone, Debug)]
pub(crate) struct CollectedPart {
    pub(crate) format: String,
    pub(crate) content_type: String,
    pub(crate) body: Option<String>,
    pub(crate) template: Option<String>,
    pub(crate) content_transfer_encoding: Option<String>,
    pub(crate) headers: Vec<(String, String)>,
}

impl Collector {
    fn push(&mut self, format: impl Into<String>, content_type: impl Into<String>, body: Option<String>, template: Option<String>) -> &mut Self {
        self.parts.push(CollectedPart {
            format: format.into(),
            content_type: content_type.into(),
            body,
            template,
            content_transfer_encoding: None,
            headers: Vec::new(),
        });
        self
    }

    pub fn text(&mut self) -> &mut Self {
        self.push("text", "text/plain", None, None)
    }

    pub fn text_body(&mut self, body: impl Into<String>) -> &mut Self {
        self.push("text", "text/plain", Some(body.into()), None)
    }

    pub fn text_template(&mut self, template: impl Into<String>) -> &mut Self {
        self.push("text", "text/plain", None, Some(template.into()))
    }

    pub fn html(&mut self) -> &mut Self {
        self.push("html", "text/html", None, None)
    }

    pub fn html_body(&mut self, body: impl Into<String>) -> &mut Self {
        self.push("html", "text/html", Some(body.into()), None)
    }

    pub fn html_template(&mut self, template: impl Into<String>) -> &mut Self {
        self.push("html", "text/html", None, Some(template.into()))
    }

    pub fn custom(&mut self, content_type: impl Into<String>, body: impl Into<String>) -> &mut Self {
        let ct = content_type.into();
        self.push(ct.clone(), ct, Some(body.into()), None)
    }

    pub fn content_transfer_encoding(&mut self, encoding: impl Into<String>) -> &mut Self {
        if let Some(last) = self.parts.last_mut() {
            last.content_transfer_encoding = Some(encoding.into());
        }
        self
    }

    pub fn part_header(&mut self, name: impl Into<String>, value: impl Into<String>) -> &mut Self {
        if let Some(last) = self.parts.last_mut() {
            last.headers.push((name.into(), value.into()));
        }
        self
    }
}

/// `attachments["invoice.pdf"] = bytes`. An inline attachment's Content-ID defaults
/// to its filename, so HTML templates show it with `<img src="cid:logo.png">`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Attachment {
    pub filename: String,
    pub content_type: String,
    #[serde(with = "base64_bytes")]
    pub body: Vec<u8>,
    #[serde(default)]
    pub inline: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_id: Option<String>,
}

mod base64_bytes {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD as B64;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&B64.encode(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        B64.decode(String::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

impl Attachment {
    pub fn new(filename: impl Into<String>, body: impl Into<Vec<u8>>) -> Self {
        let filename = filename.into();
        let content_type = mime_guess::from_path(&filename).first_or_octet_stream().to_string();
        Self { filename, content_type, body: body.into(), inline: false, content_id: None }
    }

    pub fn inline(filename: impl Into<String>, body: impl Into<Vec<u8>>) -> Self {
        let mut att = Self::new(filename, body);
        att.inline = true;
        att
    }

    pub fn with_content_type(mut self, content_type: impl Into<String>) -> Self {
        self.content_type = content_type.into();
        self
    }

    pub fn with_content_id(mut self, cid: impl Into<String>) -> Self {
        self.content_id = Some(cid.into().trim_matches(|c| c == '<' || c == '>').to_string());
        self
    }

    pub fn cid(&self) -> &str {
        self.content_id.as_deref().unwrap_or(&self.filename)
    }

    /// `attachments['logo.png'].url` -> `"cid:<content_id>"`.
    pub fn url(&self) -> String {
        format!("cid:{}", self.cid())
    }

    fn part(&self) -> SinglePart {
        let ct = ContentType::parse(&self.content_type).or_else(|_| ContentType::parse("application/octet-stream")).unwrap_or(ContentType::TEXT_PLAIN);
        let att = if self.inline {
            lettre::message::Attachment::new_inline_with_name(self.cid().to_string(), self.filename.clone())
        } else {
            lettre::message::Attachment::new(self.filename.clone())
        };
        att.body(self.body.clone(), ct)
    }
}

#[derive(Clone, Debug, Default)]
enum LayoutChoice {
    #[default]
    Default,
    Named(String),
    None,
}

#[derive(Clone, Debug)]
enum MailBody {
    Template { default: String, path: Option<String>, name: Option<String> },
    Inline(String),
    Parts { template: String, collector: Collector },
}

/// `mail(to:, subject:, ...)`: an unrendered outbound message.
#[derive(Clone, Debug)]
pub struct Mail {
    body_mode: MailBody,
    layout: LayoutChoice,
    to: Vec<String>,
    cc: Vec<String>,
    bcc: Vec<String>,
    from: Option<String>,
    sender: Option<String>,
    return_path: Option<String>,
    reply_to: Option<String>,
    subject: Option<String>,
    date: Option<String>,
    charset: Option<String>,
    content_type: Option<String>,
    mime_version: Option<String>,
    parts_order: Option<Vec<String>>,
    headers: Vec<(String, String)>,
    locals: Value,
    attachments: Vec<Attachment>,
    delivery_method: Option<String>,
    mailer_class: Option<String>,
}

impl Mail {
    /// `Mail::new("user_mailer/welcome")` renders `app/views/user_mailer/welcome.*`.
    pub fn new(template: &str) -> Self {
        Self {
            body_mode: MailBody::Template { default: template.to_string(), path: None, name: None },
            layout: LayoutChoice::Default,
            to: Vec::new(),
            cc: Vec::new(),
            bcc: Vec::new(),
            from: None,
            sender: None,
            return_path: None,
            reply_to: None,
            subject: None,
            date: None,
            charset: None,
            content_type: None,
            mime_version: None,
            parts_order: None,
            headers: Vec::new(),
            locals: Value::from(()),
            attachments: Vec::new(),
            delivery_method: None,
            mailer_class: None,
        }
    }

    /// `mail(body: "...")`: an inline message without template lookup.
    pub fn inline_body(body: impl Into<String>) -> Self {
        Self::new("").body(body)
    }

    pub fn to(mut self, address: impl AsRef<str>) -> Self {
        if !address.as_ref().trim().is_empty() {
            self.to.push(address.as_ref().to_string());
        }
        self
    }

    pub fn to_all<I, S>(mut self, addresses: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        for a in addresses {
            self = self.to(a);
        }
        self
    }

    pub fn cc(mut self, address: impl AsRef<str>) -> Self {
        if !address.as_ref().trim().is_empty() {
            self.cc.push(address.as_ref().to_string());
        }
        self
    }

    pub fn cc_all<I, S>(mut self, addresses: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        for a in addresses {
            self = self.cc(a);
        }
        self
    }

    pub fn bcc(mut self, address: impl AsRef<str>) -> Self {
        if !address.as_ref().trim().is_empty() {
            self.bcc.push(address.as_ref().to_string());
        }
        self
    }

    pub fn bcc_all<I, S>(mut self, addresses: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        for a in addresses {
            self = self.bcc(a);
        }
        self
    }

    pub fn from(mut self, address: impl Into<String>) -> Self {
        self.from = Some(address.into());
        self
    }

    pub fn sender(mut self, address: impl Into<String>) -> Self {
        self.sender = Some(address.into());
        self
    }

    pub fn return_path(mut self, address: impl Into<String>) -> Self {
        self.return_path = Some(address.into());
        self
    }

    pub fn reply_to(mut self, address: impl Into<String>) -> Self {
        self.reply_to = Some(address.into());
        self
    }

    /// Defaults to `<mailer_scope>.<action>.subject` from I18n, then the humanized action name.
    pub fn subject(mut self, subject: impl Into<String>) -> Self {
        self.subject = Some(subject.into());
        self
    }

    /// `ActionMailer::Base#default_i18n_subject`: translates `<mailer_scope>.<action>.subject`
    /// with interpolation variables, falling back to the humanized action name.
    pub fn default_i18n_subject(mut self, vars: &[(&str, &str)]) -> Self {
        let template = match &self.body_mode {
            MailBody::Template { default, path, name } => resolve_template(default, path.as_deref(), name.as_deref()).2,
            MailBody::Parts { template, .. } => template.clone(),
            MailBody::Inline(_) => String::new(),
        };
        self.subject = Some(i18n_subject_for(&template, vars));
        self
    }

    pub fn date(mut self, date: impl Into<String>) -> Self {
        self.date = Some(date.into());
        self
    }

    pub fn charset(mut self, charset: impl Into<String>) -> Self {
        self.charset = Some(charset.into());
        self
    }

    pub fn content_type(mut self, content_type: impl Into<String>) -> Self {
        self.content_type = Some(content_type.into());
        self
    }

    pub fn mime_version(mut self, mime_version: impl Into<String>) -> Self {
        self.mime_version = Some(mime_version.into());
        self
    }

    pub fn body(mut self, body: impl Into<String>) -> Self {
        self.body_mode = MailBody::Inline(body.into());
        self
    }

    pub fn template_path(mut self, path: impl Into<String>) -> Self {
        if let MailBody::Template { path: p, .. } = &mut self.body_mode {
            *p = Some(path.into());
        } else {
            self.body_mode = MailBody::Template { default: String::new(), path: Some(path.into()), name: None };
        }
        self
    }

    pub fn template_name(mut self, name: impl Into<String>) -> Self {
        if let MailBody::Template { name: n, .. } = &mut self.body_mode {
            *n = Some(name.into());
        } else {
            self.body_mode = MailBody::Template { default: String::new(), path: None, name: Some(name.into()) };
        }
        self
    }

    pub fn layout(mut self, layout: Option<&str>) -> Self {
        self.layout = match layout {
            Some(name) => LayoutChoice::Named(name.to_string()),
            None => LayoutChoice::None,
        };
        self
    }

    pub fn parts_order<I, S>(mut self, order: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.parts_order = Some(order.into_iter().map(Into::into).collect());
        self
    }

    pub fn format(mut self, f: impl FnOnce(&mut Collector)) -> Self {
        let (template, mut collector) = match self.body_mode {
            MailBody::Parts { template, collector } => (template, collector),
            MailBody::Template { default, path, name } => {
                let (_, _, full) = resolve_template(&default, path.as_deref(), name.as_deref());
                (full, Collector::default())
            }
            MailBody::Inline(_) => (String::new(), Collector::default()),
        };
        f(&mut collector);
        self.body_mode = MailBody::Parts { template, collector };
        self
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    pub fn headers<I, K, V>(mut self, headers: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        for (k, v) in headers {
            self.headers.push((k.into(), v.into()));
        }
        self
    }

    pub fn clear_header(mut self, name: &str) -> Self {
        self.headers.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
        self
    }

    pub fn with(mut self, locals: Value) -> Self {
        self.locals = locals;
        self
    }

    pub fn attach(mut self, filename: &str, body: impl Into<Vec<u8>>) -> Self {
        self.attachments.push(Attachment::new(filename, body));
        self
    }

    pub fn attach_inline(mut self, filename: &str, body: impl Into<Vec<u8>>) -> Self {
        self.attachments.push(Attachment::inline(filename, body));
        self
    }

    pub fn attach_with(mut self, attachment: Attachment) -> Self {
        self.attachments.push(attachment);
        self
    }

    pub fn delivery_method(mut self, method: impl Into<String>) -> Self {
        self.delivery_method = Some(method.into());
        self
    }

    pub(crate) fn template_is_empty(&self) -> bool {
        matches!(&self.body_mode, MailBody::Template { default, path: None, name: None } if default.is_empty())
    }

    pub(crate) fn has_explicit_layout(&self) -> bool {
        !matches!(self.layout, LayoutChoice::Default)
    }

    pub(crate) fn has_delivery_method(&self) -> bool {
        self.delivery_method.is_some()
    }

    pub(crate) fn mailer_class_name(mut self, name: impl Into<String>) -> Self {
        self.mailer_class = Some(name.into());
        self
    }

    pub(crate) fn apply_defaults(mut self, d: &MailerDefaults) -> Self {
        if self.from.is_none() {
            self.from.clone_from(&d.from);
        }
        if self.reply_to.is_none() {
            self.reply_to.clone_from(&d.reply_to);
        }
        if self.sender.is_none() {
            self.sender.clone_from(&d.sender);
        }
        if self.return_path.is_none() {
            self.return_path.clone_from(&d.return_path);
        }
        if self.to.is_empty() {
            self.to.clone_from(&d.to);
        }
        if self.cc.is_empty() {
            self.cc.clone_from(&d.cc);
        }
        if self.bcc.is_empty() {
            self.bcc.clone_from(&d.bcc);
        }
        if self.subject.is_none() {
            self.subject.clone_from(&d.subject);
        }
        if self.charset.is_none() {
            self.charset.clone_from(&d.charset);
        }
        if self.content_type.is_none() {
            self.content_type.clone_from(&d.content_type);
        }
        if self.mime_version.is_none() {
            self.mime_version.clone_from(&d.mime_version);
        }
        if self.parts_order.is_none() {
            self.parts_order.clone_from(&d.parts_order);
        }
        let mut merged: Vec<_> = d.headers.iter().filter(|(k, _)| !self.headers.iter().any(|(ek, _)| ek.eq_ignore_ascii_case(k))).cloned().collect();
        merged.extend(self.headers);
        self.headers = merged;
        self
    }

    /// Renders this mail into a [`Message`] using explicit defaults and delivery flags.
    pub(crate) fn render_with(&self, defaults: &MailerDefaults, perform_deliveries: bool) -> Result<Message> {
        let mail = self.clone().apply_defaults(defaults);
        let layout_opt = match &mail.layout {
            LayoutChoice::Default => Some("mailer"),
            LayoutChoice::Named(name) => Some(name.as_str()),
            LayoutChoice::None => None,
        };

        let mut html: Option<String> = None;
        let mut text: Option<String> = None;
        let mut custom_parts: Vec<CustomPart> = Vec::new();
        let mut explicit_ct = mail.content_type.clone();
        let (raw_template, subject_template): (String, String);

        match &mail.body_mode {
            MailBody::Parts { template, collector } => {
                let (dir, _, full_template) = resolve_template(template, None, None);
                raw_template = template.clone();
                subject_template = full_template.clone();
                for c in &collector.parts {
                    let rendered = if let Some(b) = &c.body {
                        b.clone()
                    } else {
                        let tpl = match &c.template {
                            Some(t) if t.contains('/') || dir.is_empty() => t.clone(),
                            Some(t) => format!("{dir}/{t}"),
                            None => full_template.clone(),
                        };
                        let fmt = if c.format == "text" { "text" } else { "html" };
                        crate::view::render_mail_with_layout(&tpl, fmt, layout_opt, &mail.locals)?
                            .ok_or_else(|| Error::Mailer(MailError::MissingTemplate(format!("Missing template {tpl}.{fmt}.jinja in app/views"))))?
                    };
                    if c.content_type == "text/html" && c.content_transfer_encoding.is_none() && c.headers.is_empty() && html.is_none() {
                        html = Some(rendered);
                    } else if c.content_type == "text/plain" && c.content_transfer_encoding.is_none() && c.headers.is_empty() && text.is_none() {
                        text = Some(rendered);
                    } else {
                        custom_parts.push(CustomPart {
                            content_type: c.content_type.clone(),
                            body: rendered,
                            charset: mail.charset.clone(),
                            content_transfer_encoding: c.content_transfer_encoding.clone(),
                            headers: c.headers.clone(),
                        });
                    }
                }
            }
            MailBody::Inline(body) => {
                raw_template = String::new();
                subject_template = String::new();
                let ct = explicit_ct.clone().unwrap_or_else(|| "text/plain".to_string());
                match ct.split(';').next().unwrap_or(&ct).trim().to_ascii_lowercase().as_str() {
                    "text/html" => html = Some(body.clone()),
                    "text/plain" => text = Some(body.clone()),
                    _ => custom_parts.push(CustomPart::new(ct, body.clone())),
                }
            }
            MailBody::Template { default, path, name } => {
                let (_, _, full_template) = resolve_template(default, path.as_deref(), name.as_deref());
                raw_template = default.clone();
                subject_template = full_template.clone();
                html = crate::view::render_mail_with_layout(&full_template, "html", layout_opt, &mail.locals)?;
                text = crate::view::render_mail_with_layout(&full_template, "text", layout_opt, &mail.locals)?;
                if html.is_none() && text.is_none() {
                    return Err(Error::Mailer(MailError::MissingTemplate(format!(
                        "Missing template {full_template}.html.jinja or {full_template}.text.jinja in app/views"
                    ))));
                }
            }
        }

        if explicit_ct.is_none() {
            let part_count = usize::from(html.is_some()) + usize::from(text.is_some()) + custom_parts.len();
            explicit_ct = Some(if !mail.attachments.is_empty() {
                if mail.attachments.iter().all(|a| a.inline) { "multipart/related".into() } else { "multipart/mixed".into() }
            } else if part_count > 1 {
                "multipart/alternative".into()
            } else if html.is_some() {
                "text/html".into()
            } else if let Some(first) = custom_parts.first() {
                first.content_type.clone()
            } else {
                "text/plain".into()
            });
        }

        let host = crate::app::current().map_or_else(|| "localhost".into(), |a| a.default_host.clone());
        let now =
            jiff::tz::Offset::UTC.to_timestamp(crate::now()).map_err(|e| Error::Mailer(MailError::InvalidMessage(format!("invalid UTC timestamp: {e}"))))?;
        let default_date = match mail.date {
            Some(date) => date,
            None => jiff::fmt::rfc2822::to_string(&now.to_zoned_datetime(jiff::tz::TimeZone::UTC))
                .map_err(|e| Error::Mailer(MailError::InvalidMessage(format!("invalid RFC 2822 date: {e}"))))?,
        };
        let mailer_label = mail.mailer_class.unwrap_or_else(|| {
            let (raw_mailer, raw_action) = raw_template.rsplit_once('/').unwrap_or(("", &raw_template));
            format!("{}#{raw_action}", cruet::to_pascal_case(raw_mailer))
        });

        let mut headers = mail.headers;
        if let Some(sender) = mail.sender
            && !headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("sender"))
        {
            headers.push(("Sender".into(), sender));
        }
        if let Some(mv) = mail.mime_version
            && mv != "1.0"
            && !headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("mime-version"))
        {
            headers.push(("MIME-Version".into(), mv));
        }

        Ok(Message {
            id: message_id(now.as_microsecond(), host.split(':').next().unwrap_or("localhost")),
            mailer: mailer_label,
            from: mail.from.or_else(|| std::env::var("MAIL_FROM").ok()).unwrap_or_else(|| "from@example.com".into()),
            to: mail.to,
            cc: mail.cc,
            bcc: mail.bcc,
            reply_to: mail.reply_to,
            subject: mail.subject.unwrap_or_else(|| i18n_subject_for(&subject_template, &[])),
            html,
            text,
            date: default_date,
            attachments: mail.attachments,
            headers,
            parts: custom_parts,
            return_path: mail.return_path,
            charset: mail.charset.unwrap_or_else(|| "UTF-8".into()),
            content_type: explicit_ct,
            parts_order: mail.parts_order.unwrap_or_else(default_parts_order),
            perform_deliveries,
            delivery_method: mail.delivery_method,
        })
    }
}

fn i18n_subject_for(template: &str, vars: &[(&str, &str)]) -> String {
    if template.is_empty() {
        return String::new();
    }
    let (mailer, action) = template.rsplit_once('/').unwrap_or(("", template));
    let scope = if mailer.is_empty() { action.to_string() } else { format!("{}.{action}", mailer.replace('/', ".")) };
    let mut builder = crate::i18n::translate("subject").scope(scope).default_text(crate::record::humanize(action));
    for (k, v) in vars {
        builder = builder.var(*k, *v);
    }
    builder.resolve()
}

fn resolve_template(default: &str, path: Option<&str>, name: Option<&str>) -> (String, String, String) {
    let (default_dir, default_action) = default.rsplit_once('/').unwrap_or(("", default));
    let dir = path.unwrap_or(default_dir);
    let action = name.unwrap_or(default_action);
    let full = if dir.is_empty() { action.to_string() } else { format!("{dir}/{action}") };
    (dir.to_string(), action.to_string(), full)
}

fn default_charset() -> String {
    "UTF-8".into()
}

fn default_parts_order() -> Vec<String> {
    DEFAULT_PARTS_ORDER.iter().map(|s| (*s).to_string()).collect()
}

fn default_true() -> bool {
    true
}

/// A rendered message, ready to deliver, intercept, observe, or inspect in tests.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Message {
    pub id: String,
    pub mailer: String,
    pub from: String,
    pub to: Vec<String>,
    pub cc: Vec<String>,
    pub bcc: Vec<String>,
    pub reply_to: Option<String>,
    pub subject: String,
    pub html: Option<String>,
    pub text: Option<String>,
    pub date: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<Attachment>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub headers: Vec<(String, String)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parts: Vec<CustomPart>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub return_path: Option<String>,
    #[serde(default = "default_charset")]
    pub charset: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(default = "default_parts_order")]
    pub parts_order: Vec<String>,
    #[serde(default = "default_true")]
    pub perform_deliveries: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_method: Option<String>,
}

impl Default for Message {
    fn default() -> Self {
        Self {
            id: String::new(),
            mailer: String::new(),
            from: "from@example.com".into(),
            to: Vec::new(),
            cc: Vec::new(),
            bcc: Vec::new(),
            reply_to: None,
            subject: String::new(),
            html: None,
            text: None,
            date: String::new(),
            attachments: Vec::new(),
            headers: Vec::new(),
            parts: Vec::new(),
            return_path: None,
            charset: default_charset(),
            content_type: None,
            parts_order: default_parts_order(),
            perform_deliveries: true,
            delivery_method: None,
        }
    }
}

impl Message {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }

    pub fn headers_named(&self, name: &str) -> Vec<&str> {
        self.headers.iter().filter(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str()).collect()
    }

    pub fn set_header(&mut self, name: impl Into<String>, value: impl Into<String>) {
        let name = name.into();
        self.headers.retain(|(k, _)| !k.eq_ignore_ascii_case(&name));
        self.headers.push((name, value.into()));
    }

    pub fn add_header(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.headers.push((name.into(), value.into()));
    }

    pub fn remove_header(&mut self, name: &str) {
        self.headers.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
    }

    /// Envelope sender address: `return_path`, else `Sender` header, else `from`.
    pub fn envelope_from(&self) -> &str {
        self.return_path.as_deref().or_else(|| self.header("sender")).unwrap_or(&self.from)
    }

    pub(crate) fn file_id(&self) -> String {
        self.id.split('@').next().unwrap_or(&self.id).replace('.', "-")
    }

    pub fn part_mime_types(&self) -> Vec<String> {
        let mut types = Vec::new();
        if self.text.is_some() {
            types.push("text/plain".into());
        }
        if self.html.is_some() {
            types.push("text/html".into());
        }
        for ct in self.parts.iter().map(|p| &p.content_type).chain(self.attachments.iter().map(|a| &a.content_type)) {
            types.push(ct.split(';').next().unwrap_or(ct).trim().to_ascii_lowercase());
        }
        types
    }

    pub fn part_body(&self, content_type: &str) -> Option<String> {
        let mime = normalize_part_mime(content_type);
        if mime == "text/plain"
            && let Some(t) = &self.text
        {
            return Some(t.clone());
        }
        if mime == "text/html"
            && let Some(h) = &self.html
        {
            return Some(h.clone());
        }
        self.parts.iter().find(|p| p.content_type.split(';').next().unwrap_or("").trim().eq_ignore_ascii_case(mime)).map(|p| p.body.clone()).or_else(|| {
            self.attachments
                .iter()
                .find(|a| a.content_type.split(';').next().unwrap_or("").trim().eq_ignore_ascii_case(mime))
                .map(|a| String::from_utf8_lossy(&a.body).into_owned())
        })
    }

    /// The RFC 5322 message, for SMTP or saving as `.eml`.
    pub fn to_lettre(&self) -> Result<lettre::Message> {
        let addr = |a: &str| a.parse::<lettre::message::Mailbox>().map_err(|e| Error::Mailer(MailError::InvalidMessage(format!("invalid address {a:?}: {e}"))));
        let mut b = lettre::Message::builder().message_id(Some(format!("<{}>", self.id))).from(addr(&self.from)?).subject(self.subject.clone());
        if let Ok(zoned) = jiff::fmt::rfc2822::parse(&self.date)
            && let Ok(st) = std::time::SystemTime::try_from(zoned.timestamp())
        {
            b = b.date(st);
        }
        let mut envelope_to: Vec<lettre::Address> = Vec::new();
        for a in &self.to {
            let mbox = addr(a)?;
            envelope_to.push(mbox.email.clone());
            b = b.to(mbox);
        }
        for a in &self.cc {
            let mbox = addr(a)?;
            envelope_to.push(mbox.email.clone());
            b = b.cc(mbox);
        }
        for a in &self.bcc {
            let mbox = addr(a)?;
            envelope_to.push(mbox.email.clone());
            b = b.bcc(mbox);
        }
        if let Some(rp) = self.return_path.as_deref().map(str::trim).filter(|s| !s.is_empty())
            && !envelope_to.is_empty()
        {
            let rp_addr = addr(rp)?.email;
            let envelope = lettre::address::Envelope::new(Some(rp_addr), envelope_to)
                .map_err(|e| Error::Mailer(MailError::InvalidMessage(format!("invalid SMTP envelope: {e}"))))?;
            b = b.envelope(envelope);
        }
        if let Some(r) = &self.reply_to {
            b = b.reply_to(addr(r)?);
        }
        for (name, value) in &self.headers {
            if matches!(
                name.to_ascii_lowercase().as_str(),
                "from" | "to" | "cc" | "bcc" | "reply-to" | "subject" | "date" | "message-id" | "content-type" | "mime-version"
            ) {
                continue;
            }
            let header_name =
                HeaderName::new_from_ascii(name.clone()).map_err(|e| Error::Mailer(MailError::InvalidMessage(format!("invalid header name {name:?}: {e}"))))?;
            b = b.raw_header(HeaderValue::new(header_name, value.clone()));
        }

        let mut body_parts: Vec<(String, Part)> = Vec::new();
        if let Some(text) = &self.text {
            body_parts.push(("text/plain".into(), Part::Single(SinglePart::plain(text.clone()))));
        }
        let (inline, attached): (Vec<_>, Vec<_>) = self.attachments.iter().partition(|a| a.inline);
        if let Some(html) = &self.html {
            let html_part = if inline.is_empty() {
                Part::Single(SinglePart::html(html.clone()))
            } else {
                Part::Multi(inline.iter().fold(MultiPart::related().singlepart(SinglePart::html(html.clone())), |m, a| m.singlepart(a.part())))
            };
            body_parts.push(("text/html".into(), html_part));
        }
        for cp in &self.parts {
            let mut sp = SinglePart::builder().header(ContentType::parse(&cp.content_type).unwrap_or(ContentType::TEXT_PLAIN));
            if let Some(cte) = cp.content_transfer_encoding.as_deref().and_then(|e| match e.trim().to_ascii_lowercase().as_str() {
                "base64" => Some(ContentTransferEncoding::Base64),
                "quoted-printable" => Some(ContentTransferEncoding::QuotedPrintable),
                "7bit" => Some(ContentTransferEncoding::SevenBit),
                "8bit" => Some(ContentTransferEncoding::EightBit),
                "binary" => Some(ContentTransferEncoding::Binary),
                _ => None,
            }) {
                sp = sp.header(cte);
            }
            for (name, value) in &cp.headers {
                if matches!(name.to_ascii_lowercase().as_str(), "content-type" | "content-transfer-encoding") {
                    continue;
                }
                let header_name = HeaderName::new_from_ascii(name.clone())
                    .map_err(|e| Error::Mailer(MailError::InvalidMessage(format!("invalid part header name {name:?}: {e}"))))?;
                sp = sp.header(RawPartHeader(HeaderValue::new(header_name, value.clone())));
            }
            let base = cp.content_type.split(';').next().unwrap_or(&cp.content_type).trim().to_ascii_lowercase();
            body_parts.push((base, Part::Single(sp.body(cp.body.clone()))));
        }

        let rank = |mime: &str| self.parts_order.iter().position(|p| p.eq_ignore_ascii_case(mime)).unwrap_or(self.parts_order.len());
        body_parts.sort_by_key(|(mime, _)| rank(mime));
        let orphan_inlines: Vec<&Attachment> = if self.html.is_none() { inline } else { Vec::new() };

        let body_tree = match body_parts.len() {
            0 => None,
            1 => body_parts.into_iter().next().map(|(_, p)| p),
            _ => Some(Part::Multi(body_parts.into_iter().fold(MultiPart::alternative().build(), |alt, (_, p)| p.add_to(alt)))),
        };

        if attached.is_empty() && orphan_inlines.is_empty() {
            let tree = body_tree.ok_or_else(|| Error::Mailer(MailError::InvalidMessage("message has no body".into())))?;
            return match tree {
                Part::Single(sp) => b.singlepart(sp),
                Part::Multi(mp) => b.multipart(mp),
            }
            .map_err(|e| Error::Mailer(MailError::InvalidMessage(format!("could not build message: {e}"))));
        }

        let mut container = if attached.is_empty() && !orphan_inlines.is_empty() { MultiPart::related().build() } else { MultiPart::mixed().build() };
        if let Some(tree) = body_tree {
            container = tree.add_to(container);
        }
        for a in orphan_inlines.into_iter().chain(attached) {
            container = container.singlepart(a.part());
        }
        b.multipart(container).map_err(|e| Error::Mailer(MailError::InvalidMessage(format!("could not build message: {e}"))))
    }

    /// Serializes this message to RFC 5322 bytes (omitting `Bcc:` headers).
    pub fn to_rfc822(&self) -> Result<Vec<u8>> {
        Ok(self.to_lettre()?.formatted())
    }

    /// Serializes this message to RFC 5322 bytes while preserving `Bcc:` headers
    /// (used by the Action Mailbox Conductor and test helpers).
    pub fn to_rfc822_with_bcc(&self) -> Result<Vec<u8>> {
        let mut raw = self.to_rfc822()?;
        if !self.bcc.is_empty() {
            let mut prefixed = format!("Bcc: {}\r\n", self.bcc.join(", ")).into_bytes();
            prefixed.extend_from_slice(&raw);
            raw = prefixed;
        }
        Ok(raw)
    }
}

pub(crate) fn normalize_part_mime(content_type: &str) -> &str {
    match content_type.trim().to_ascii_lowercase().as_str() {
        "text" | "plain" | "txt" => "text/plain",
        "html" => "text/html",
        "xml" => "application/xml",
        "json" => "application/json",
        _ => content_type,
    }
}

/// Adapter so arbitrary validated `(name, value)` headers can be attached to a `lettre::SinglePartBuilder`.
#[derive(Clone)]
struct RawPartHeader(HeaderValue);

impl Header for RawPartHeader {
    fn name() -> HeaderName {
        HeaderName::new_from_ascii_str("X-Part-Header")
    }

    fn parse(_s: &str) -> std::result::Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Err("RawPartHeader is write-only".into())
    }

    fn display(&self) -> HeaderValue {
        self.0.clone()
    }
}

enum Part {
    Single(SinglePart),
    Multi(MultiPart),
}

impl Part {
    fn add_to(self, multipart: MultiPart) -> MultiPart {
        match self {
            Self::Single(p) => multipart.singlepart(p),
            Self::Multi(p) => multipart.multipart(p),
        }
    }
}

/// Unique Message-ID even when two mails render within the same microsecond.
pub(crate) fn message_id(timestamp_micros: i64, host: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    format!("{timestamp_micros}.{}.nails@{host}.mail", SEQ.fetch_add(1, Ordering::Relaxed))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_ids_are_unique_within_the_same_microsecond() {
        assert_ne!(message_id(1, "localhost"), message_id(1, "localhost"));
    }

    // Rails: ActionMailer::Base#mail (body:, content_type:, headers:, parts_order:)
    // https://api.rubyonrails.org/v8.1.0/classes/ActionMailer/Base.html#method-i-mail
    #[test]
    fn inline_body_custom_headers_and_collector_parts() {
        let msg = Mail::inline_body("Plain hello")
            .from("sender@example.com")
            .to("ada@example.com")
            .subject("Greetings")
            .header("X-Custom", "42")
            .header("In-Reply-To", "<prev@example.com>")
            .render_with(&MailerDefaults::default(), true)
            .unwrap();
        assert_eq!(msg.text.as_deref(), Some("Plain hello"));
        assert_eq!(msg.header("x-custom"), Some("42"));
        let eml = String::from_utf8(msg.to_rfc822().unwrap()).unwrap();
        assert!(eml.contains("X-Custom: 42"), "{eml}");
        assert!(eml.contains("In-Reply-To: <prev@example.com>"), "{eml}");

        let multi = Mail::new("custom/invite")
            .from("support@example.com")
            .return_path("bounces@example.com")
            .to("ada@example.com")
            .format(|f| {
                f.html_body("<h1>Hi</h1>").text_body("Hi").custom("text/calendar", "BEGIN:VCALENDAR\r\nEND:VCALENDAR").part_header("X-Part-Tag", "cal-v1");
            })
            .render_with(&MailerDefaults::default(), true)
            .unwrap();
        let lettre_msg = multi.to_lettre().unwrap();
        assert_eq!(lettre_msg.envelope().from().map(ToString::to_string).as_deref(), Some("bounces@example.com"));
        let eml = String::from_utf8(multi.to_rfc822().unwrap()).unwrap();
        assert!(eml.contains("text/plain") && eml.contains("text/html") && eml.contains("text/calendar"), "{eml}");
        assert!(eml.contains("X-Part-Tag: cal-v1"), "{eml}");
        assert!(eml.find("text/plain").unwrap() < eml.find("text/html").unwrap(), "{eml}");
    }
}
