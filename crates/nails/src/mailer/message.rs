//! `Mail`, `Message`, `Attachment`, `Collector`, and RFC 5322 serialization for Action Mailer.

use std::collections::BTreeMap;
use std::fmt;
use std::time::{Duration, Instant};

use jiff::SignedDuration;
use lettre::message::header::{ContentType, HeaderName, HeaderValue};
use lettre::message::{MultiPart, SinglePart};
use minijinja::Value;
use serde::{Deserialize, Serialize};

use crate::DateTime;
use crate::error::{Error, Result};
use crate::jobs::Job;
use crate::mailer::delivery::{deliver_message, resolve_default_options};

/// Errors produced by Action Mailer (`ActionMailer::*`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MailError {
    /// Accessing a `MessageDelivery` before calling `deliver_later`.
    AlreadyProcessed(String),
    /// Unknown or nil delivery method.
    InvalidDeliveryMethod(String),
    /// Adding attachments after `mail` was already called (`LateAttachmentsProxy`).
    LateAttachment(String),
    /// Unknown registered mailer or action in `MailerDeliveryJob`.
    UnknownMailer(String),
    /// Missing mailer template (`ActionView::MissingTemplate`).
    MissingTemplate(String),
    /// SMTP / sendmail / custom delivery transport error.
    DeliveryFailed(String),
    /// Invalid RFC 5322 address or header construction error.
    InvalidMessage(String),
}

impl MailError {
    pub fn class_name(&self) -> &'static str {
        match self {
            MailError::MissingTemplate(_) => "ActionView::MissingTemplate",
            MailError::AlreadyProcessed(_) => "RuntimeError",
            MailError::InvalidDeliveryMethod(_) => "RuntimeError",
            MailError::LateAttachment(_) => "RuntimeError",
            MailError::UnknownMailer(_) => "ActionMailer::UnknownMailerError",
            MailError::DeliveryFailed(_) => "ActionMailer::DeliveryError",
            MailError::InvalidMessage(_) => "Mail::Field::ParseError",
        }
    }
}

impl fmt::Display for MailError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MailError::AlreadyProcessed(m)
            | MailError::InvalidDeliveryMethod(m)
            | MailError::LateAttachment(m)
            | MailError::UnknownMailer(m)
            | MailError::MissingTemplate(m)
            | MailError::DeliveryFailed(m)
            | MailError::InvalidMessage(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for MailError {}

/// Default MIME part ordering matching `ActionMailer::Base.default_params[:parts_order]`.
pub const DEFAULT_PARTS_ORDER: &[&str] = &["text/plain", "text/enriched", "text/html"];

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
        let mut builder = job.set();
        if let Some(wait) = self.wait {
            builder = builder.wait(wait);
        }
        if let Some(at) = self.wait_until {
            builder = builder.wait_until(at);
        }
        if let Some(queue) = &self.queue {
            builder = builder.queue(queue.clone());
        }
        if let Some(priority) = self.priority {
            builder = builder.priority(priority);
        }
        builder
    }
}

/// An explicit MIME part added via `ActionMailer::Collector` (`mail.format(|f| ...)`).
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

    pub fn charset(mut self, charset: impl Into<String>) -> Self {
        self.charset = Some(charset.into());
        self
    }

    pub fn content_transfer_encoding(mut self, encoding: impl Into<String>) -> Self {
        self.content_transfer_encoding = Some(encoding.into());
        self
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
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
    /// Renders the mailer's `.text.jinja` template as a `text/plain` part.
    pub fn text(&mut self) -> &mut Self {
        self.parts.push(CollectedPart {
            format: "text".into(),
            content_type: "text/plain".into(),
            body: None,
            template: None,
            content_transfer_encoding: None,
            headers: Vec::new(),
        });
        self
    }

    /// Adds a `text/plain` part with an inline body string (`format.text { render plain: "..." }`).
    pub fn text_body(&mut self, body: impl Into<String>) -> &mut Self {
        self.parts.push(CollectedPart {
            format: "text".into(),
            content_type: "text/plain".into(),
            body: Some(body.into()),
            template: None,
            content_transfer_encoding: None,
            headers: Vec::new(),
        });
        self
    }

    /// Renders a specific template as a `text/plain` part (`format.text { render "other" }`).
    pub fn text_template(&mut self, template: impl Into<String>) -> &mut Self {
        self.parts.push(CollectedPart {
            format: "text".into(),
            content_type: "text/plain".into(),
            body: None,
            template: Some(template.into()),
            content_transfer_encoding: None,
            headers: Vec::new(),
        });
        self
    }

    /// Renders the mailer's `.html.jinja` template as a `text/html` part.
    pub fn html(&mut self) -> &mut Self {
        self.parts.push(CollectedPart {
            format: "html".into(),
            content_type: "text/html".into(),
            body: None,
            template: None,
            content_transfer_encoding: None,
            headers: Vec::new(),
        });
        self
    }

    /// Adds a `text/html` part with an inline body string (`format.html { render html: "..." }`).
    pub fn html_body(&mut self, body: impl Into<String>) -> &mut Self {
        self.parts.push(CollectedPart {
            format: "html".into(),
            content_type: "text/html".into(),
            body: Some(body.into()),
            template: None,
            content_transfer_encoding: None,
            headers: Vec::new(),
        });
        self
    }

    /// Renders a specific template as a `text/html` part.
    pub fn html_template(&mut self, template: impl Into<String>) -> &mut Self {
        self.parts.push(CollectedPart {
            format: "html".into(),
            content_type: "text/html".into(),
            body: None,
            template: Some(template.into()),
            content_transfer_encoding: None,
            headers: Vec::new(),
        });
        self
    }

    /// Adds a custom MIME part (`format.custom("text/calendar", body)`).
    pub fn custom(&mut self, content_type: impl Into<String>, body: impl Into<String>) -> &mut Self {
        let ct = content_type.into();
        self.parts.push(CollectedPart {
            format: ct.clone(),
            content_type: ct,
            body: Some(body.into()),
            template: None,
            content_transfer_encoding: None,
            headers: Vec::new(),
        });
        self
    }

    /// Sets `Content-Transfer-Encoding` on the most recently added part.
    pub fn content_transfer_encoding(&mut self, encoding: impl Into<String>) -> &mut Self {
        if let Some(last) = self.parts.last_mut() {
            last.content_transfer_encoding = Some(encoding.into());
        }
        self
    }

    /// Adds a custom header to the most recently added part.
    pub fn part_header(&mut self, name: impl Into<String>, value: impl Into<String>) -> &mut Self {
        if let Some(last) = self.parts.last_mut() {
            last.headers.push((name.into(), value.into()));
        }
        self
    }
}

/// `attachments["invoice.pdf"] = bytes`. An inline attachment's Content-ID defaults
/// to its filename, so the HTML part shows it with `<img src="cid:logo.png">`.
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
    pub fn new(filename: impl Into<String>, body: impl Into<Vec<u8>>, inline: bool) -> Self {
        let filename = filename.into();
        let content_type = mime_guess::from_path(&filename).first_or_octet_stream().to_string();
        Self { filename, content_type, body: body.into(), inline, content_id: None }
    }

    pub fn with_content_type(mut self, content_type: impl Into<String>) -> Self {
        self.content_type = content_type.into();
        self
    }

    pub fn with_content_id(mut self, cid: impl Into<String>) -> Self {
        self.content_id = Some(cid.into().trim_start_matches('<').trim_end_matches('>').to_string());
        self
    }

    /// Content-ID value used for `cid:` references (custom `content_id` or `filename`).
    pub fn cid(&self) -> &str {
        self.content_id.as_deref().unwrap_or(&self.filename)
    }

    /// `attachments['photo.png'].url` -> `"cid:<cid>"`.
    pub fn url(&self) -> String {
        format!("cid:{}", self.cid())
    }

    fn part(&self) -> SinglePart {
        let content_type = ContentType::parse(&self.content_type).unwrap_or_else(|_| ContentType::parse("application/octet-stream").expect("valid mime"));
        let attachment = if self.inline {
            lettre::message::Attachment::new_inline_with_name(self.cid().to_string(), self.filename.clone())
        } else {
            lettre::message::Attachment::new(self.filename.clone())
        };
        attachment.body(self.body.clone(), content_type)
    }
}

#[derive(Clone, Debug)]
enum LayoutChoice {
    Default,
    Named(String),
    None,
}

/// `mail(to:, subject:)`: an unrendered message builder.
#[derive(Clone, Debug)]
pub struct Mail {
    template: String,
    template_path: Option<String>,
    template_name: Option<String>,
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
    body: Option<String>,
    parts_order: Option<Vec<String>>,
    collector: Option<Collector>,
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
            template: template.to_string(),
            template_path: None,
            template_name: None,
            layout: LayoutChoice::Default,
            to: vec![],
            cc: vec![],
            bcc: vec![],
            from: None,
            sender: None,
            return_path: None,
            reply_to: None,
            subject: None,
            date: None,
            charset: None,
            content_type: None,
            mime_version: None,
            body: None,
            parts_order: None,
            collector: None,
            headers: vec![],
            locals: Value::from(()),
            attachments: vec![],
            delivery_method: None,
            mailer_class: None,
        }
    }

    /// Creates a `Mail` with an explicit inline body and no template lookup (`mail(body: ...)`).
    pub fn inline_body(body: impl Into<String>) -> Self {
        Self::new("").body(body)
    }

    pub fn to(mut self, address: impl AsRef<str>) -> Self {
        let addr = address.as_ref().trim();
        if !addr.is_empty() {
            self.to.push(addr.to_string());
        }
        self
    }

    pub fn to_all<I, S>(mut self, addresses: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        for addr in addresses {
            self = self.to(addr);
        }
        self
    }

    pub fn cc(mut self, address: impl AsRef<str>) -> Self {
        let addr = address.as_ref().trim();
        if !addr.is_empty() {
            self.cc.push(addr.to_string());
        }
        self
    }

    pub fn cc_all<I, S>(mut self, addresses: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        for addr in addresses {
            self = self.cc(addr);
        }
        self
    }

    pub fn bcc(mut self, address: impl AsRef<str>) -> Self {
        let addr = address.as_ref().trim();
        if !addr.is_empty() {
            self.bcc.push(addr.to_string());
        }
        self
    }

    pub fn bcc_all<I, S>(mut self, addresses: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        for addr in addresses {
            self = self.bcc(addr);
        }
        self
    }

    /// Defaults to `default_options[:from]`, `MAIL_FROM`, then `from@example.com`.
    pub fn from(mut self, address: impl Into<String>) -> Self {
        self.from = Some(address.into());
        self
    }

    /// `Sender` header.
    pub fn sender(mut self, address: impl Into<String>) -> Self {
        self.sender = Some(address.into());
        self
    }

    /// `return_path:` envelope sender override.
    pub fn return_path(mut self, address: impl Into<String>) -> Self {
        self.return_path = Some(address.into());
        self
    }

    pub fn reply_to(mut self, address: impl Into<String>) -> Self {
        self.reply_to = Some(address.into());
        self
    }

    /// Defaults to the humanized action name: `welcome` -> "Welcome".
    pub fn subject(mut self, subject: impl Into<String>) -> Self {
        self.subject = Some(subject.into());
        self
    }

    /// Overrides the RFC 2822 `Date` header.
    pub fn date(mut self, date: impl Into<String>) -> Self {
        self.date = Some(date.into());
        self
    }

    /// Overrides `charset:` (default `"UTF-8"`).
    pub fn charset(mut self, charset: impl Into<String>) -> Self {
        self.charset = Some(charset.into());
        self
    }

    /// Overrides `content_type:` (e.g. `"text/html"`, `"text/plain"`, `"multipart/mixed"`).
    pub fn content_type(mut self, content_type: impl Into<String>) -> Self {
        self.content_type = Some(content_type.into());
        self
    }

    /// Overrides `mime_version:` (default `"1.0"`).
    pub fn mime_version(mut self, mime_version: impl Into<String>) -> Self {
        self.mime_version = Some(mime_version.into());
        self
    }

    /// Explicit body (`mail(body: "...", content_type: "...")`), skipping template rendering.
    pub fn body(mut self, body: impl Into<String>) -> Self {
        self.body = Some(body.into());
        self
    }

    /// Overrides the view folder (`mail(template_path: "notifications")`).
    pub fn template_path(mut self, path: impl Into<String>) -> Self {
        self.template_path = Some(path.into());
        self
    }

    /// Overrides the template filename (`mail(template_name: "another")`).
    pub fn template_name(mut self, name: impl Into<String>) -> Self {
        self.template_name = Some(name.into());
        self
    }

    /// Overrides the mailer layout (`Some("custom")` or `None` to render without a layout).
    pub fn layout(mut self, layout: Option<&str>) -> Self {
        self.layout = match layout {
            Some(name) => LayoutChoice::Named(name.to_string()),
            None => LayoutChoice::None,
        };
        self
    }

    /// Overrides `parts_order:` (defaults to `["text/plain", "text/enriched", "text/html"]`).
    pub fn parts_order<I, S>(mut self, order: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.parts_order = Some(order.into_iter().map(Into::into).collect());
        self
    }

    /// `mail(to: ...) do |format| ... end`: explicitly control rendered MIME parts.
    pub fn format(mut self, f: impl FnOnce(&mut Collector)) -> Self {
        let mut collector = self.collector.take().unwrap_or_default();
        f(&mut collector);
        self.collector = Some(collector);
        self
    }

    /// Adds a custom RFC 5322 header (`headers["X-Custom"] = "val"`).
    /// Multiple calls with the same header name append additional header fields, like Rails.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Adds multiple custom RFC 5322 headers.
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

    /// Clears any previously set custom header matching `name` (case-insensitive),
    /// matching Rails' `headers["X-Foo"] = nil`.
    pub fn clear_header(mut self, name: &str) -> Self {
        self.headers.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
        self
    }

    /// The template's variables: `.with(context! { user })`.
    pub fn with(mut self, locals: Value) -> Self {
        self.locals = locals;
        self
    }

    /// `attachments["invoice.pdf"] = bytes`, content type guessed from the name.
    pub fn attach(mut self, filename: &str, body: impl Into<Vec<u8>>) -> Self {
        self.attachments.push(Attachment::new(filename, body, false));
        self
    }

    /// `attachments.inline["logo.png"] = bytes`, shown with `<img src="cid:logo.png">`.
    pub fn attach_inline(mut self, filename: &str, body: impl Into<Vec<u8>>) -> Self {
        self.attachments.push(Attachment::new(filename, body, true));
        self
    }

    /// Adds a pre-configured [`Attachment`] (custom content type or Content-ID).
    pub fn attach_with(mut self, attachment: Attachment) -> Self {
        self.attachments.push(attachment);
        self
    }

    /// Overrides the delivery method for this message (`delivery_method: :file`).
    pub fn delivery_method(mut self, method: impl Into<String>) -> Self {
        self.delivery_method = Some(method.into());
        self
    }

    pub(crate) fn mailer_class_name(mut self, name: impl Into<String>) -> Self {
        self.mailer_class = Some(name.into());
        self
    }

    pub(crate) fn apply_defaults(mut self, defaults: &super::base::MailerDefaults) -> Self {
        if self.from.is_none()
            && let Some(from) = &defaults.from
        {
            self.from = Some(from.clone());
        }
        if self.reply_to.is_none()
            && let Some(reply_to) = &defaults.reply_to
        {
            self.reply_to = Some(reply_to.clone());
        }
        if self.sender.is_none()
            && let Some(sender) = &defaults.sender
        {
            self.sender = Some(sender.clone());
        }
        if self.return_path.is_none()
            && let Some(rp) = &defaults.return_path
        {
            self.return_path = Some(rp.clone());
        }
        if self.to.is_empty() && !defaults.to.is_empty() {
            self.to.clone_from(&defaults.to);
        }
        if self.cc.is_empty() && !defaults.cc.is_empty() {
            self.cc.clone_from(&defaults.cc);
        }
        if self.bcc.is_empty() && !defaults.bcc.is_empty() {
            self.bcc.clone_from(&defaults.bcc);
        }
        if self.subject.is_none()
            && let Some(subj) = &defaults.subject
        {
            self.subject = Some(subj.clone());
        }
        if self.charset.is_none()
            && let Some(cs) = &defaults.charset
        {
            self.charset = Some(cs.clone());
        }
        if self.content_type.is_none()
            && let Some(ct) = &defaults.content_type
        {
            self.content_type = Some(ct.clone());
        }
        if self.mime_version.is_none()
            && let Some(mv) = &defaults.mime_version
        {
            self.mime_version = Some(mv.clone());
        }
        if self.parts_order.is_none()
            && let Some(order) = &defaults.parts_order
        {
            self.parts_order = Some(order.clone());
        }
        if self.delivery_method.is_none()
            && let Some(dm) = &defaults.delivery_method
        {
            self.delivery_method = Some(dm.clone());
        }
        // Only apply default custom headers that weren't explicitly provided on this mail.
        let mut merged_headers = Vec::new();
        for (k, v) in &defaults.headers {
            if !self.headers.iter().any(|(ek, _)| ek.eq_ignore_ascii_case(k)) {
                merged_headers.push((k.clone(), v.clone()));
            }
        }
        merged_headers.extend(self.headers);
        self.headers = merged_headers;
        self
    }

    fn effective_template(&self) -> (String, String, String) {
        let (default_dir, default_action) = self.template.rsplit_once('/').unwrap_or(("", &self.template));
        let dir = self.template_path.as_deref().unwrap_or(default_dir);
        let action = self.template_name.as_deref().unwrap_or(default_action);
        let full = if dir.is_empty() { action.to_string() } else { format!("{dir}/{action}") };
        (dir.to_string(), action.to_string(), full)
    }

    /// Renders the HTML, text, and custom parts into a [`Message`].
    pub fn render(&self) -> Result<Message> {
        let global_defaults = resolve_default_options();
        let mail = self.clone().apply_defaults(&global_defaults);
        let (dir, action, full_template) = mail.effective_template();
        let layout_opt = match &mail.layout {
            LayoutChoice::Default => Some("mailer"),
            LayoutChoice::Named(name) => Some(name.as_str()),
            LayoutChoice::None => None,
        };

        let mut html: Option<String> = None;
        let mut text: Option<String> = None;
        let mut custom_parts: Vec<CustomPart> = Vec::new();
        let mut explicit_content_type = mail.content_type.clone();

        if let Some(collector) = &mail.collector {
            for collected in &collector.parts {
                let rendered = if let Some(b) = &collected.body {
                    b.clone()
                } else {
                    let tpl = match &collected.template {
                        Some(t) if t.contains('/') => t.clone(),
                        Some(t) if !dir.is_empty() => format!("{dir}/{t}"),
                        Some(t) => t.clone(),
                        None => full_template.clone(),
                    };
                    let fmt = if collected.format == "text" { "text" } else { "html" };
                    crate::view::render_mail_with_layout(&tpl, fmt, layout_opt, &mail.locals)?
                        .ok_or_else(|| Error::Mailer(MailError::MissingTemplate(format!("Missing template {tpl}.{fmt}.jinja in app/views"))))?
                };
                if collected.content_type == "text/html" && collected.content_transfer_encoding.is_none() && collected.headers.is_empty() && html.is_none() {
                    html = Some(rendered);
                } else if collected.content_type == "text/plain"
                    && collected.content_transfer_encoding.is_none()
                    && collected.headers.is_empty()
                    && text.is_none()
                {
                    text = Some(rendered);
                } else {
                    custom_parts.push(CustomPart {
                        content_type: collected.content_type.clone(),
                        body: rendered,
                        charset: mail.charset.clone(),
                        content_transfer_encoding: collected.content_transfer_encoding.clone(),
                        headers: collected.headers.clone(),
                    });
                }
            }
        } else if let Some(body) = &mail.body {
            let ct = explicit_content_type.clone().unwrap_or_else(|| "text/plain".to_string());
            let base_ct = ct.split(';').next().unwrap_or(&ct).trim().to_ascii_lowercase();
            match base_ct.as_str() {
                "text/html" => html = Some(body.clone()),
                "text/plain" => text = Some(body.clone()),
                _ => {
                    custom_parts.push(CustomPart::new(ct.clone(), body.clone()));
                }
            }
        } else {
            // Standard template rendering (`.html.jinja` and/or `.text.jinja`).
            html = crate::view::render_mail_with_layout(&full_template, "html", layout_opt, &mail.locals)?;
            text = crate::view::render_mail_with_layout(&full_template, "text", layout_opt, &mail.locals)?;
            if html.is_none() && text.is_none() {
                return Err(Error::Mailer(MailError::MissingTemplate(format!(
                    "Missing template {full_template}.html.jinja or {full_template}.text.jinja in app/views"
                ))));
            }
        }

        // Apply Rails' `set_content_type` rules when not explicitly overridden.
        if explicit_content_type.is_none() {
            let part_count = usize::from(html.is_some()) + usize::from(text.is_some()) + custom_parts.len();
            if !mail.attachments.is_empty() {
                explicit_content_type = Some(if mail.attachments.iter().all(|a| a.inline) { "multipart/related".into() } else { "multipart/mixed".into() });
            } else if part_count > 1 {
                explicit_content_type = Some("multipart/alternative".into());
            } else if html.is_some() {
                explicit_content_type = Some("text/html".into());
            } else if let Some(first) = custom_parts.first() {
                explicit_content_type = Some(first.content_type.clone());
            } else {
                explicit_content_type = Some("text/plain".into());
            }
        }

        let host = crate::app::current().map_or_else(|| "localhost".into(), |a| a.default_host.clone());
        let now = jiff::tz::Offset::UTC.to_timestamp(crate::now()).expect("UTC civil time");
        let mailer_label = mail.mailer_class.unwrap_or_else(|| {
            let (raw_mailer, raw_action) = mail.template.rsplit_once('/').unwrap_or(("", &mail.template));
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
            subject: mail.subject.unwrap_or_else(|| crate::record::humanize(&action)),
            html,
            text,
            date: mail.date.unwrap_or_else(|| jiff::fmt::rfc2822::to_string(&now.to_zoned_datetime(jiff::tz::TimeZone::UTC)).expect("RFC 2822 date")),
            attachments: mail.attachments,
            headers,
            parts: custom_parts,
            return_path: mail.return_path,
            charset: mail.charset.unwrap_or_else(|| "UTF-8".into()),
            content_type: explicit_content_type,
            parts_order: mail.parts_order.unwrap_or_else(|| DEFAULT_PARTS_ORDER.iter().map(|s| (*s).to_string()).collect()),
            perform_deliveries: super::delivery::perform_deliveries(),
            raise_delivery_errors: super::delivery::raise_delivery_errors(),
            delivery_method: mail.delivery_method,
        })
    }

    /// `.deliver_now`: renders and delivers using the configured delivery pipeline.
    pub fn deliver_now(self) -> Result<Message> {
        let started = Instant::now();
        let mut message = self.render()?;
        crate::log(format!("{}: processed outbound mail in {:.1}ms", message.mailer, started.elapsed().as_secs_f64() * 1000.0));
        deliver_message(&mut message, false)?;
        Ok(message)
    }

    /// `.deliver_now!`: renders and delivers, bypassing `perform_deliveries` and `raise_delivery_errors`.
    pub fn deliver_now_bang(self) -> Result<Message> {
        let started = Instant::now();
        let mut message = self.render()?;
        crate::log(format!("{}: processed outbound mail in {:.1}ms", message.mailer, started.elapsed().as_secs_f64() * 1000.0));
        deliver_message(&mut message, true)?;
        Ok(message)
    }

    /// `.deliver_later`: renders now, delivers from a background `MailDeliveryJob`.
    pub fn deliver_later(self) -> Result<crate::jobs::EnqueuedJob> {
        MailDeliveryJob { message: self.render()? }.perform_later()
    }

    /// `.deliver_later(wait:, wait_until:, queue:, priority:)`.
    pub fn deliver_later_with(self, options: DeliveryOptions) -> Result<crate::jobs::EnqueuedJob> {
        options.apply_to(MailDeliveryJob { message: self.render()? }).perform_later()
    }

    /// `.deliver_later!`: renders now, enqueues a forced delivery bypassing `perform_deliveries`
    /// and `raise_delivery_errors`.
    pub fn deliver_later_bang(self) -> Result<crate::jobs::EnqueuedJob> {
        let mut message = self.render()?;
        message.perform_deliveries = true;
        message.raise_delivery_errors = true;
        MailDeliveryJob { message }.perform_later()
    }

    /// `.deliver_later!(wait:, wait_until:, queue:, priority:)`.
    pub fn deliver_later_bang_with(self, options: DeliveryOptions) -> Result<crate::jobs::EnqueuedJob> {
        let mut message = self.render()?;
        message.perform_deliveries = true;
        message.raise_delivery_errors = true;
        options.apply_to(MailDeliveryJob { message }).perform_later()
    }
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
    #[serde(default = "default_true")]
    pub raise_delivery_errors: bool,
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
            raise_delivery_errors: true,
            delivery_method: None,
        }
    }
}

impl Message {
    /// Returns the first custom header matching `name` (case-insensitive).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }

    /// Returns all custom header values matching `name` (case-insensitive).
    pub fn headers_named(&self, name: &str) -> Vec<&str> {
        self.headers.iter().filter(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str()).collect()
    }

    /// Replaces any existing custom header matching `name` with a single `value`.
    pub fn set_header(&mut self, name: impl Into<String>, value: impl Into<String>) {
        let name = name.into();
        self.headers.retain(|(k, _)| !k.eq_ignore_ascii_case(&name));
        self.headers.push((name, value.into()));
    }

    /// Appends a custom header without removing prior headers of the same name.
    pub fn add_header(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.headers.push((name.into(), value.into()));
    }

    /// Removes all custom headers matching `name` (case-insensitive).
    pub fn remove_header(&mut self, name: &str) {
        self.headers.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
    }

    /// Envelope sender address: `return_path`, else `Sender` header, else `from` (Rails / Mail gem precedence).
    pub fn envelope_from(&self) -> &str {
        self.return_path.as_deref().or_else(|| self.header("sender")).unwrap_or(&self.from)
    }

    /// Delivers this message through the configured pipeline (interceptors, delivery method, observers).
    pub fn deliver(&self) -> Result<()> {
        let mut cloned = self.clone();
        deliver_message(&mut cloned, false)
    }

    /// Delivers this message bypassing `perform_deliveries` and `raise_delivery_errors`.
    pub fn deliver_bang(&self) -> Result<()> {
        let mut cloned = self.clone();
        deliver_message(&mut cloned, true)
    }

    pub(crate) fn file_id(&self) -> String {
        self.id.split('@').next().unwrap_or(&self.id).replace('.', "-")
    }

    /// Returns the MIME types of all body and attachment parts present in this message.
    pub fn part_mime_types(&self) -> Vec<String> {
        let mut types = Vec::new();
        if self.text.is_some() {
            types.push("text/plain".into());
        }
        if self.html.is_some() {
            types.push("text/html".into());
        }
        for part in &self.parts {
            types.push(part.content_type.split(';').next().unwrap_or(&part.content_type).trim().to_ascii_lowercase());
        }
        for att in &self.attachments {
            types.push(att.content_type.split(';').next().unwrap_or(&att.content_type).trim().to_ascii_lowercase());
        }
        types
    }

    /// Finds the decoded body of a part matching `content_type` (`"text"`, `"html"`, `"text/plain"`, etc.).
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
        if let Some(p) = self.parts.iter().find(|p| p.content_type.split(';').next().unwrap_or("").trim().eq_ignore_ascii_case(mime)) {
            return Some(p.body.clone());
        }
        if let Some(a) = self.attachments.iter().find(|a| a.content_type.split(';').next().unwrap_or("").trim().eq_ignore_ascii_case(mime)) {
            return Some(String::from_utf8_lossy(&a.body).into_owned());
        }
        None
    }

    /// The RFC 5322 message, for SMTP or saving as `.eml`.
    pub fn to_lettre(&self) -> Result<lettre::Message> {
        self.build_lettre(false)
    }

    /// Serializes this message to RFC 5322 bytes. When `include_bcc` is true,
    /// includes the `Bcc:` header (matching Rails' `ActionMailbox::TestHelper` and Conductor).
    pub fn to_rfc822(&self, include_bcc: bool) -> Result<Vec<u8>> {
        let mut raw = self.build_lettre(false)?.formatted();
        if include_bcc && !self.bcc.is_empty() {
            let bcc_line = format!("Bcc: {}\r\n", self.bcc.join(", "));
            let mut prefixed = bcc_line.into_bytes();
            prefixed.extend_from_slice(&raw);
            raw = prefixed;
        }
        Ok(raw)
    }

    fn build_lettre(&self, _unused: bool) -> Result<lettre::Message> {
        let addr = |a: &str| a.parse().map_err(|e| Error::Mailer(MailError::InvalidMessage(format!("invalid address {a:?}: {e}"))));
        let mut b = lettre::Message::builder().message_id(Some(format!("<{}>", self.id))).from(addr(&self.from)?).subject(self.subject.clone());
        if let Ok(zoned) = jiff::fmt::rfc2822::parse(&self.date)
            && let Ok(st) = std::time::SystemTime::try_from(zoned.timestamp())
        {
            b = b.date(st);
        }
        for a in &self.to {
            b = b.to(addr(a)?);
        }
        for a in &self.cc {
            b = b.cc(addr(a)?);
        }
        for a in &self.bcc {
            b = b.bcc(addr(a)?);
        }
        if let Some(r) = &self.reply_to {
            b = b.reply_to(addr(r)?);
        }
        for (name, value) in &self.headers {
            // Skip headers already handled by lettre's dedicated builders.
            if matches!(
                name.to_ascii_lowercase().as_str(),
                "from" | "to" | "cc" | "bcc" | "reply-to" | "subject" | "date" | "message-id" | "content-type" | "mime-version"
            ) {
                continue;
            }
            let header_name =
                HeaderName::new_from_ascii(name.clone()).map_err(|e| Error::Mailer(MailError::InvalidMessage(format!("invalid header name {name:?}: {e}"))))?;
            let header_val = HeaderValue::new(header_name, value.clone());
            b = b.raw_header(header_val);
        }

        // Collect all body parts ordered according to `parts_order`.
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
            let ct = ContentType::parse(&cp.content_type).unwrap_or(ContentType::TEXT_PLAIN);
            let mut sp = SinglePart::builder().header(ct);
            if let Some(enc) = &cp.content_transfer_encoding {
                use lettre::message::header::ContentTransferEncoding;
                let cte = match enc.trim().to_ascii_lowercase().as_str() {
                    "base64" => Some(ContentTransferEncoding::Base64),
                    "quoted-printable" => Some(ContentTransferEncoding::QuotedPrintable),
                    "7bit" => Some(ContentTransferEncoding::SevenBit),
                    "8bit" => Some(ContentTransferEncoding::EightBit),
                    "binary" => Some(ContentTransferEncoding::Binary),
                    _ => None,
                };
                if let Some(cte) = cte {
                    sp = sp.header(cte);
                }
            }
            let part = sp.body(cp.body.clone());
            let base = cp.content_type.split(';').next().unwrap_or(&cp.content_type).trim().to_ascii_lowercase();
            body_parts.push((base, Part::Single(part)));
        }

        // Sort body parts by `parts_order` (matching `ActionMailer::Base`'s `sort_parts!`).
        let order_rank = |mime: &str| -> usize { self.parts_order.iter().position(|p| p.eq_ignore_ascii_case(mime)).unwrap_or(self.parts_order.len()) };
        body_parts.sort_by_key(|(mime, _)| order_rank(mime));

        // If there are inline attachments without an HTML part, keep them alongside attachments.
        let orphan_inlines: Vec<&Attachment> = if self.html.is_none() { inline } else { Vec::new() };

        if body_parts.is_empty() && attached.is_empty() && orphan_inlines.is_empty() {
            return Err(Error::Mailer(MailError::InvalidMessage("message has no body".into())));
        }

        if attached.is_empty() && orphan_inlines.is_empty() && body_parts.len() == 1 {
            let Some((_, only)) = body_parts.into_iter().next() else {
                return Err(Error::Mailer(MailError::InvalidMessage("message has no body".into())));
            };
            let built = match only {
                Part::Single(sp) => b.singlepart(sp),
                Part::Multi(mp) => b.multipart(mp),
            };
            return built.map_err(|e| Error::Mailer(MailError::InvalidMessage(format!("could not build message: {e}"))));
        }

        let body_tree = if body_parts.len() > 1 {
            let mut alt = MultiPart::alternative().build();
            for (_, p) in body_parts {
                alt = p.add_to(alt);
            }
            Some(Part::Multi(alt))
        } else {
            body_parts.into_iter().next().map(|(_, p)| p)
        };

        if attached.is_empty() && orphan_inlines.is_empty() {
            let Some(tree) = body_tree else {
                return Err(Error::Mailer(MailError::InvalidMessage("message has no body".into())));
            };
            let built = match tree {
                Part::Single(sp) => b.singlepart(sp),
                Part::Multi(mp) => b.multipart(mp),
            };
            return built.map_err(|e| Error::Mailer(MailError::InvalidMessage(format!("could not build message: {e}"))));
        }

        let mut container = if attached.is_empty() && !orphan_inlines.is_empty() { MultiPart::related().build() } else { MultiPart::mixed().build() };
        if let Some(tree) = body_tree {
            container = tree.add_to(container);
        }
        for a in orphan_inlines {
            container = container.singlepart(a.part());
        }
        for a in attached {
            container = container.singlepart(a.part());
        }
        b.multipart(container).map_err(|e| Error::Mailer(MailError::InvalidMessage(format!("could not build message: {e}"))))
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

enum Part {
    Single(SinglePart),
    Multi(MultiPart),
}

impl Part {
    fn add_to(self, multipart: MultiPart) -> MultiPart {
        match self {
            Part::Single(p) => multipart.singlepart(p),
            Part::Multi(p) => multipart.multipart(p),
        }
    }
}

/// `<timestamp>.<random hex>@<host>.mail`: the timestamp keeps the dev inbox in
/// order, the random part keeps ids unique across threads and processes.
pub(crate) fn message_id(timestamp_micros: i64, host: &str) -> String {
    let mut bytes = [0u8; 8];
    rand::fill(&mut bytes);
    format!("{timestamp_micros}.{}@{host}.mail", hex::encode(bytes))
}

/// `ActionMailer::MailDeliveryJob` for pre-rendered [`Message`]s (backwards-compatible
/// with `Mail::deliver_later` and direct `MailDeliveryJob { message }` calls).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MailDeliveryJob {
    pub message: Message,
}

impl Job for MailDeliveryJob {
    fn queue(&self) -> &str {
        "mailers"
    }

    fn perform(&mut self, _ctx: &mut crate::jobs::JobCtx) -> Result<()> {
        self.message.deliver()
    }
}

/// Helper to build RFC 5322 source from a quick map of fields (used by Action Mailbox
/// Conductor and `create_inbound_email_from_mail`).
#[derive(Clone, Debug, Default)]
pub struct InboundMailBuilder {
    pub from: Option<String>,
    pub to: Vec<String>,
    pub cc: Vec<String>,
    pub bcc: Vec<String>,
    pub reply_to: Option<String>,
    pub x_original_to: Option<String>,
    pub in_reply_to: Option<String>,
    pub subject: Option<String>,
    pub text: Option<String>,
    pub html: Option<String>,
    pub headers: Vec<(String, String)>,
    pub attachments: Vec<Attachment>,
}

impl InboundMailBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from(mut self, addr: impl Into<String>) -> Self {
        self.from = Some(addr.into());
        self
    }

    pub fn to(mut self, addr: impl Into<String>) -> Self {
        let s = addr.into();
        if !s.trim().is_empty() {
            self.to.push(s);
        }
        self
    }

    pub fn cc(mut self, addr: impl Into<String>) -> Self {
        let s = addr.into();
        if !s.trim().is_empty() {
            self.cc.push(s);
        }
        self
    }

    pub fn bcc(mut self, addr: impl Into<String>) -> Self {
        let s = addr.into();
        if !s.trim().is_empty() {
            self.bcc.push(s);
        }
        self
    }

    pub fn reply_to(mut self, addr: impl Into<String>) -> Self {
        self.reply_to = Some(addr.into());
        self
    }

    pub fn x_original_to(mut self, addr: impl Into<String>) -> Self {
        self.x_original_to = Some(addr.into());
        self
    }

    pub fn in_reply_to(mut self, id: impl Into<String>) -> Self {
        self.in_reply_to = Some(id.into());
        self
    }

    pub fn subject(mut self, subject: impl Into<String>) -> Self {
        self.subject = Some(subject.into());
        self
    }

    pub fn body(mut self, body: impl Into<String>) -> Self {
        self.text = Some(body.into());
        self
    }

    pub fn html_body(mut self, html: impl Into<String>) -> Self {
        self.html = Some(html.into());
        self
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    pub fn attach(mut self, filename: impl Into<String>, body: impl Into<Vec<u8>>) -> Self {
        self.attachments.push(Attachment::new(filename, body, false));
        self
    }

    pub fn attach_inline(mut self, filename: impl Into<String>, body: impl Into<Vec<u8>>) -> Self {
        self.attachments.push(Attachment::new(filename, body, true));
        self
    }

    /// Renders this builder to raw RFC 5322 bytes with `Bcc` preserved in headers.
    pub fn to_rfc822(&self) -> Result<Vec<u8>> {
        let mut headers = self.headers.clone();
        if let Some(xot) = &self.x_original_to
            && !xot.trim().is_empty()
        {
            headers.push(("X-Original-To".into(), xot.clone()));
        }
        if let Some(irt) = &self.in_reply_to
            && !irt.trim().is_empty()
        {
            headers.push(("In-Reply-To".into(), irt.clone()));
        }
        let now = jiff::tz::Offset::UTC.to_timestamp(crate::now()).expect("UTC civil time");
        let text = if self.text.is_none() && self.html.is_none() { Some(String::new()) } else { self.text.clone() };
        let msg = Message {
            id: message_id(now.as_microsecond(), "example.com"),
            mailer: String::new(),
            from: self.from.clone().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| "from@example.com".into()),
            to: self.to.clone(),
            cc: self.cc.clone(),
            bcc: self.bcc.clone(),
            reply_to: self.reply_to.clone(),
            subject: self.subject.clone().unwrap_or_default(),
            html: self.html.clone(),
            text,
            date: jiff::fmt::rfc2822::to_string(&now.to_zoned_datetime(jiff::tz::TimeZone::UTC)).expect("RFC 2822 date"),
            attachments: self.attachments.clone(),
            headers,
            ..Default::default()
        };
        msg.to_rfc822(true)
    }
}

/// Computes `now + duration` as a UTC `DateTime`.
#[allow(dead_code)]
pub(crate) fn add_duration(base: DateTime, duration: Duration) -> DateTime {
    let signed = SignedDuration::try_from(duration).unwrap_or_default();
    base + signed
}

/// Helper to build a `BTreeMap` of message headers for template context.
#[allow(dead_code)]
pub(crate) fn headers_map(headers: &[(String, String)]) -> BTreeMap<String, String> {
    headers.iter().cloned().collect()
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
            .render()
            .unwrap();
        assert_eq!(msg.text.as_deref(), Some("Plain hello"));
        assert_eq!(msg.header("x-custom"), Some("42"));
        let eml = String::from_utf8(msg.to_rfc822(false).unwrap()).unwrap();
        assert!(eml.contains("X-Custom: 42"), "{eml}");
        assert!(eml.contains("In-Reply-To: <prev@example.com>"), "{eml}");

        let multi = Mail::new("custom/invite")
            .to("ada@example.com")
            .format(|f| {
                f.html_body("<h1>Hi</h1>").text_body("Hi").custom("text/calendar", "BEGIN:VCALENDAR\r\nEND:VCALENDAR");
            })
            .render()
            .unwrap();
        let eml = String::from_utf8(multi.to_rfc822(false).unwrap()).unwrap();
        assert!(eml.contains("text/plain") && eml.contains("text/html") && eml.contains("text/calendar"), "{eml}");
        // Default parts_order places text/plain before text/html.
        assert!(eml.find("text/plain").unwrap() < eml.find("text/html").unwrap(), "{eml}");
    }
}
