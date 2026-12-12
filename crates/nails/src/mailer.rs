//! Action Mailer. A mailer method returns a [`Mail`]; its body comes from
//! `app/views/<mailer>/<action>.html.jinja` and/or `.text.jinja`, wrapped in
//! `layouts/mailer.*`. Delivery depends on the environment:
//!
//! - development: written to `tmp/mails/` and browsable at `/nails/mails`
//! - test: kept in memory, see [`deliveries`]
//! - production: SMTP via `SMTP_URL` (e.g. `smtps://user:pass@smtp.example.com`)
//!
//! Override with `NAILS_MAIL_DELIVERY=file|test|smtp`.
//!
//! In development, [`MailerPreviews`] render at `/nails/mailers` without delivering.

use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use lettre::message::{MultiPart, SinglePart, header::ContentType};
use minijinja::Value;
use serde::{Deserialize, Serialize};

use crate::controller::Response;
use crate::error::{Error, Result};
use crate::jobs::Job;
use crate::view::h;

/// `mail(to:, subject:)`: an unrendered message.
#[derive(Clone, Debug)]
pub struct Mail {
    template: String,
    to: Vec<String>,
    cc: Vec<String>,
    bcc: Vec<String>,
    from: Option<String>,
    reply_to: Option<String>,
    subject: Option<String>,
    locals: Value,
    attachments: Vec<Attachment>,
}

/// `attachments["invoice.pdf"] = bytes`. An inline attachment's Content-ID is
/// its filename, so the HTML part shows it with `<img src="cid:logo.png">`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Attachment {
    pub filename: String,
    pub content_type: String,
    #[serde(with = "base64_bytes")]
    pub body: Vec<u8>,
    #[serde(default)]
    pub inline: bool,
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
    fn new(filename: &str, body: Vec<u8>, inline: bool) -> Self {
        let content_type = mime_guess::from_path(filename).first_or_octet_stream().to_string();
        Self { filename: filename.to_string(), content_type, body, inline }
    }

    fn part(&self) -> SinglePart {
        let content_type = ContentType::parse(&self.content_type).unwrap_or_else(|_| ContentType::parse("application/octet-stream").expect("valid mime"));
        let attachment = if self.inline {
            lettre::message::Attachment::new_inline_with_name(self.filename.clone(), self.filename.clone())
        } else {
            lettre::message::Attachment::new(self.filename.clone())
        };
        attachment.body(self.body.clone(), content_type)
    }
}

/// A rendered message, ready to deliver or inspect in tests.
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
}

impl Mail {
    /// `Mail::new("user_mailer/welcome")` renders `app/views/user_mailer/welcome.*`.
    pub fn new(template: &str) -> Self {
        Self {
            template: template.to_string(),
            to: vec![],
            cc: vec![],
            bcc: vec![],
            from: None,
            reply_to: None,
            subject: None,
            locals: Value::from(()),
            attachments: vec![],
        }
    }

    pub fn to(mut self, address: &str) -> Self {
        self.to.push(address.to_string());
        self
    }

    pub fn cc(mut self, address: &str) -> Self {
        self.cc.push(address.to_string());
        self
    }

    pub fn bcc(mut self, address: &str) -> Self {
        self.bcc.push(address.to_string());
        self
    }

    /// Defaults to `MAIL_FROM`, then `from@example.com` like `ApplicationMailer`.
    pub fn from(mut self, address: &str) -> Self {
        self.from = Some(address.to_string());
        self
    }

    pub fn reply_to(mut self, address: &str) -> Self {
        self.reply_to = Some(address.to_string());
        self
    }

    /// Defaults to `<mailer_scope>.<action>.subject` from I18n, then the humanized action name.
    pub fn subject(mut self, subject: &str) -> Self {
        self.subject = Some(subject.to_string());
        self
    }

    /// `ActionMailer::Base#default_i18n_subject`: translates `<mailer_scope>.<action>.subject`
    /// with interpolation variables, falling back to the humanized action name.
    pub fn default_i18n_subject(mut self, vars: &[(&str, &str)]) -> Self {
        self.subject = Some(self.i18n_subject(vars));
        self
    }

    fn i18n_subject(&self, vars: &[(&str, &str)]) -> String {
        let (mailer, action) = self.template.rsplit_once('/').unwrap_or(("", &self.template));
        let scope = if mailer.is_empty() { action.to_string() } else { format!("{}.{action}", mailer.replace('/', ".")) };
        let mut builder = crate::i18n::translate("subject").scope(scope).default_text(crate::record::humanize(action));
        for (k, v) in vars {
            builder = builder.var(*k, *v);
        }
        builder.resolve()
    }

    /// The template's variables: `.with(context! { user })`.
    pub fn with(mut self, locals: Value) -> Self {
        self.locals = locals;
        self
    }

    /// `attachments["invoice.pdf"] = bytes`, content type guessed from the name.
    pub fn attach(mut self, filename: &str, body: impl Into<Vec<u8>>) -> Self {
        self.attachments.push(Attachment::new(filename, body.into(), false));
        self
    }

    /// `attachments.inline["logo.png"] = bytes`, shown with `<img src="cid:logo.png">`.
    pub fn attach_inline(mut self, filename: &str, body: impl Into<Vec<u8>>) -> Self {
        self.attachments.push(Attachment::new(filename, body.into(), true));
        self
    }

    /// Renders the HTML and text parts.
    pub fn render(&self) -> Result<Message> {
        let html = crate::view::render_mail(&self.template, "html", &self.locals)?;
        let text = crate::view::render_mail(&self.template, "text", &self.locals)?;
        if html.is_none() && text.is_none() {
            return Err(Error::Other(format!("Missing template {0}.html.jinja or {0}.text.jinja in app/views", self.template)));
        }
        let (mailer, action) = self.template.rsplit_once('/').unwrap_or(("", &self.template));
        let host = crate::app::current().map_or_else(|| "localhost".into(), |a| a.default_host.clone());
        let now = jiff::tz::Offset::UTC.to_timestamp(crate::now()).expect("UTC datetime");
        Ok(Message {
            id: message_id(now.as_microsecond(), host.split(':').next().unwrap_or("localhost")),
            mailer: format!("{}#{action}", cruet::to_pascal_case(mailer)),
            from: self.from.clone().or_else(|| std::env::var("MAIL_FROM").ok()).unwrap_or_else(|| "from@example.com".into()),
            to: self.to.clone(),
            cc: self.cc.clone(),
            bcc: self.bcc.clone(),
            reply_to: self.reply_to.clone(),
            subject: self.subject.clone().unwrap_or_else(|| self.i18n_subject(&[])),
            html,
            text,
            date: jiff::fmt::rfc2822::to_string(&now.to_zoned_datetime(jiff::tz::TimeZone::UTC)).expect("RFC 2822 date"),
            attachments: self.attachments.clone(),
        })
    }

    /// `.deliver_now`
    pub fn deliver_now(self) -> Result<Message> {
        let started = Instant::now();
        let message = self.render()?;
        crate::log(format!("{}: processed outbound mail in {:.1}ms", message.mailer, started.elapsed().as_secs_f64() * 1000.0));
        message.deliver()?;
        Ok(message)
    }

    /// `.deliver_later`: renders now, delivers from a background job.
    pub fn deliver_later(self) -> Result<crate::jobs::EnqueuedJob> {
        MailDeliveryJob { message: self.render()? }.perform_later()
    }
}

/// `<timestamp>.<random hex>@<host>.mail`: the timestamp keeps the dev inbox in
/// order, the random part keeps ids unique across threads and processes.
fn message_id(timestamp_micros: i64, host: &str) -> String {
    let mut bytes = [0u8; 8];
    rand::fill(&mut bytes);
    format!("{timestamp_micros}.{}@{host}.mail", hex::encode(bytes))
}

/// One pooled transport per process, rebuilt if `SMTP_URL` changes. A bad
/// URL is not cached, so each delivery reports it.
fn smtp_transport() -> Result<lettre::SmtpTransport> {
    static TRANSPORT: Mutex<Option<(String, lettre::SmtpTransport)>> = Mutex::new(None);
    let url = std::env::var("SMTP_URL").map_err(|_| Error::Other("SMTP_URL is not set".into()))?;
    let mut cached = TRANSPORT.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some((cached_url, transport)) = cached.as_ref()
        && *cached_url == url
    {
        return Ok(transport.clone());
    }
    let transport = lettre::SmtpTransport::from_url(&url).map_err(|e| Error::Other(format!("SMTP_URL: {e}")))?.build();
    *cached = Some((url, transport.clone()));
    Ok(transport)
}

thread_local! {
    // Per thread, so parallel tests each see only their own mail.
    static DELIVERIES: std::cell::RefCell<Vec<Message>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// `ActionMailer::Base.deliveries` in the test environment.
pub fn deliveries() -> Vec<Message> {
    DELIVERIES.with(|d| d.borrow().clone())
}

pub fn clear_deliveries() {
    DELIVERIES.with(|d| d.borrow_mut().clear());
}

fn delivery_method() -> String {
    if let Ok(m) = std::env::var("NAILS_MAIL_DELIVERY") {
        return m;
    }
    if crate::app::current().is_some_and(|a| a.env == "test") {
        return "test".into();
    }
    match std::env::var("NAILS_ENV").as_deref() {
        Ok("test") => "test".into(),
        Ok("production") => "smtp".into(),
        _ => "file".into(),
    }
}

impl Message {
    pub fn deliver(&self) -> Result<()> {
        let started = Instant::now();
        match delivery_method().as_str() {
            "test" => DELIVERIES.with(|d| d.borrow_mut().push(self.clone())),
            "smtp" => {
                use lettre::Transport;
                smtp_transport()?.send(&self.to_lettre()?).map_err(|e| Error::Other(format!("SMTP delivery failed: {e}")))?;
            }
            _ => {
                let dir = crate::app::current().map_or_else(|| std::env::current_dir().unwrap_or_default(), |a| a.root.clone()).join("tmp/mails");
                std::fs::create_dir_all(&dir)?;
                let file = dir.join(format!("{}.json", self.file_id()));
                std::fs::write(file, serde_json::to_vec_pretty(self).map_err(|e| Error::Other(e.to_string()))?)?;
            }
        }
        crate::log(format!(
            "Delivered mail {} ({:.1}ms)\nDate: {}\nFrom: {}\nTo: {}\nSubject: {}",
            self.id,
            started.elapsed().as_secs_f64() * 1000.0,
            self.date,
            self.from,
            self.to.join(", "),
            self.subject
        ));
        Ok(())
    }

    fn file_id(&self) -> String {
        self.id.split('@').next().unwrap_or(&self.id).replace('.', "-")
    }

    /// The RFC 5322 message, for SMTP or saving as `.eml`.
    pub fn to_lettre(&self) -> Result<lettre::Message> {
        let addr = |a: &str| a.parse().map_err(|e| Error::Other(format!("invalid address {a:?}: {e}")));
        let mut b = lettre::Message::builder().message_id(Some(format!("<{}>", self.id))).from(addr(&self.from)?).subject(self.subject.clone());
        if let Ok(date) = jiff::fmt::rfc2822::parse(&self.date)
            && let Ok(sys) = std::time::SystemTime::try_from(date.timestamp())
        {
            b = b.date(sys);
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
        if self.attachments.is_empty() {
            let built = match (&self.html, &self.text) {
                (Some(html), Some(text)) => b.multipart(MultiPart::alternative_plain_html(text.clone(), html.clone())),
                (Some(html), None) => b.header(ContentType::TEXT_HTML).body(html.clone()),
                (None, Some(text)) => b.header(ContentType::TEXT_PLAIN).body(text.clone()),
                (None, None) => return Err(Error::Other("message has no body".into())),
            };
            return built.map_err(|e| Error::Other(format!("could not build message: {e}")));
        }
        // mixed(alternative(text, related(html, inline...)), attachments...), like Rails.
        let (inline, attached): (Vec<_>, Vec<_>) = self.attachments.iter().partition(|a| a.inline && self.html.is_some());
        let html = self.html.clone().map(|html| {
            if inline.is_empty() {
                Part::Single(SinglePart::html(html))
            } else {
                Part::Multi(inline.iter().fold(MultiPart::related().singlepart(SinglePart::html(html)), |m, a| m.singlepart(a.part())))
            }
        });
        let body = match (html, &self.text) {
            (Some(html), Some(text)) => Part::Multi(html.add_to(MultiPart::alternative().singlepart(SinglePart::plain(text.clone())))),
            (Some(html), None) => html,
            (None, Some(text)) => Part::Single(SinglePart::plain(text.clone())),
            (None, None) => return Err(Error::Other("message has no body".into())),
        };
        let mixed = attached.iter().fold(body.add_to(MultiPart::mixed().build()), |m, a| m.singlepart(a.part()));
        b.multipart(mixed).map_err(|e| Error::Other(format!("could not build message: {e}")))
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

/// `ActionMailer::MailDeliveryJob`
#[derive(Serialize, Deserialize)]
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

/// `ActionMailer::Preview`s, registered with `Application::mailer_previews`:
/// `p.add("user_mailer/welcome", || Ok(UserMailer::welcome(&User::first()?.unwrap())))`.
#[derive(Clone, Default)]
pub struct MailerPreviews(Vec<(String, Preview)>);

type Preview = fn() -> Result<Mail>;

impl MailerPreviews {
    pub fn add(&mut self, name: &str, mail: Preview) {
        self.0.push((name.to_string(), mail));
    }
}

static PREVIEWS: OnceLock<MailerPreviews> = OnceLock::new();

pub(crate) fn install_previews(previews: MailerPreviews) {
    let _ = PREVIEWS.set(previews);
}

/// Renders a registered preview without delivering it.
pub fn preview(name: &str) -> Result<Message> {
    let (_, mail) = PREVIEWS.get().and_then(|p| p.0.iter().find(|(n, _)| n == name)).ok_or_else(|| Error::Other(format!("No mailer preview named {name}")))?;
    mail()?.render()
}

fn page(status: u16, title: &str, body: String) -> Response {
    let style = "body{font-family:system-ui,sans-serif;margin:0;color:#261b23}header{background:#c52f24;color:#fff;padding:1rem 2rem}h1{margin:0;font-size:1.4rem}main{padding:1rem 2rem}table{border-collapse:collapse;width:100%}td,th{padding:.4rem .6rem;border-bottom:1px solid #eee;text-align:left}a{color:#c52f24}iframe{width:100%;height:60vh;border:1px solid #ddd}pre{background:#f6f6f6;padding:1rem;white-space:pre-wrap}dl{display:grid;grid-template-columns:max-content 1fr;gap:.2rem 1rem}dt{font-weight:600}";
    Response::html(
        status,
        format!(
            "<!DOCTYPE html><html><head><title>{0}</title><style>{style}</style></head><body><header><h1>{0}</h1></header><main>{body}</main></body></html>",
            h(title)
        ),
    )
}

/// Headers, attachments and both parts, with inline images as data URIs.
fn show(back: &str, m: &Message) -> String {
    let mut body = format!(
        "<p>{back}</p><dl><dt>From</dt><dd>{}</dd><dt>To</dt><dd>{}</dd><dt>Subject</dt><dd>{}</dd><dt>Date</dt><dd>{}</dd><dt>Mailer</dt><dd>{}</dd>",
        h(&m.from),
        h(&m.to.join(", ")),
        h(&m.subject),
        h(&m.date),
        h(&m.mailer)
    );
    if !m.attachments.is_empty() {
        let names: Vec<String> = m.attachments.iter().map(|a| format!("{} ({}, {} bytes)", h(&a.filename), h(&a.content_type), a.body.len())).collect();
        body.push_str(&format!("<dt>Attachments</dt><dd>{}</dd>", names.join("<br>")));
    }
    body.push_str("</dl>");
    if let Some(html) = &m.html {
        let html = m
            .attachments
            .iter()
            .filter(|a| a.inline)
            .fold(html.clone(), |html, a| html.replace(&format!("cid:{}", a.filename), &format!("data:{};base64,{}", a.content_type, B64.encode(&a.body))));
        body.push_str(&format!("<h2>HTML</h2><iframe sandbox srcdoc=\"{}\"></iframe>", h(&html)));
    }
    if let Some(text) = &m.text {
        body.push_str(&format!("<h2>Text</h2><pre>{}</pre>", h(text)));
    }
    body
}

/// `/rails/mailers` in development: `/nails/mailers` lists the previews,
/// `/nails/mailers/<mailer>` one mailer's, `/nails/mailers/<mailer>/<action>` renders one.
pub(crate) fn previews_page(path: &str) -> Option<Response> {
    let name = path.strip_prefix("/nails/mailers")?;
    if !name.is_empty() && !name.starts_with('/') {
        return None;
    }
    let name = name.trim_matches('/');
    let previews = PREVIEWS.get().map_or_default(|p| p.0.as_slice());
    if !name.contains('/') {
        let rows: String = previews
            .iter()
            .filter(|(n, _)| name.is_empty() || n.split('/').next() == Some(name))
            .map(|(n, _)| format!("<tr><td><a href=\"/nails/mailers/{0}\">{0}</a></td></tr>", h(n)))
            .collect();
        let body = if rows.is_empty() {
            "<p>No mailer previews. Register them with <code>Application::mailer_previews</code>.</p>".to_string()
        } else {
            format!("<table>{rows}</table>")
        };
        return Some(page(200, "Mailer previews", body));
    }
    if !previews.iter().any(|(n, _)| n == name) {
        return None;
    }
    let back = "<a href=\"/nails/mailers\">&larr; Previews</a>";
    Some(match preview(name) {
        Ok(m) => page(200, &m.subject, show(back, &m)),
        Err(e) => page(500, name, format!("<p>{back}</p><pre>{}</pre>", h(&e.to_string()))),
    })
}

/// The development inbox at `/nails/mails`, like `letter_opener_web`.
pub(crate) fn inbox(root: &std::path::Path, path: &str) -> Option<Response> {
    let rest = path.strip_prefix("/nails/mails")?;
    let dir = root.join("tmp/mails");
    let read = |file: &std::path::Path| -> Option<Message> { serde_json::from_slice(&std::fs::read(file).ok()?).ok() };

    let id = rest.trim_matches('/');
    if id.is_empty() {
        let mut files: Vec<_> =
            std::fs::read_dir(&dir).into_iter().flatten().flatten().map(|e| e.path()).filter(|p| p.extension().is_some_and(|e| e == "json")).collect();
        files.sort();
        files.reverse();
        let rows: String = files
            .iter()
            .filter_map(|f| Some((f.file_stem()?.to_string_lossy().into_owned(), read(f)?)))
            .map(|(id, m)| {
                format!(
                    "<tr><td><a href=\"/nails/mails/{id}\">{}</a></td><td>{}</td><td>{}</td><td>{}</td></tr>",
                    h(&m.subject),
                    h(&m.to.join(", ")),
                    h(&m.mailer),
                    h(&m.date)
                )
            })
            .collect();
        let body = if rows.is_empty() {
            "<p>No mail delivered yet.</p>".to_string()
        } else {
            format!("<table><tr><th>Subject</th><th>To</th><th>Mailer</th><th>Date</th></tr>{rows}</table>")
        };
        return Some(page(200, "Mail inbox", body));
    }
    if id.contains('/') || id.contains("..") {
        return None;
    }
    let m = read(&dir.join(format!("{id}.json")))?;
    Some(page(200, &m.subject, show("<a href=\"/nails/mails\">&larr; Inbox</a>", &m)))
}

#[cfg(test)]
mod tests {
    #[test]
    fn message_ids_are_unique_within_the_same_microsecond() {
        assert_ne!(super::message_id(1, "localhost"), super::message_id(1, "localhost"));
    }
}
