//! `ActionMailer::Preview`, `InlinePreviewInterceptor`, `/rails/mailers` &
//! `/nails/mailers`, and the development inbox at `/nails/mails`.

use std::sync::{Arc, OnceLock, RwLock};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use regex::Regex;

use crate::controller::Response;
use crate::error::{Error, Result};
use crate::mailer::base::MessageDelivery;
use crate::mailer::delivery;
use crate::mailer::message::Message;
use crate::params::Params;
use crate::view::h;

/// `ActionMailer::Previews`: transforms a rendered message before it is previewed.
pub trait PreviewInterceptor: Send + Sync {
    fn name(&self) -> &str;
    fn previewing_email(&self, message: &mut Message) -> Result<()>;
}

/// `ActionMailer::InlinePreviewInterceptor`: converts `<img src="cid:...">` references
/// in the HTML part into inline `data:<mime>;base64,...` URLs for browser previews.
pub struct InlinePreviewInterceptor;

impl InlinePreviewInterceptor {
    pub const NAME: &str = "ActionMailer::InlinePreviewInterceptor";

    /// Transforms `cid:` image sources in `message.html` into `data:` URLs in place.
    pub fn transform(message: &mut Message) {
        let Some(html) = message.html.as_ref() else {
            return;
        };
        static PATTERN: OnceLock<Regex> = OnceLock::new();
        let re = PATTERN.get_or_init(|| Regex::new(r#"(?i)src=(?:"cid:([^"]+)"|'cid:([^']+)')"#).expect("valid cid regex"));
        let replaced = re.replace_all(html, |caps: &regex::Captures<'_>| {
            let cid = caps.get(1).or_else(|| caps.get(2)).map_or("", |m| m.as_str());
            if let Some(att) = message.attachments.iter().find(|a| a.inline && a.cid() == cid) {
                format!(r#"src="data:{};base64,{}""#, att.content_type, B64.encode(&att.body))
            } else {
                caps[0].to_string()
            }
        });
        message.html = Some(replaced.into_owned());
    }
}

impl PreviewInterceptor for InlinePreviewInterceptor {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn previewing_email(&self, message: &mut Message) -> Result<()> {
        Self::transform(message);
        Ok(())
    }
}

static PREVIEW_INTERCEPTORS: RwLock<Option<Vec<Arc<dyn PreviewInterceptor>>>> = RwLock::new(None);

fn with_preview_interceptors<R>(f: impl FnOnce(&mut Vec<Arc<dyn PreviewInterceptor>>) -> R) -> R {
    let mut guard = PREVIEW_INTERCEPTORS.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    let list = guard.get_or_insert_with(|| vec![Arc::new(InlinePreviewInterceptor)]);
    f(list)
}

/// `ActionMailer::Base.register_preview_interceptor`.
pub fn register_preview_interceptor(interceptor: Arc<dyn PreviewInterceptor>) {
    with_preview_interceptors(|list| {
        if !list.iter().any(|i| i.name() == interceptor.name()) {
            list.push(interceptor);
        }
    });
}

/// `ActionMailer::Base.unregister_preview_interceptor`.
pub fn unregister_preview_interceptor(name: &str) {
    with_preview_interceptors(|list| list.retain(|i| i.name() != name));
}

/// Resets preview interceptors back to the default (`[InlinePreviewInterceptor]`).
pub fn reset_preview_interceptors() {
    let mut guard = PREVIEW_INTERCEPTORS.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    *guard = Some(vec![Arc::new(InlinePreviewInterceptor)]);
}

fn inform_preview_interceptors(message: &mut Message) -> Result<()> {
    let interceptors = with_preview_interceptors(|list| list.clone());
    for interceptor in interceptors {
        interceptor.previewing_email(message)?;
    }
    Ok(())
}

type PreviewFn = Arc<dyn Fn(&Params) -> Result<Message> + Send + Sync>;

/// `ActionMailer::Preview`s, registered with `Application::mailer_previews`:
/// `p.add("user_mailer/welcome", || Ok(UserMailer::welcome(&User::first()?.unwrap())))`.
#[derive(Clone, Default)]
pub struct MailerPreviews(Vec<(String, PreviewFn)>);

impl MailerPreviews {
    /// Registers a zero-argument preview returning a [`crate::Mail`].
    pub fn add(&mut self, name: &str, mail: fn() -> Result<crate::mailer::Mail>) {
        self.0.push((name.to_string(), Arc::new(move |_| mail()?.render())));
    }

    /// Registers a preview that receives request query [`Params`] (`ActionMailer::Preview#params`).
    pub fn add_with_params(&mut self, name: &str, f: impl Fn(&Params) -> Result<crate::mailer::Mail> + Send + Sync + 'static) {
        self.0.push((name.to_string(), Arc::new(move |params| f(params)?.render())));
    }

    /// Registers a preview returning a [`MessageDelivery`].
    pub fn add_delivery(&mut self, name: &str, f: impl Fn(&Params) -> Result<MessageDelivery> + Send + Sync + 'static) {
        self.0.push((
            name.to_string(),
            Arc::new(move |params| {
                let delivery = f(params)?;
                delivery.message()?.ok_or_else(|| Error::Other("Mailer preview produced no message".into()))
            }),
        ));
    }

    /// Lists all registered preview names.
    pub fn names(&self) -> Vec<&str> {
        self.0.iter().map(|(n, _)| n.as_str()).collect()
    }
}

static PREVIEWS: RwLock<Option<MailerPreviews>> = RwLock::new(None);

pub(crate) fn install_previews(previews: MailerPreviews) {
    let mut guard = PREVIEWS.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    *guard = Some(previews);
}

/// Renders a registered preview without delivering it, running all registered
/// preview interceptors (including [`InlinePreviewInterceptor`]).
pub fn preview(name: &str) -> Result<Message> {
    preview_with_params(name, &Params::new())
}

/// Renders a registered preview with query [`Params`], running all preview interceptors.
pub fn preview_with_params(name: &str, params: &Params) -> Result<Message> {
    let func = PREVIEWS
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .as_ref()
        .and_then(|p| p.0.iter().find(|(n, _)| n == name).map(|(_, f)| f.clone()))
        .ok_or_else(|| Error::Other(format!("No mailer preview named {name}")))?;
    let mut msg = func(params)?;
    inform_preview_interceptors(&mut msg)?;
    Ok(msg)
}

pub(crate) fn dev_page(status: u16, title: &str, body: String) -> Response {
    let style = "body{font-family:system-ui,sans-serif;margin:0;color:#261b23}header{background:#c52f24;color:#fff;padding:1rem 2rem}h1{margin:0;font-size:1.4rem}main{padding:1rem 2rem}table{border-collapse:collapse;width:100%;margin-top:1rem}td,th{padding:.4rem .6rem;border-bottom:1px solid #eee;text-align:left}a{color:#c52f24}iframe{width:100%;height:60vh;border:1px solid #ddd}pre{background:#f6f6f6;padding:1rem;white-space:pre-wrap}dl{display:grid;grid-template-columns:max-content 1fr;gap:.2rem 1rem}dt{font-weight:600}label{font-weight:600;display:block;margin-top:.6rem}input[type=text],textarea{width:min(40rem,100%);padding:.4rem;font-family:inherit}button,input[type=submit]{margin-top:.8rem;padding:.4rem .9rem;cursor:pointer}ul.actions{display:flex;gap:.5rem;list-style:none;padding:0}";
    Response::html(
        status,
        format!(
            "<!DOCTYPE html><html><head><title>{0}</title><style>{style}</style></head><body><header><h1>{0}</h1></header><main>{body}</main></body></html>",
            h(title)
        ),
    )
}

fn page(status: u16, title: &str, body: String) -> Response {
    dev_page(status, title, body)
}

/// Headers, attachments and both parts (with inline images already transformed by
/// `InlinePreviewInterceptor` for previews, or transformed on render for the inbox).
fn show(back: &str, download_prefix: Option<&str>, m: &Message) -> String {
    let mut body = format!("<p>{back}</p><dl><dt>From</dt><dd>{}</dd><dt>To</dt><dd>{}</dd>", h(&m.from), h(&m.to.join(", ")));
    if !m.cc.is_empty() {
        body.push_str(&format!("<dt>CC</dt><dd>{}</dd>", h(&m.cc.join(", "))));
    }
    if !m.bcc.is_empty() {
        body.push_str(&format!("<dt>BCC</dt><dd>{}</dd>", h(&m.bcc.join(", "))));
    }
    if let Some(reply_to) = &m.reply_to {
        body.push_str(&format!("<dt>Reply-To</dt><dd>{}</dd>", h(reply_to)));
    }
    body.push_str(&format!("<dt>Subject</dt><dd>{}</dd><dt>Date</dt><dd>{}</dd><dt>Mailer</dt><dd>{}</dd>", h(&m.subject), h(&m.date), h(&m.mailer)));
    if !m.attachments.is_empty() {
        let names: Vec<String> = m
            .attachments
            .iter()
            .map(|a| {
                let label = format!("{} ({}, {} bytes)", h(&a.filename), h(&a.content_type), a.body.len());
                match download_prefix {
                    Some(dl) => format!("<a href=\"{dl}?filename={}\">{label}</a>", h(&a.filename)),
                    None => label,
                }
            })
            .collect();
        body.push_str(&format!("<dt>Attachments</dt><dd>{}</dd>", names.join("<br>")));
    }
    if let Some(dl) = download_prefix {
        body.push_str(&format!("<dt>Download</dt><dd><a href=\"{dl}\">Download .eml</a></dd>"));
    }
    body.push_str("</dl>");
    if let Some(html) = &m.html {
        let mut cloned = m.clone();
        InlinePreviewInterceptor::transform(&mut cloned);
        let rendered_html = cloned.html.as_deref().unwrap_or(html);
        body.push_str(&format!("<h2>HTML</h2><iframe sandbox srcdoc=\"{}\"></iframe>", h(rendered_html)));
    }
    if let Some(text) = &m.text {
        body.push_str(&format!("<h2>Text</h2><pre>{}</pre>", h(text)));
    }
    body
}

/// `/rails/mailers` and `/nails/mailers` in development (or whenever `show_previews` is true):
/// - `/<prefix>/mailers`: lists all previews
/// - `/<prefix>/mailers/<mailer>`: lists one mailer's previews
/// - `/<prefix>/mailers/<mailer>/<action>`: renders one preview (`?part=text/html|text/plain`)
/// - `/<prefix>/mailers/download/<mailer>/<action>`: downloads raw `.eml` (or `?filename=...` attachment)
pub(crate) fn previews_page(path: &str, params: &Params) -> Option<Response> {
    if !delivery::config().resolved_show_previews() {
        return None;
    }
    let (prefix, rest) = if let Some(r) = path.strip_prefix("/nails/mailers") {
        ("/nails/mailers", r)
    } else {
        let r = path.strip_prefix("/rails/mailers")?;
        ("/rails/mailers", r)
    };
    if !rest.is_empty() && !rest.starts_with('/') {
        return None;
    }
    let name = rest.trim_matches('/');

    // `/rails/mailers/download/*path`
    if let Some(dl_name) = name.strip_prefix("download/") {
        return Some(match preview_with_params(dl_name, params) {
            Ok(m) => {
                if let Some(filename) = params.get("filename")
                    && let Some(att) = m.attachments.iter().find(|a| a.filename == filename)
                {
                    return Some(
                        Response::new(200, &att.content_type, att.body.clone())
                            .header("content-disposition", &format!("attachment; filename=\"{}\"", att.filename.replace('"', ""))),
                    );
                }
                match m.to_rfc822(false) {
                    Ok(eml) => {
                        let slug = dl_name.replace('/', "_");
                        Response::new(200, "message/rfc822", eml).header("content-disposition", &format!("attachment; filename=\"{slug}.eml\""))
                    }
                    Err(e) => page(500, dl_name, format!("<pre>{}</pre>", h(&e.to_string()))),
                }
            }
            Err(_) => Response::text(404, "Not Found"),
        });
    }

    let names: Vec<String> =
        PREVIEWS.read().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref().map_or_default(|p| p.0.iter().map(|(n, _)| n.clone()).collect());

    if !name.contains('/') {
        let rows: String = names
            .iter()
            .filter(|n| name.is_empty() || n.split('/').next() == Some(name))
            .map(|n| format!("<tr><td><a href=\"{prefix}/{0}\">{0}</a></td></tr>", h(n)))
            .collect();
        let body = if rows.is_empty() {
            "<p>No mailer previews. Register them with <code>Application::mailer_previews</code>.</p>".to_string()
        } else {
            format!("<table>{rows}</table>")
        };
        return Some(page(200, "Mailer previews", body));
    }
    if !names.iter().any(|n| n == name) {
        return None;
    }
    let back = format!("<a href=\"{prefix}\">&larr; Previews</a>");
    let dl = format!("{prefix}/download/{name}");
    Some(match preview_with_params(name, params) {
        Ok(m) => {
            if let Some(part) = params.get("part")
                && let Some(content) = m.part_body(part)
            {
                let ct = if part.contains("html") { "text/html; charset=utf-8" } else { "text/plain; charset=utf-8" };
                return Some(Response::new(200, ct, content));
            }
            page(200, &m.subject, show(&back, Some(&dl), &m))
        }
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
    Some(page(200, &m.subject, show("<a href=\"/nails/mails\">&larr; Inbox</a>", None, &m)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mailer::message::Attachment;

    // Rails: ActionMailer::InlinePreviewInterceptor
    // https://api.rubyonrails.org/v8.1.0/classes/ActionMailer/InlinePreviewInterceptor.html
    #[test]
    fn inline_preview_interceptor_replaces_single_and_double_quoted_cid() {
        let mut msg = Message {
            html: Some(r#"<img src="cid:logo.png"><img SRC='cid:badge.png'><img src="cid:missing.png">"#.into()),
            attachments: vec![Attachment::new("logo.png", b"PNG1".to_vec(), true), Attachment::new("badge.png", b"PNG2".to_vec(), true)],
            ..Default::default()
        };
        InlinePreviewInterceptor::transform(&mut msg);
        let html = msg.html.unwrap();
        assert!(html.contains(&format!(r#"src="data:image/png;base64,{}""#, B64.encode(b"PNG1"))), "{html}");
        assert!(html.contains(&format!(r#"src="data:image/png;base64,{}""#, B64.encode(b"PNG2"))), "{html}");
        assert!(html.contains(r#"src="cid:missing.png""#), "{html}");
    }
}
