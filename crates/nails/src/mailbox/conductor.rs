//! Development Action Mailbox Conductor UI (`Rails::Conductor::ActionMailbox::*`).
//!
//! Mounted at both `/rails/conductor/action_mailbox/*` and `/nails/conductor/action_mailbox/*`.
//! Returns `403 Forbidden` outside the development environment, matching `Rails::Conductor::BaseController`.

use crate::controller::{Request, Response};
use crate::error::{Error, Result};
use crate::mailbox::inbound_email::InboundEmail;
use crate::mailbox::ingresses::parse_multipart_form;
use crate::mailer::{Attachment, MailError, Message};
use crate::params::Params;
use crate::view::{dev_page, h};

/// Thin RFC 5322 builder backed by [`Message`] (used by the development Conductor
/// and Action Mailbox test helpers).
#[derive(Clone, Debug, Default)]
pub struct InboundMailBuilder {
    msg: Message,
}

impl InboundMailBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from(mut self, addr: impl Into<String>) -> Self {
        let s = addr.into();
        if !s.trim().is_empty() {
            self.msg.from = s;
        }
        self
    }

    pub fn to(mut self, addr: impl Into<String>) -> Self {
        let s = addr.into();
        if !s.trim().is_empty() {
            self.msg.to.push(s);
        }
        self
    }

    pub fn cc(mut self, addr: impl Into<String>) -> Self {
        let s = addr.into();
        if !s.trim().is_empty() {
            self.msg.cc.push(s);
        }
        self
    }

    pub fn bcc(mut self, addr: impl Into<String>) -> Self {
        let s = addr.into();
        if !s.trim().is_empty() {
            self.msg.bcc.push(s);
        }
        self
    }

    pub fn reply_to(mut self, addr: impl Into<String>) -> Self {
        self.msg.reply_to = Some(addr.into());
        self
    }

    pub fn x_original_to(mut self, addr: impl Into<String>) -> Self {
        let s = addr.into();
        if !s.trim().is_empty() {
            self.msg.headers.push(("X-Original-To".into(), s));
        }
        self
    }

    pub fn in_reply_to(mut self, id: impl Into<String>) -> Self {
        let s = id.into();
        if !s.trim().is_empty() {
            self.msg.headers.push(("In-Reply-To".into(), s));
        }
        self
    }

    pub fn subject(mut self, subject: impl Into<String>) -> Self {
        self.msg.subject = subject.into();
        self
    }

    pub fn body(mut self, body: impl Into<String>) -> Self {
        self.msg.text = Some(body.into());
        self
    }

    pub fn html_body(mut self, html: impl Into<String>) -> Self {
        self.msg.html = Some(html.into());
        self
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.msg.headers.push((name.into(), value.into()));
        self
    }

    pub fn attach(mut self, filename: impl Into<String>, body: impl Into<Vec<u8>>) -> Self {
        self.msg.attachments.push(Attachment::new(filename, body));
        self
    }

    pub fn attach_inline(mut self, filename: impl Into<String>, body: impl Into<Vec<u8>>) -> Self {
        self.msg.attachments.push(Attachment::inline(filename, body));
        self
    }

    pub fn attach_with(mut self, attachment: Attachment) -> Self {
        self.msg.attachments.push(attachment);
        self
    }

    /// Renders this builder to raw RFC 5322 bytes with `Bcc` preserved in headers.
    pub fn to_rfc822(&self) -> Result<Vec<u8>> {
        let now =
            jiff::tz::Offset::UTC.to_timestamp(crate::now()).map_err(|e| Error::Mailer(MailError::InvalidMessage(format!("invalid UTC timestamp: {e}"))))?;
        let mut msg = self.msg.clone();
        msg.id = crate::mailer::message_id(now.as_microsecond(), "example.com");
        msg.date = jiff::fmt::rfc2822::to_string(&now.to_zoned_datetime(jiff::tz::TimeZone::UTC))
            .map_err(|e| Error::Mailer(MailError::InvalidMessage(format!("invalid RFC 2822 date: {e}"))))?;
        if msg.text.is_none() && msg.html.is_none() {
            msg.text = Some(String::new());
        }
        msg.to_rfc822_with_bcc()
    }
}

/// Handles any `/rails/conductor/action_mailbox/*` or `/nails/conductor/action_mailbox/*` request.
pub(crate) fn handle_conductor(
    env: &str,
    api_only: bool,
    request: &Request,
    params: &Params,
    body: &[u8],
    session: &mut crate::session::Session,
) -> Option<Response> {
    let (prefix, sub) = if let Some(s) = request.path.strip_prefix("/rails/conductor/action_mailbox") {
        ("/rails/conductor/action_mailbox", s)
    } else {
        let s = request.path.strip_prefix("/nails/conductor/action_mailbox")?;
        ("/nails/conductor/action_mailbox", s)
    };

    // `Rails::Conductor::BaseController#ensure_development_env`
    if env != "development" {
        return Some(Response { status: 403, headers: Vec::new(), body: Vec::new() });
    }

    let method = request.method.as_str();
    let trimmed = sub.trim_end_matches('/');

    // Parse multipart once if needed so both CSRF verification and form handling share the fields.
    let ct = request.header("content-type").unwrap_or("");
    let multipart_fields =
        if method == "POST" && ct.to_ascii_lowercase().starts_with("multipart/form-data") { Some(parse_multipart_form(ct, body)) } else { None };

    if method == "POST" {
        if !is_same_origin(request) {
            return Some(layout("Forbidden", 403, "<h1>403 Forbidden</h1><p>Cross-origin Conductor POST rejected.</p>".into()));
        }
        if !api_only {
            let multipart_token = multipart_fields
                .as_ref()
                .and_then(|fields| fields.iter().find(|f| f.filename.is_none() && f.name == "authenticity_token"))
                .map(|f| String::from_utf8_lossy(&f.body).into_owned());
            let submitted = params.get("authenticity_token").or_else(|| request.header("x-csrf-token")).or(multipart_token.as_deref());
            if !session.verify_csrf(submitted) {
                return Some(layout(
                    "Invalid Authenticity Token",
                    422,
                    "<h1>422 Unprocessable Content</h1><p>Can't verify CSRF token authenticity.</p>".into(),
                ));
            }
        }
    }

    let csrf_input =
        if api_only { String::new() } else { format!("<input type=\"hidden\" name=\"authenticity_token\" value=\"{}\">", h(&session.csrf_token())) };

    let res = match (method, trimmed) {
        ("GET", "" | "/inbound_emails") => index(prefix),
        ("GET", "/inbound_emails/new") => Ok(new_form(prefix, params, &csrf_input)),
        ("POST", "/inbound_emails") => create(prefix, params, multipart_fields.as_deref()),
        ("GET", "/inbound_emails/sources/new") => Ok(new_source_form(prefix, &csrf_input)),
        ("POST", "/inbound_emails/sources") => create_source(prefix, params),
        ("GET", rest) if rest.starts_with("/inbound_emails/") => {
            let id_str = rest.strip_prefix("/inbound_emails/")?;
            if id_str.contains('/') {
                return None;
            }
            show(prefix, id_str, &csrf_input)
        }
        ("POST", rest) if rest.ends_with("/reroute") => {
            let id_str = rest.trim_start_matches('/').strip_suffix("/reroute").unwrap_or("");
            if id_str.contains('/') {
                return None;
            }
            reroute(prefix, id_str)
        }
        ("POST", rest) if rest.ends_with("/incinerate") => {
            let id_str = rest.trim_start_matches('/').strip_suffix("/incinerate").unwrap_or("");
            if id_str.contains('/') {
                return None;
            }
            incinerate(prefix, id_str)
        }
        _ => return None,
    };

    Some(match res {
        Ok(resp) => resp,
        Err(crate::Error::RecordNotFound(msg)) => layout("Not Found", 404, format!("<h1>404 Not Found</h1><p>{}</p>", h(&msg))),
        Err(e) => layout("Error", 500, format!("<h1>500 Internal Server Error</h1><pre>{}</pre>", h(&e.to_string()))),
    })
}

fn is_same_origin(request: &Request) -> bool {
    if let Some(site) = request.header("sec-fetch-site") {
        let s = site.trim();
        if !s.eq_ignore_ascii_case("same-origin") && !s.eq_ignore_ascii_case("none") {
            return false;
        }
    }
    if let Some(origin) = request.header("origin") {
        let origin_host = origin.trim().strip_prefix("https://").or_else(|| origin.trim().strip_prefix("http://")).and_then(|rest| rest.split('/').next());
        let req_host = request.header("host").map(str::trim);
        if origin_host.is_none() || req_host.is_some_and(|h| !h.is_empty() && origin_host.is_some_and(|oh| !oh.eq_ignore_ascii_case(h))) {
            return false;
        }
    }
    true
}

fn layout(title: &str, status: u16, body: String) -> Response {
    dev_page(status, &format!("Rails Conductor: {title}"), body)
}

fn index(prefix: &str) -> Result<Response> {
    let emails = InboundEmail::order_newest()?;
    let rows: String = emails
        .iter()
        .map(|e| format!("<tr><td><a href=\"{prefix}/inbound_emails/{}\">{}</a></td><td>{}</td></tr>", e.id, h(&e.message_id), h(e.status.as_str())))
        .collect();
    let body = format!(
        "<h2>All inbound emails</h2>\
        <p><a href=\"{prefix}/inbound_emails/new\">New inbound email by form</a> | \
        <a href=\"{prefix}/inbound_emails/sources/new\">New inbound email by source</a></p>\
        <table><tr><th>Message ID</th><th>Status</th></tr>{rows}</table>"
    );
    Ok(layout("Deliver new inbound email", 200, body))
}

fn new_form(prefix: &str, params: &Params, csrf_input: &str) -> Response {
    let val = |k: &str| h(params.get(k).unwrap_or(""));
    let body = format!(
        "<h2>Deliver new inbound email</h2>\
        <form action=\"{prefix}/inbound_emails\" method=\"post\" enctype=\"multipart/form-data\">\
        {csrf_input}\
        <div><label for=\"mail_from\">From</label><input type=\"text\" id=\"mail_from\" name=\"mail[from]\" value=\"{}\"></div>\
        <div><label for=\"mail_to\">To</label><input type=\"text\" id=\"mail_to\" name=\"mail[to]\" value=\"{}\"></div>\
        <div><label for=\"mail_cc\">CC</label><input type=\"text\" id=\"mail_cc\" name=\"mail[cc]\" value=\"{}\"></div>\
        <div><label for=\"mail_bcc\">BCC</label><input type=\"text\" id=\"mail_bcc\" name=\"mail[bcc]\" value=\"{}\"></div>\
        <div><label for=\"mail_x_original_to\">X-Original-To</label><input type=\"text\" id=\"mail_x_original_to\" name=\"mail[x_original_to]\" value=\"{}\"></div>\
        <div><label for=\"mail_in_reply_to\">In-Reply-To</label><input type=\"text\" id=\"mail_in_reply_to\" name=\"mail[in_reply_to]\" value=\"{}\"></div>\
        <div><label for=\"mail_subject\">Subject</label><input type=\"text\" id=\"mail_subject\" name=\"mail[subject]\" value=\"{}\"></div>\
        <div><label for=\"mail_body\">Body</label><textarea id=\"mail_body\" name=\"mail[body]\" rows=\"12\" cols=\"40\">{}</textarea></div>\
        <div><label for=\"mail_attachments\">Attachments</label><input type=\"file\" id=\"mail_attachments\" name=\"mail[attachments][]\" multiple></div>\
        <input type=\"submit\" value=\"Deliver inbound email\">\
        </form>\
        <p><a href=\"{prefix}/inbound_emails\">Back to all inbound emails</a></p>",
        val("from"),
        val("to"),
        val("cc"),
        val("bcc"),
        val("x_original_to"),
        val("in_reply_to"),
        val("subject"),
        val("body"),
    );
    layout("Deliver new inbound email", 200, body)
}

fn create(prefix: &str, params: &Params, multipart_fields: Option<&[crate::mailbox::ingresses::MultipartField]>) -> Result<Response> {
    let mut builder = InboundMailBuilder::new();
    if let Some(fields) = multipart_fields {
        for field in fields {
            if let Some(filename) = &field.filename {
                if !filename.is_empty() && !field.body.is_empty() {
                    let mut att = Attachment::new(filename.clone(), field.body.clone());
                    if let Some(fct) = &field.content_type {
                        att = att.with_content_type(fct.clone());
                    }
                    builder = builder.attach_with(att);
                }
                continue;
            }
            let val = String::from_utf8_lossy(&field.body).into_owned();
            builder = apply_mail_field(builder, &field.name, val);
        }
    } else {
        for (name, key) in [
            ("mail[from]", "from"),
            ("mail[to]", "to"),
            ("mail[cc]", "cc"),
            ("mail[bcc]", "bcc"),
            ("mail[x_original_to]", "x_original_to"),
            ("mail[in_reply_to]", "in_reply_to"),
            ("mail[subject]", "subject"),
            ("mail[body]", "body"),
        ] {
            if let Some(v) = params.get(name).or_else(|| params.get(key)) {
                builder = apply_mail_field(builder, name, v.to_string());
            }
        }
    }

    let raw = builder.to_rfc822()?;
    let created = InboundEmail::create_and_extract_message_id(raw)?;
    match created {
        Some(email) => Ok(Response::redirect(&format!("{prefix}/inbound_emails/{}", email.id), 302)),
        None => Ok(Response::redirect(&format!("{prefix}/inbound_emails"), 302)),
    }
}

fn apply_mail_field(mut builder: InboundMailBuilder, field_name: &str, value: String) -> InboundMailBuilder {
    if value.is_empty() {
        return builder;
    }
    match field_name {
        "mail[from]" | "from" => builder = builder.from(value),
        "mail[to]" | "to" => {
            for addr in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                builder = builder.to(addr);
            }
        }
        "mail[cc]" | "cc" => {
            for addr in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                builder = builder.cc(addr);
            }
        }
        "mail[bcc]" | "bcc" => {
            for addr in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                builder = builder.bcc(addr);
            }
        }
        "mail[x_original_to]" | "x_original_to" => builder = builder.x_original_to(value),
        "mail[in_reply_to]" | "in_reply_to" => builder = builder.in_reply_to(value),
        "mail[subject]" | "subject" => builder = builder.subject(value),
        "mail[body]" | "body" => builder = builder.body(value),
        _ => {}
    }
    builder
}

fn new_source_form(prefix: &str, csrf_input: &str) -> Response {
    let body = format!(
        "<h2>Deliver new inbound email by source</h2>\
        <form action=\"{prefix}/inbound_emails/sources\" method=\"post\">\
        {csrf_input}\
        <div><label for=\"source\">Source</label><textarea id=\"source\" name=\"source\" rows=\"24\" cols=\"80\"></textarea></div>\
        <input type=\"submit\" value=\"Deliver inbound email\">\
        </form>\
        <p><a href=\"{prefix}/inbound_emails\">Back to all inbound emails</a></p>"
    );
    layout("Deliver new inbound email by source", 200, body)
}

fn create_source(prefix: &str, params: &Params) -> Result<Response> {
    let source = params.get("source").unwrap_or("");
    let created = InboundEmail::create_and_extract_message_id(source.as_bytes())?;
    match created {
        Some(email) => Ok(Response::redirect(&format!("{prefix}/inbound_emails/{}", email.id), 302)),
        None => Ok(Response::redirect(&format!("{prefix}/inbound_emails"), 302)),
    }
}

fn show(prefix: &str, id_str: &str, csrf_input: &str) -> Result<Response> {
    let id: i64 = id_str.parse().map_err(|_| crate::Error::RecordNotFound(format!("Invalid inbound email id {id_str:?}")))?;
    let email = InboundEmail::find(id)?;
    let source = email.source_str()?;
    let title = format!("{}: {}", email.message_id, email.status);
    let body = format!(
        "<h2>{}</h2>\
        <ul class=\"actions\">\
          <li><form action=\"{prefix}/{}/reroute\" method=\"post\">{csrf_input}<button type=\"submit\">Route again</button></form></li>\
          <li><form action=\"{prefix}/{}/incinerate\" method=\"post\">{csrf_input}<button type=\"submit\">Incinerate</button></form></li>\
        </ul>\
        <details><summary>Full email source</summary><pre>{}</pre></details>\
        <p><a href=\"{prefix}/inbound_emails\">Back to all inbound emails</a></p>",
        h(&title),
        email.id,
        email.id,
        h(&source),
    );
    Ok(layout(&email.message_id, 200, body))
}

fn reroute(prefix: &str, id_str: &str) -> Result<Response> {
    let id: i64 = id_str.parse().map_err(|_| crate::Error::RecordNotFound(format!("Invalid inbound email id {id_str:?}")))?;
    let mut email = InboundEmail::find(id)?;
    email.pending_bang()?;
    email.route_later()?;
    Ok(Response::redirect(&format!("{prefix}/inbound_emails/{}", email.id), 302))
}

fn incinerate(prefix: &str, id_str: &str) -> Result<Response> {
    let id: i64 = id_str.parse().map_err(|_| crate::Error::RecordNotFound(format!("Invalid inbound email id {id_str:?}")))?;
    let mut email = InboundEmail::find(id)?;
    let _ = email.incinerate()?;
    Ok(Response::redirect(&format!("{prefix}/inbound_emails"), 302))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mailbox::inbound_email::InboundEmailStatus;

    // Rails: Rails::Conductor::ActionMailbox::{InboundEmailsController,SourcesController,ReroutesController,IncineratesController}
    #[test]
    fn conductor_creates_shows_reroutes_and_incinerates_in_development() {
        crate::record::establish_connection(":memory:");
        InboundEmail::ensure_table().unwrap();
        let mut session = crate::session::Session::default();

        // Non-development returns 403.
        let req = Request { method: "GET".into(), path: "/rails/conductor/action_mailbox/inbound_emails".into(), ..Request::default() };
        assert_eq!(handle_conductor("production", false, &req, &Params::new(), &[], &mut session).unwrap().status, 403);

        // Index & forms render 200 in development and mint a CSRF token.
        let idx = handle_conductor("development", false, &req, &Params::new(), &[], &mut session).unwrap();
        assert_eq!(idx.status, 200);
        assert!(String::from_utf8_lossy(&idx.body).contains("All inbound emails"));

        let new_req = Request { method: "GET".into(), path: "/nails/conductor/action_mailbox/inbound_emails/new".into(), ..Request::default() };
        let new_resp = handle_conductor("development", false, &new_req, &Params::new(), &[], &mut session).unwrap();
        assert_eq!(new_resp.status, 200);
        assert!(String::from_utf8_lossy(&new_resp.body).contains("name=\"authenticity_token\""));
        let csrf_token = session.csrf_token();

        let src_new = Request { method: "GET".into(), path: "/rails/conductor/action_mailbox/inbound_emails/sources/new".into(), ..Request::default() };
        assert_eq!(handle_conductor("development", false, &src_new, &Params::new(), &[], &mut session).unwrap().status, 200);

        // Cross-origin POST -> 403; missing CSRF token -> 422.
        let cross_origin_req = Request {
            method: "POST".into(),
            path: "/rails/conductor/action_mailbox/inbound_emails/sources".into(),
            headers: vec![("host".into(), "localhost:3000".into()), ("sec-fetch-site".into(), "cross-site".into())],
            ..Request::default()
        };
        assert_eq!(handle_conductor("development", false, &cross_origin_req, &Params::new(), &[], &mut session).unwrap().status, 403);

        let missing_csrf_req = Request {
            method: "POST".into(),
            path: "/rails/conductor/action_mailbox/inbound_emails/sources".into(),
            headers: vec![("host".into(), "localhost:3000".into())],
            ..Request::default()
        };
        assert_eq!(handle_conductor("development", false, &missing_csrf_req, &Params::new(), &[], &mut session).unwrap().status, 422);

        // Create by multipart form (with CSRF token, Bcc, and attachment).
        let multipart = format!(
            concat!(
                "--b1\r\nContent-Disposition: form-data; name=\"authenticity_token\"\r\n\r\n{}\r\n",
                "--b1\r\nContent-Disposition: form-data; name=\"mail[from]\"\r\n\r\nsender@example.com\r\n",
                "--b1\r\nContent-Disposition: form-data; name=\"mail[to]\"\r\n\r\nsupport@example.com\r\n",
                "--b1\r\nContent-Disposition: form-data; name=\"mail[bcc]\"\r\n\r\naudit@example.com\r\n",
                "--b1\r\nContent-Disposition: form-data; name=\"mail[subject]\"\r\n\r\nConductor Form\r\n",
                "--b1\r\nContent-Disposition: form-data; name=\"mail[body]\"\r\n\r\nHello body\r\n",
                "--b1\r\nContent-Disposition: form-data; name=\"mail[attachments][]\"; filename=\"note.txt\"\r\nContent-Type: text/plain\r\n\r\nfile-bytes\r\n",
                "--b1--\r\n"
            ),
            csrf_token
        );
        let create_req = Request {
            method: "POST".into(),
            path: "/rails/conductor/action_mailbox/inbound_emails".into(),
            headers: vec![("content-type".into(), "multipart/form-data; boundary=b1".into())],
            ..Request::default()
        };
        let created_resp = handle_conductor("development", false, &create_req, &Params::new(), multipart.as_bytes(), &mut session).unwrap();
        assert_eq!(created_resp.status, 302);
        let email = InboundEmail::last().unwrap().unwrap();
        let parsed = email.mail().unwrap();
        assert_eq!(parsed.subject(), Some("Conductor Form"));
        assert!(parsed.recipients().contains(&"audit@example.com"));
        assert_eq!(parsed.attachments().len(), 1);
        assert_eq!(parsed.attachments()[0].body, b"file-bytes");

        // Show page renders source & actions.
        let show_req = Request { method: "GET".into(), path: format!("/rails/conductor/action_mailbox/inbound_emails/{}", email.id), ..Request::default() };
        let show_resp = handle_conductor("development", false, &show_req, &Params::new(), &[], &mut session).unwrap();
        assert_eq!(show_resp.status, 200);
        assert!(String::from_utf8_lossy(&show_resp.body).contains("Route again"));

        // Create by raw source.
        let src_create = Request { method: "POST".into(), path: "/rails/conductor/action_mailbox/inbound_emails/sources".into(), ..Request::default() };
        let src_params = Params::from_pairs(&[
            ("authenticity_token", csrf_token.as_str()),
            ("source", "From: raw@example.com\r\nTo: support@example.com\r\nMessage-ID: <raw-src@example.com>\r\nSubject: Raw\r\n\r\nHi"),
        ]);
        let src_resp = handle_conductor("development", false, &src_create, &src_params, &[], &mut session).unwrap();
        assert_eq!(src_resp.status, 302);
        let mut raw_email = InboundEmail::last().unwrap().unwrap();
        assert_eq!(raw_email.message_id, "raw-src@example.com");

        // Reroute transitions back to pending and redirects to show.
        raw_email.delivered_bang().unwrap();
        let csrf_params = Params::from_pairs(&[("authenticity_token", csrf_token.as_str())]);
        let reroute_req = Request { method: "POST".into(), path: format!("/rails/conductor/action_mailbox/{}/reroute", raw_email.id), ..Request::default() };
        let reroute_resp = handle_conductor("development", false, &reroute_req, &csrf_params, &[], &mut session).unwrap();
        assert_eq!(reroute_resp.status, 302);
        assert_eq!(InboundEmail::find(raw_email.id).unwrap().status, InboundEmailStatus::Pending);

        // Incinerate endpoint redirects to index (destroys when due).
        raw_email.delivered_bang().unwrap();
        let incin_req = Request { method: "POST".into(), path: format!("/rails/conductor/action_mailbox/{}/incinerate", raw_email.id), ..Request::default() };
        crate::testing::travel(std::time::Duration::from_hours(31 * 24), || {
            let resp = handle_conductor("development", false, &incin_req, &csrf_params, &[], &mut session).unwrap();
            assert_eq!(resp.status, 302);
        });
        assert!(InboundEmail::find(raw_email.id).is_err());
    }
}
