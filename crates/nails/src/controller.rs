//! `ActionController`: the `Controller` trait for `RESTful` actions, the per-request
//! `Ctx` (params, session, flash, rendering, redirects), and `Response`.

use std::any::{Any, TypeId};
use std::collections::{BTreeMap, HashMap};
use std::net::IpAddr;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use minijinja::Value;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde::Serialize;

use crate::app::AppState;
use crate::error::{Error, Result};
use crate::params::Params;
use crate::record::ToParam;
use crate::session::Session;

/// The seven `RESTful` actions `resources` routes to. Any action you don't
/// define responds with `AbstractController::ActionNotFound` (404).
///
/// `before_action` and `after_action` run around every action routed through
/// `resources` or a `r.controller::<C>(|r| ...)` block. Check
/// `c.action_in(&[...])` for Rails' `only:`.
pub trait Controller: 'static {
    /// Return `Ok(Some(response))` to halt, like redirecting in a Rails
    /// `before_action`.
    fn before_action(_c: &mut Ctx) -> Result<Option<Response>> {
        Ok(None)
    }
    fn after_action(_c: &mut Ctx, response: Response) -> Result<Response> {
        Ok(response)
    }
    /// `rescue_from`: turn an error from a filter or action into a response,
    /// such as a custom page for `Error::RecordNotFound`. Return the error to
    /// fall back to the default error page.
    fn rescue_from(_c: &mut Ctx, error: Error) -> Result<Response> {
        Err(error)
    }
    /// `default_url_options`: merged into every `c.path*`, `c.url_for`, and
    /// view `*_path` / `*_url` helper for this request (for example `{ "locale": i18n::locale() }`).
    fn default_url_options(_c: &Ctx) -> BTreeMap<String, String> {
        BTreeMap::new()
    }

    fn index(c: &mut Ctx) -> Result<Response> {
        missing(c)
    }
    fn show(c: &mut Ctx) -> Result<Response> {
        missing(c)
    }
    // Named after the Rails action, not a constructor.
    #[allow(clippy::new_ret_no_self)]
    fn new(c: &mut Ctx) -> Result<Response> {
        missing(c)
    }
    fn edit(c: &mut Ctx) -> Result<Response> {
        missing(c)
    }
    fn create(c: &mut Ctx) -> Result<Response> {
        missing(c)
    }
    fn update(c: &mut Ctx) -> Result<Response> {
        missing(c)
    }
    fn destroy(c: &mut Ctx) -> Result<Response> {
        missing(c)
    }
}

/// Runs an action with its controller's filters.
pub fn run_action<C: Controller>(c: &mut Ctx, action: &dyn Fn(&mut Ctx) -> Result<Response>) -> Result<Response> {
    run_filters::<C>(c, action).or_else(|e| C::rescue_from(c, e))
}

fn run_filters<C: Controller>(c: &mut Ctx, action: &dyn Fn(&mut Ctx) -> Result<Response>) -> Result<Response> {
    if let Some(halted) = C::before_action(c)? {
        c.log_lines.push("Filter chain halted as before_action rendered or redirected".into());
        return Ok(halted);
    }
    for (k, v) in C::default_url_options(c) {
        c.default_url_options.entry(k).or_insert(v);
    }
    let response = action(c)?;
    C::after_action(c, response)
}

fn missing(c: &Ctx) -> Result<Response> {
    Err(Error::ActionNotFound(format!("The action '{}' could not be found for {}", c.action_name, c.controller_class)))
}

#[derive(Clone, Debug)]
pub struct Response {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Response {
    pub fn new(status: u16, content_type: &str, body: impl Into<Vec<u8>>) -> Self {
        Self { status, headers: vec![("content-type".into(), content_type.into())], body: body.into() }
    }

    pub fn html(status: u16, body: impl Into<Vec<u8>>) -> Self {
        Self::new(status, "text/html; charset=utf-8", body)
    }

    /// `format.turbo_stream`: responds with `200 OK` and `Content-Type: text/vnd.turbo-stream.html; charset=utf-8`.
    pub fn turbo_stream(body: impl Into<Vec<u8>>) -> Self {
        Self::new(200, "text/vnd.turbo-stream.html; charset=utf-8", body)
    }

    pub fn text(status: u16, body: impl Into<Vec<u8>>) -> Self {
        Self::new(status, "text/plain; charset=utf-8", body)
    }

    pub fn json<T: Serialize>(status: u16, value: &T) -> Result<Self> {
        let body = serde_json::to_vec(value).map_err(|e| Error::Other(e.to_string()))?;
        Ok(Self::new(status, "application/json; charset=utf-8", body))
    }

    pub fn redirect(location: &str, status: u16) -> Self {
        let body = format!("<html><body>You are being <a href=\"{}\">redirected</a>.</body></html>", crate::view::h(location));
        Self::html(status, body).header("location", location)
    }

    /// `location: @post`
    pub fn location(self, url: &str) -> Self {
        self.header("location", url)
    }

    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_ascii_lowercase(), value.to_string()));
        self
    }
}

fn head(status: u16) -> Response {
    if matches!(status, 100..=199 | 204 | 304) { Response { status, headers: vec![], body: vec![] } } else { Response::text(status, "") }
}

/// `disposition:` for `send_data` and `send_file`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Disposition {
    #[default]
    Attachment,
    Inline,
}

const TRADITIONAL_ESCAPED: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b' ')
    .remove(b'!')
    .remove(b'#')
    .remove(b'$')
    .remove(b'+')
    .remove(b'.')
    .remove(b'^')
    .remove(b'_')
    .remove(b'`')
    .remove(b'|')
    .remove(b'~')
    .remove(b'-');
const RFC_5987_ESCAPED: &AsciiSet = &TRADITIONAL_ESCAPED.add(b' ').remove(b'&');

/// `ActionDispatch::Http::ContentDisposition.format`: an ASCII `filename=`
/// for old clients and an RFC 6266 `filename*=` with the UTF-8 name.
fn content_disposition(disposition: Disposition, filename: Option<&str>) -> String {
    let kind = match disposition {
        Disposition::Attachment => "attachment",
        Disposition::Inline => "inline",
    };
    let Some(name) = filename else {
        return kind.into();
    };
    let ascii: String = name.chars().map(|ch| if ch.is_ascii() { ch } else { '?' }).collect();
    format!("{kind}; filename=\"{}\"; filename*=UTF-8''{}", utf8_percent_encode(&ascii, TRADITIONAL_ESCAPED), utf8_percent_encode(name, RFC_5987_ESCAPED))
}

/// `ActiveSupport::Digest.hexdigest`: SHA-256, cut to 32 hex characters.
fn weak_etag(value: &str) -> String {
    use sha2::Digest;
    format!("W/\"{}\"", &hex::encode(sha2::Sha256::digest(value.as_bytes()))[..32])
}

/// The request as the controller sees it.
#[derive(Clone, Debug, Default)]
pub struct Request {
    pub method: String,
    pub path: String,
    pub query_string: String,
    pub headers: Vec<(String, String)>,
    /// `request.remote_ip`: the client's address, read through trusted proxies.
    pub remote_ip: String,
    /// Whether the TCP peer is a trusted proxy, so `X-Forwarded-*` headers can be trusted.
    pub(crate) trusted_proxy: bool,
}

/// `ActionDispatch::RemoteIp`: when the peer is a trusted proxy, the client
/// is the rightmost `X-Forwarded-For` address that isn't one. Loopback and
/// private addresses are trusted, plus the comma-separated addresses in
/// `NAILS_TRUSTED_PROXIES`. An untrusted peer's `X-Forwarded-For` is ignored,
/// since the client could have written it.
pub fn remote_ip(peer: IpAddr, forwarded_for: &str) -> String {
    if !trusted_proxy(peer) {
        return peer.to_canonical().to_string();
    }
    let forwarded: Vec<IpAddr> = forwarded_for.split(',').filter_map(|ip| ip.trim().parse().ok()).collect();
    forwarded.iter().rev().find(|ip| !trusted_proxy(**ip)).or(forwarded.first()).unwrap_or(&peer).to_canonical().to_string()
}

pub(crate) fn trusted_proxy(ip: IpAddr) -> bool {
    static EXTRA: OnceLock<Vec<IpAddr>> = OnceLock::new();
    let extra = EXTRA.get_or_init(|| {
        std::env::var("NAILS_TRUSTED_PROXIES")
            .unwrap_or_default()
            .split(',')
            .filter_map(|ip| ip.trim().parse::<IpAddr>().ok().map(|ip| ip.to_canonical()))
            .collect()
    });
    let canonical = ip.to_canonical();
    match canonical {
        IpAddr::V4(v4) => v4.is_loopback() || v4.is_private() || extra.contains(&canonical),
        IpAddr::V6(v6) => v6.is_loopback() || (v6.segments()[0] & 0xfe00) == 0xfc00 || extra.contains(&canonical),
    }
}

impl Request {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }

    /// Joins all `Cookie` headers with `"; "` so HTTP/2 split cookie headers are preserved.
    pub(crate) fn cookie_header(&self) -> Option<String> {
        let mut out = String::new();
        for (k, v) in &self.headers {
            if k.eq_ignore_ascii_case("cookie") {
                if !out.is_empty() {
                    out.push_str("; ");
                }
                out.push_str(v);
            }
        }
        (!out.is_empty()).then_some(out)
    }

    pub fn is_get(&self) -> bool {
        self.method == "GET" || self.method == "HEAD"
    }

    /// `request.host`: `X-Forwarded-Host` (from a trusted proxy) or `Host`, without the port.
    pub fn host(&self) -> Option<&str> {
        self.host_with_port().map(without_port)
    }

    pub(crate) fn host_with_port(&self) -> Option<&str> {
        let forwarded =
            self.trusted_proxy.then(|| self.header("x-forwarded-host")).flatten().and_then(|v| v.rsplit(',').map(str::trim).find(|h| !h.is_empty()));
        forwarded.or_else(|| self.header("host"))
    }

    /// `request.ssl?`: the server speaks plain HTTP, so this trusts a trusted proxy's `X-Forwarded-Proto`.
    pub fn is_ssl(&self) -> bool {
        self.trusted_proxy && self.header("x-forwarded-proto").and_then(|p| p.split(',').next()).is_some_and(|p| p.trim().eq_ignore_ascii_case("https"))
    }

    /// `request.base_url`: protocol, host and port, as the client saw them through the proxy.
    pub fn base_url(&self) -> String {
        let protocol = if self.is_ssl() { "https" } else { "http" };
        format!("{protocol}://{}", self.host_with_port().unwrap_or("localhost"))
    }

    /// Parses the `Accept-Language` header into language tags ordered by
    /// descending `q` weight (for example `"fr-CH, fr;q=0.9, en;q=0.8"` -> `["fr-CH", "fr", "en"]`).
    pub fn accept_languages(&self) -> Vec<&str> {
        let Some(header) = self.header("accept-language") else {
            return Vec::new();
        };
        let mut parsed: Vec<(&str, f32, usize)> = header
            .split(',')
            .enumerate()
            .filter_map(|(idx, part)| {
                let mut pieces = part.split(';');
                let tag = pieces.next()?.trim();
                if tag.is_empty() || tag == "*" {
                    return None;
                }
                let q = pieces.find_map(|p| p.trim().strip_prefix("q=").and_then(|v| v.parse::<f32>().ok())).unwrap_or(1.0);
                (q > 0.0).then_some((tag, q, idx))
            })
            .collect();
        parsed.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.2.cmp(&b.2)));
        parsed.into_iter().map(|(tag, _, _)| tag).collect()
    }

    /// Picks the highest-priority `Accept-Language` tag (exact or primary language
    /// subtag) present in `I18n.available_locales`, returning its canonical casing.
    pub fn preferred_locale(&self) -> Option<String> {
        let available = crate::i18n::available_locales();
        for tag in self.accept_languages() {
            if let Some(exact) = available.iter().find(|l| l.eq_ignore_ascii_case(tag)) {
                return Some(exact.clone());
            }
            if let Some((lang, _)) = tag.split_once('-')
                && let Some(primary) = available.iter().find(|l| l.eq_ignore_ascii_case(lang))
            {
                return Some(primary.clone());
            }
        }
        None
    }
}

pub(crate) fn without_port(host: &str) -> &str {
    host.rsplit_once(':').filter(|(_, port)| port.bytes().all(|b| b.is_ascii_digit())).map_or(host, |(name, _)| name)
}

/// `raise_on_open_redirects`: a path on this site, or an http(s) URL whose
/// host is the request's. Control characters are refused because browsers
/// drop tabs and newlines from URLs, and a CR/LF would split the header.
fn same_origin_location(location: &str, host: Option<&str>) -> bool {
    if location.chars().any(char::is_control) {
        return false;
    }
    if let Some(path) = location.strip_prefix('/') {
        return !path.starts_with(['/', '\\']);
    }
    let lower = location.to_ascii_lowercase();
    let Some(rest) = lower.strip_prefix("https://").or(lower.strip_prefix("http://")) else {
        return false;
    };
    let authority = rest.split(['/', '\\', '?', '#']).next().unwrap_or_default();
    let target = without_port(authority.rsplit('@').next().unwrap_or_default());
    host.is_some_and(|host| host.eq_ignore_ascii_case(target))
}

/// Everything an action needs: what `self` gives you inside a Rails controller.
pub struct Ctx {
    pub request: Request,
    pub(crate) params: Params,
    pub session: Session,
    /// `cookies`, with `signed`/`encrypted` variants.
    pub cookies: crate::cookies::Cookies,
    /// Flash messages that arrived with this request (`flash[:notice]`).
    pub(crate) flash_now: BTreeMap<String, String>,
    /// Flash messages to show on the next request.
    pub(crate) flash_next: BTreeMap<String, String>,
    /// `posts`
    pub controller_name: String,
    /// `PostsController`
    pub controller_class: String,
    pub action_name: String,
    /// `request.format`: `html` or `json`, from the `.json` extension or the Accept header.
    pub format: String,
    pub(crate) app: Arc<AppState>,
    pub(crate) log_lines: Vec<String>,
    pub(crate) current: HashMap<TypeId, Box<dyn Any>>,
    /// Validators from `fresh_when`, added to a successful response.
    pub(crate) validators: Vec<(String, String)>,
    /// Per-request `default_url_options` merged into route helpers.
    pub(crate) default_url_options: BTreeMap<String, String>,
}

/// Shared read access to per-request / per-connection typed `Current` values
/// across HTTP controllers ([`Ctx`]), Action Cable connections
/// ([`crate::cable::ConnectionCtx`]), and channels ([`crate::cable::ChannelCtx`]).
///
/// Allows `Current::user(ctx)` and `Current::session(ctx)` to accept `&Ctx`,
/// `&ConnectionCtx`, and `&ChannelCtx` interchangeably.
pub trait HasCurrent {
    fn current<T: Any + 'static>(&self) -> Option<&T>;
}

impl HasCurrent for Ctx {
    fn current<T: Any + 'static>(&self) -> Option<&T> {
        Ctx::current(self)
    }
}

impl Ctx {
    pub fn params(&self) -> &Params {
        &self.params
    }

    pub fn wants_json(&self) -> bool {
        self.format == "json"
    }

    /// True when the client sent `Accept: text/vnd.turbo-stream.html` (Hotwire Turbo form/fetch submissions).
    pub fn wants_turbo_stream(&self) -> bool {
        !self.wants_json() && self.request.header("accept").is_some_and(|a| a.contains("turbo-stream"))
    }

    /// Builds a `200 OK` `text/vnd.turbo-stream.html` response.
    pub fn turbo_stream(&self, body: impl Into<Vec<u8>>) -> Response {
        Response::turbo_stream(body)
    }

    /// `respond_to do |format| format.html { ... }; format.json { ... } end`
    pub fn respond_to(&mut self, html: impl FnOnce(&mut Ctx) -> Result<Response>, json: impl FnOnce(&mut Ctx) -> Result<Response>) -> Result<Response> {
        if self.wants_json() { json(self) } else { html(self) }
    }

    /// `post_url(@post)`: an absolute URL for the `Location` header.
    pub fn url_for(&self, name: &str, record: &impl ToParam) -> String {
        format!("{}{}", self.request.base_url(), self.path_for(name, record))
    }

    /// `only: [:edit, :update]` for filters: `c.action_in(&["edit", "update"])`.
    pub fn action_in(&self, actions: &[&str]) -> bool {
        actions.contains(&self.action_name.as_str())
    }

    /// `rate_limit to: 10, within: 3.minutes`: counts this request against its
    /// controller, action and remote IP, and returns a 429 once more than `to`
    /// arrive within `within`. Call it from `before_action`, behind
    /// `action_in` for `only:`; replace the response for `with:`.
    pub fn rate_limit(&self, to: u32, within: Duration) -> Result<Option<Response>> {
        self.rate_limit_by(&self.request.remote_ip, to, within)
    }

    /// `rate_limit to:, within:, by: -> { ... }`: counts by `by` instead of
    /// the remote IP.
    pub fn rate_limit_by(&self, by: &str, to: u32, within: Duration) -> Result<Option<Response>> {
        let count = crate::rate_limit::hit(&format!("{}#{}:{by}", self.controller_class, self.action_name), within)?;
        Ok((count > i64::from(to)).then(|| Response::text(429, "Too Many Requests")))
    }

    pub fn env(&self) -> &str {
        &self.app.env
    }

    /// Rails' `Current` attributes: a value kept for the rest of this
    /// request, one per type, such as the signed-in user.
    pub fn set_current<T: Any>(&mut self, value: T) {
        self.current.insert(TypeId::of::<T>(), Box::new(value));
    }

    /// The value of type `T` set earlier in this request.
    pub fn current<T: Any>(&self) -> Option<&T> {
        self.current.get(&TypeId::of::<T>()).and_then(|v| v.downcast_ref())
    }

    /// `flash[:notice] = "..."` for the next request.
    pub fn flash(&mut self, key: &str, message: impl Into<String>) {
        self.flash_next.insert(key.to_string(), message.into());
    }

    /// `flash.now[:alert] = "..."` for this request's render only.
    pub fn flash_now(&mut self, key: &str, message: impl Into<String>) {
        self.flash_now.insert(key.to_string(), message.into());
    }

    pub fn flash_messages(&self) -> &BTreeMap<String, String> {
        &self.flash_now
    }

    /// `posts_path` is `c.path("posts")`.
    pub fn path(&self, name: &str) -> String {
        self.path_with(name, &[])
    }

    /// `post_path(@post)` is `c.path_for("post", &post)`.
    pub fn path_for(&self, name: &str, record: &impl ToParam) -> String {
        self.path_with(name, &[record.to_param()])
    }

    pub fn path_with(&self, name: &str, args: &[String]) -> String {
        self.app.routes.path_with_options(name, args, &self.default_url_options).unwrap_or_else(|e| panic!("{e}"))
    }

    /// Implicit render: `app/views/{controller}/{action}.html.jinja` in the
    /// application layout.
    pub fn render(&mut self, locals: Value) -> Result<Response> {
        let action = self.action_name.clone();
        self.render_status(&action, 200, locals)
    }

    /// `render :new, status: :unprocessable_entity`
    pub fn render_status(&mut self, action: &str, status: u16, locals: Value) -> Result<Response> {
        let template = if action.contains('/') { action.to_string() } else { format!("{}/{action}", self.controller_name) };
        self.render_template(&template, status, locals)
    }

    /// `render template: "pages/home"`, with an explicit status.
    pub fn render_template(&mut self, template: &str, status: u16, locals: Value) -> Result<Response> {
        let started = Instant::now();
        let body = crate::view::render_page(self, template, locals)?;
        let ms = started.elapsed().as_secs_f64() * 1000.0;
        if self.wants_json() {
            self.log_lines.push(format!("  Rendered {template}.json.jinja (Duration: {ms:.1}ms)"));
            Ok(Response::new(status, "application/json; charset=utf-8", body))
        } else {
            self.log_lines.push(format!("  Rendered {template}.html.jinja within layouts/application (Duration: {ms:.1}ms)"));
            Ok(Response::html(status, body))
        }
    }

    /// `render plain: "..."`
    pub fn render_plain(&self, status: u16, body: impl Into<String>) -> Result<Response> {
        Ok(Response::text(status, body.into()))
    }

    /// `render json: @posts`
    pub fn render_json<T: Serialize>(&self, status: u16, value: &T) -> Result<Response> {
        Response::json(status, value)
    }

    /// `head :no_content`: like Rails, no content type for 1xx, 204 and 304.
    pub fn head(&self, status: u16) -> Result<Response> {
        Ok(head(status))
    }

    /// `send_data data, filename:, type:, disposition:`. Without a content
    /// type, it's guessed from the filename's extension.
    pub fn send_data(&self, data: impl Into<Vec<u8>>, filename: Option<&str>, content_type: Option<&str>, disposition: Disposition) -> Result<Response> {
        let guessed = filename.and_then(|f| mime_guess::from_path(f).first_raw()).unwrap_or("application/octet-stream");
        Ok(Response::new(200, content_type.unwrap_or(guessed), data).header("content-disposition", &content_disposition(disposition, filename)))
    }

    /// `send_file path, type:, disposition:`, named after the file. The file
    /// is read into memory rather than streamed.
    pub fn send_file(&self, path: impl AsRef<Path>, content_type: Option<&str>, disposition: Disposition) -> Result<Response> {
        let path = path.as_ref();
        let data = std::fs::read(path).map_err(|e| Error::Other(format!("Cannot read file {}: {e}", path.display())))?;
        self.send_data(data, path.file_name().and_then(|f| f.to_str()), content_type, disposition)
    }

    /// `fresh_when etag:, last_modified:`: a 304 Not Modified when a GET or
    /// HEAD request's `If-None-Match` or `If-Modified-Since` shows the client's
    /// copy is current. Otherwise `None`, and the response the action returns
    /// carries the `ETag` and `Last-Modified`. The `ETag` is a weak digest of
    /// `etag`, like Rails'.
    pub fn fresh_when(&mut self, etag: Option<&str>, last_modified: Option<crate::DateTime>) -> Option<Response> {
        let etag = etag.map(weak_etag);
        let if_none_match = self.request.header("if-none-match");
        let if_modified_since = self.request.header("if-modified-since").and_then(|v| jiff::fmt::rfc2822::parse(v).ok());
        // RFC 9110 §13.1.3: If-None-Match takes precedence over If-Modified-Since.
        let fresh = self.request.is_get()
            && if let Some(validators) = if_none_match {
                etag.as_deref().is_some_and(|etag| validators.split(',').map(str::trim).any(|v| v == etag || v == "*"))
            } else if let Some(since) = if_modified_since {
                last_modified.is_some_and(|t| jiff::tz::Offset::UTC.to_timestamp(t).is_ok_and(|ts| ts.as_second() <= since.timestamp().as_second()))
            } else {
                false
            };
        let last_modified = last_modified.map(|t| t.strftime("%a, %d %b %Y %H:%M:%S GMT").to_string());
        self.validators = etag.map(|v| ("etag".to_string(), v)).into_iter().chain(last_modified.map(|v| ("last-modified".to_string(), v))).collect();
        fresh.then(|| head(304))
    }

    /// `stale? etag:, last_modified:`: whether to render. When it's false,
    /// respond with `c.head(304)`.
    pub fn is_stale(&mut self, etag: Option<&str>, last_modified: Option<crate::DateTime>) -> bool {
        self.fresh_when(etag, last_modified).is_none()
    }

    /// `redirect_to posts_path` (302 Found).
    pub fn redirect_to(&mut self, location: impl AsRef<str>) -> Result<Response> {
        self.redirect_to_status(location, 302)
    }

    /// `redirect_to posts_path, status: :see_other`
    /// Another host is an `UnsafeRedirect` error; use `redirect_to_external` for those.
    pub fn redirect_to_status(&mut self, location: impl AsRef<str>, status: u16) -> Result<Response> {
        let location = location.as_ref();
        if !same_origin_location(location, self.request.host()) {
            return Err(Error::UnsafeRedirect(location.into()));
        }
        Ok(self.redirect(location, status))
    }

    /// `url_from(location)`: the location if `redirect_to` would accept it.
    pub fn url_from<'a>(&self, location: &'a str) -> Option<&'a str> {
        Some(location).filter(|location| same_origin_location(location, self.request.host()))
    }

    /// `redirect_to url, allow_other_host: true`
    pub fn redirect_to_external(&mut self, url: impl AsRef<str>) -> Result<Response> {
        let url = url.as_ref();
        if url.chars().any(char::is_control) {
            return Err(Error::UnsafeRedirect(url.into()));
        }
        Ok(self.redirect(url, 302))
    }

    pub(crate) fn redirect(&mut self, location: &str, status: u16) -> Response {
        let origin = if location.starts_with('/') { self.request.base_url() } else { String::new() };
        self.log_lines.push(format!("Redirected to {origin}{location}"));
        Response::redirect(location, status)
    }

    /// `redirect_back fallback_location: root_path`, ignoring a referer from another host.
    pub fn redirect_back(&mut self, fallback: &str) -> Result<Response> {
        let to = self.request.header("referer").and_then(|referer| self.url_from(referer)).unwrap_or(fallback).to_string();
        self.redirect_to(to)
    }

    /// Returns the current thread locale (`I18n.locale`).
    pub fn locale(&self) -> String {
        crate::i18n::locale()
    }

    /// Switches the locale for the rest of this request (automatically reset
    /// when the request finishes by `app::process`'s `LocaleGuard`).
    pub fn set_locale(&mut self, locale: impl Into<String>) -> Result<()> {
        crate::i18n::set_locale(locale)
    }

    /// Sets one `default_url_options` entry for this request (for example `"locale"`).
    pub fn set_default_url_option(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.default_url_options.insert(key.into(), value.into());
    }

    /// `AbstractController::Translation#t`: supports lazy `.key` lookup
    /// (`<controller>.<action>.<key>` with implicit fallback `<controller>.<key>`).
    pub fn t(&self, key: &str) -> String {
        self.translate(key).resolve()
    }

    /// Strict variant of [`Ctx::t`], returning `Err(Error::I18n(..))` when missing.
    pub fn t_bang(&self, key: &str) -> Result<String> {
        self.translate(key).try_resolve()
    }

    /// Consuming translation builder with controller lazy lookup (`".created"`).
    pub fn translate<'a>(&self, key: &'a str) -> crate::i18n::Translate<'a> {
        if let Some(rest) = key.strip_prefix('.') {
            let ctrl = self.controller_name.replace('/', ".");
            let full_key = format!("{ctrl}.{}.{rest}", self.action_name);
            let is_html = crate::i18n::html_safe_key(&full_key);
            let mut builder = crate::i18n::translate(full_key).default_key(format!("{ctrl}.{rest}"));
            if is_html {
                builder = builder.html_escape_vars(true);
            }
            builder
        } else {
            let mut builder = crate::i18n::translate(key);
            if crate::i18n::html_safe_key(key) {
                builder = builder.html_escape_vars(true);
            }
            builder
        }
    }

    /// `AbstractController::Translation#l`
    pub fn l<T: crate::i18n::Localizable + ?Sized>(&self, value: &T) -> String {
        crate::i18n::l(value)
    }

    /// Strict variant of [`Ctx::l`].
    pub fn l_bang<T: crate::i18n::Localizable + ?Sized>(&self, value: &T) -> Result<String> {
        crate::i18n::l_bang(value)
    }

    pub(crate) fn csrf_token(&mut self) -> String {
        self.session.csrf_token()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_ip_reads_through_trusted_proxies() {
        let ip = |s: &str| s.parse::<IpAddr>().unwrap();
        assert_eq!(remote_ip(ip("203.0.113.7"), ""), "203.0.113.7");
        assert_eq!(remote_ip(ip("10.0.0.2"), "203.0.113.7, 10.0.0.1"), "203.0.113.7");
        assert_eq!(remote_ip(ip("127.0.0.1"), "1.1.1.1, 203.0.113.7"), "203.0.113.7", "only the rightmost untrusted hop counts");
        assert_eq!(remote_ip(ip("203.0.113.7"), "1.1.1.1"), "203.0.113.7", "a direct client can't spoof X-Forwarded-For");
        assert_eq!(remote_ip(ip("::ffff:10.0.0.2"), "fd00::1, 198.51.100.4"), "198.51.100.4");
    }

    #[test]
    fn forwarded_host_and_proto_require_a_trusted_proxy() {
        let headers =
            vec![("host".into(), "app.internal:3000".into()), ("x-forwarded-host".into(), "example.com".into()), ("x-forwarded-proto".into(), "https".into())];
        let direct = Request { headers: headers.clone(), trusted_proxy: false, ..Request::default() };
        assert!(!direct.is_ssl());
        assert_eq!(direct.host(), Some("app.internal"));
        assert_eq!(direct.base_url(), "http://app.internal:3000");

        let proxied = Request { headers, trusted_proxy: true, ..Request::default() };
        assert!(proxied.is_ssl());
        assert_eq!(proxied.host(), Some("example.com"));
        assert_eq!(proxied.base_url(), "https://example.com");
    }

    #[test]
    fn redirects_stay_on_the_request_host() {
        let safe = |location: &str| same_origin_location(location, Some("example.com"));
        assert!(safe("/posts?page=2"));
        assert!(safe("https://example.com:3000/posts"));
        assert!(safe("http://EXAMPLE.com"));
        assert!(!safe("https://evil.com/posts"));
        assert!(!safe("https://example.com@evil.com"));
        assert!(!safe("https://example.com.evil.com"));
        assert!(!safe("//evil.com"));
        assert!(!safe("/\\evil.com"));
        assert!(!safe("javascript:alert(1)"));
        assert!(!safe("/posts\r\nSet-Cookie: x=1"));
        assert!(!safe("/\t/evil.com"));
        assert!(!same_origin_location("https://example.com", None));
    }

    #[test]
    fn cookie_header_joins_multiple_headers() {
        let req = Request {
            headers: vec![("Cookie".into(), "a=1".into()), ("x-other".into(), "ignored".into()), ("cookie".into(), "b=2; c=3".into())],
            ..Request::default()
        };
        assert_eq!(req.cookie_header().as_deref(), Some("a=1; b=2; c=3"));
        assert_eq!(Request::default().cookie_header(), None);
    }

    #[test]
    fn fresh_when_prefers_if_none_match_over_if_modified_since() {
        let etag = weak_etag("v1");
        let mut ctx = Ctx {
            request: Request {
                method: "GET".into(),
                headers: vec![("if-none-match".into(), etag), ("if-modified-since".into(), "Wed, 21 Oct 2015 07:28:00 GMT".into())],
                ..Request::default()
            },
            params: Params::new(),
            session: Session::default(),
            cookies: crate::cookies::Cookies::new(None, [0; 32], [0; 32]),
            flash_now: BTreeMap::new(),
            flash_next: BTreeMap::new(),
            controller_name: String::new(),
            controller_class: String::new(),
            action_name: String::new(),
            format: "html".into(),
            app: Arc::new(crate::app::tests::app("test", crate::routing::Routes::new())),
            log_lines: Vec::new(),
            current: HashMap::new(),
            validators: Vec::new(),
            default_url_options: BTreeMap::new(),
        };
        assert_eq!(ctx.fresh_when(Some("v1"), None).map(|r| r.status), Some(304));
        assert!(ctx.fresh_when(Some("v2"), None).is_none());
    }
}
