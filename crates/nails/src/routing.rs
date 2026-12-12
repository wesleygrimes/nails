//! `ActionDispatch::Routing`: `config/routes.rs` draws into a `Routes` table,
//! which recognizes requests and generates named `*_path` helpers.

use std::any::type_name;
use std::marker::PhantomData;
use std::sync::Arc;

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};

use crate::controller::{Controller, Ctx, Response, run_action};
use crate::error::Result;

pub type Handler = Arc<dyn Fn(&mut Ctx) -> Result<Response> + Send + Sync>;
type Filter = Arc<dyn Fn(&mut Ctx, &dyn Fn(&mut Ctx) -> Result<Response>) -> Result<Response> + Send + Sync>;

/// What Rails' `escape_segment` leaves alone: unreserved, sub-delims, `:` and `@`.
const SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~')
    .remove(b'!')
    .remove(b'$')
    .remove(b'&')
    .remove(b'\'')
    .remove(b'(')
    .remove(b')')
    .remove(b'*')
    .remove(b'+')
    .remove(b',')
    .remove(b';')
    .remove(b'=')
    .remove(b':')
    .remove(b'@');

/// Trailing path extensions recognized as `(.:format)` request formats.
const FORMATS: &[&str] = &["html", "json", "xml", "txt", "text", "csv", "js", "atom", "rss", "ics", "turbo_stream"];

/// Splits a trailing `.format` extension when it names a known format and
/// follows a non-empty segment (`/posts/1.json` -> `("/posts/1", "json")`,
/// `/users/alice.smith` -> `None`, `/posts/.json` -> `None`).
pub(crate) fn split_format(path: &str) -> Option<(&str, &str)> {
    let (base, ext) = path.rsplit_once('.')?;
    if ext.contains('/') || base.is_empty() || base.ends_with('/') {
        return None;
    }
    FORMATS.contains(&ext).then_some((base, ext))
}

#[derive(Clone, Debug, PartialEq)]
enum Segment {
    Literal(String),
    Param(String),
    Glob(String),
}

/// Escapes each segment of a path, keeping its slashes.
fn escape_path(path: &str) -> String {
    path.split('/').map(|p| utf8_percent_encode(p, SEGMENT).to_string()).collect::<Vec<_>>().join("/")
}

/// The result of matching a request path against a route table.
pub(crate) struct RouteMatch<'a> {
    pub(crate) route: &'a Route,
    pub(crate) params: Vec<(String, String)>,
    pub(crate) format: Option<String>,
}

#[derive(Clone)]
pub struct Route {
    pub verb: &'static str,
    pub pattern: String,
    pub name: Option<String>,
    /// `PostsController`
    pub controller_class: String,
    /// `posts`, used to find `app/views/posts/...`
    pub controller: String,
    pub action: String,
    segments: Vec<Segment>,
    name_prefix: String,
    pub(crate) skip_csrf: bool,
    pub(crate) handler: Handler,
}

impl Route {
    /// `as: :name`
    pub fn as_(&mut self, name: &str) -> &mut Self {
        self.name = Some(format!("{}{name}", self.name_prefix));
        self
    }

    /// `skip_forgery_protection` for routes authenticated by a signed token (such
    /// as Active Storage disk direct uploads).
    pub fn skip_csrf(&mut self) -> &mut Self {
        self.skip_csrf = true;
        self
    }

    /// `posts#index`, or `redirect(301, /new)` for a redirect route.
    pub fn endpoint(&self) -> String {
        if self.controller.is_empty() { self.action.clone() } else { format!("{}#{}", self.controller, self.action) }
    }

    fn matches(&self, path: &str) -> Option<Vec<(String, String)>> {
        let parts: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
        let has_glob = self.segments.iter().any(|s| matches!(s, Segment::Glob(_)));
        if if has_glob { parts.len() < self.segments.len() } else { parts.len() != self.segments.len() } {
            return None;
        }
        let extra = parts.len() - self.segments.len();
        let decode = |part: &str| percent_decode_str(part).decode_utf8_lossy().into_owned();
        let mut params = vec![];
        let mut i = 0;
        for seg in &self.segments {
            match seg {
                Segment::Literal(l) if l == parts[i] => {}
                Segment::Literal(_) => return None,
                Segment::Param(name) => params.push((name.clone(), decode(parts[i]))),
                Segment::Glob(name) => {
                    params.push((name.clone(), parts[i..=i + extra].iter().map(|p| decode(p)).collect::<Vec<_>>().join("/")));
                    i += extra;
                }
            }
            i += 1;
        }
        Some(params)
    }

    fn matches_with_format<'a>(&'a self, path: &str, split: Option<(&str, &str)>) -> Option<RouteMatch<'a>> {
        let with = |params, format| RouteMatch { route: self, params, format };
        match self.segments.last() {
            // Glob routes (`/files/*path`) keep trailing filename extensions.
            Some(Segment::Glob(_)) | None => self.matches(path).map(|params| with(params, None)),
            // Param routes strip a known `.format` first so `/posts/1.json`
            // binds id=1 and format=json, while `/users/alice.smith` keeps the dot.
            Some(Segment::Param(_)) => split
                .and_then(|(base, ext)| self.matches(base).map(|params| with(params, Some(ext.to_string()))))
                .or_else(|| self.matches(path).map(|params| with(params, None))),
            // Literal routes match exact dotted paths (`/feed.xml`) before
            // falling back to stripping a known `.format` (`/posts.json`).
            Some(Segment::Literal(_)) => self
                .matches(path)
                .map(|params| with(params, None))
                .or_else(|| split.and_then(|(base, ext)| self.matches(base).map(|params| with(params, Some(ext.to_string()))))),
        }
    }

    fn generate(&self, args: &[String]) -> std::result::Result<String, String> {
        self.generate_with_options(args, &std::collections::BTreeMap::new())
    }

    fn generate_with_options(&self, args: &[String], options: &std::collections::BTreeMap<String, String>) -> std::result::Result<String, String> {
        let mut remaining_opts = options.clone();
        let mut positional = args.iter();
        let mut positional_left = args.len();
        let mut params_left = self.segments.iter().filter(|s| matches!(s, Segment::Param(_) | Segment::Glob(_))).count();
        let mut next_arg = |name: &str, sigil: char| -> std::result::Result<String, String> {
            params_left -= 1;
            let opt = remaining_opts.remove(name);
            if positional_left <= params_left
                && let Some(opt) = opt
            {
                return Ok(opt);
            }
            positional.next().inspect(|_| positional_left -= 1).cloned().ok_or_else(|| format!("missing argument {sigil}{name}"))
        };

        let mut parts = Vec::with_capacity(self.segments.len());
        for seg in &self.segments {
            match seg {
                Segment::Literal(l) => parts.push(l.clone()),
                Segment::Param(name) => parts.push(utf8_percent_encode(&next_arg(name, ':')?, SEGMENT).to_string()),
                Segment::Glob(name) => parts.push(escape_path(&next_arg(name, '*')?)),
            }
        }

        let mut url = format!("/{}", parts.join("/"));
        if !remaining_opts.is_empty() {
            let query = form_urlencoded::Serializer::new(String::new()).extend_pairs(remaining_opts.iter()).finish();
            url.push('?');
            url.push_str(&query);
        }
        Ok(url)
    }

    pub fn param_names(&self) -> Vec<&str> {
        self.segments
            .iter()
            .filter_map(|s| match s {
                Segment::Param(p) | Segment::Glob(p) => Some(p.as_str()),
                Segment::Literal(_) => None,
            })
            .collect()
    }
}

fn parse_pattern(pattern: &str) -> Vec<Segment> {
    pattern
        .split('/')
        .filter(|s| !s.is_empty())
        .map(|s| match (s.strip_prefix(':'), s.strip_prefix('*')) {
            (Some(p), _) => Segment::Param(p.to_string()),
            (_, Some(p)) => Segment::Glob(p.to_string()),
            _ => Segment::Literal(s.to_string()),
        })
        .collect()
}

/// Turns a handler's Rust type name into `("PostsController", "index")`.
fn names_for<F>() -> (String, String) {
    let full = type_name::<F>();
    // `<blog::app::PostsController as nails::Controller>::index` or `blog::app::pages::home`
    let cleaned = full.replace(['<', '>'], "");
    let cleaned = cleaned.split(" as ").next().map_or_default(ToString::to_string);
    let action = full.rsplit("::").next().unwrap_or("call").to_string();
    let segments: Vec<&str> = cleaned.split("::").collect();
    let owner = if full.contains(" as ") { segments.last().copied() } else { segments.iter().rev().nth(1).copied() };
    let owner = owner.unwrap_or("Anonymous");
    let mut class = if owner.ends_with("Controller") { owner.to_string() } else { format!("{}Controller", cruet::to_pascal_case(owner)) };
    if full.starts_with("nails::health::") {
        class = format!("Nails::{class}");
    }
    (class, action)
}

fn controller_dir(class: &str) -> String {
    let base = class.rsplit("::").next().unwrap_or(class);
    cruet::to_snake_case(base.strip_suffix("Controller").unwrap_or(base))
}

/// What `namespace`, `scope` and `resources ... do` blocks add to the routes drawn inside them.
#[derive(Default, Clone)]
struct Scope {
    /// `/admin/posts/:post_id`
    path: String,
    /// `admin_post_`
    name: String,
    /// `admin`, for `Admin::PostsController` in `app/views/admin/posts`
    module: String,
    /// The enclosing `resources` block, for `member` and `collection`.
    resource: Option<ResourceScope>,
    /// Inside `member`/`collection`: `post` in `publish_post`.
    member: Option<String>,
}

#[derive(Clone)]
struct ResourceScope {
    outer_name: String,
    member_path: String,
    member_name: String,
    collection_path: String,
    collection_name: String,
}

// `routes.routes` is the route table; renaming it would touch every router helper.
#[allow(clippy::struct_field_names)]
#[derive(Default, Clone)]
pub struct Routes {
    pub(crate) routes: Vec<Route>,
    filter: Option<Filter>,
    scope: Scope,
}

impl Routes {
    pub fn new() -> Self {
        Self::default()
    }

    fn full_pattern(&self, pattern: &str) -> String {
        let parts: Vec<&str> = [self.scope.path.as_str(), pattern].iter().map(|p| p.trim_matches('/')).filter(|p| !p.is_empty()).collect();
        format!("/{}", parts.join("/"))
    }

    /// `new_` + `admin_post_` + `comment`
    fn name(&self, action: &str, base: &str) -> String {
        let action = if action.is_empty() { String::new() } else { format!("{action}_") };
        format!("{action}{}{base}", self.scope.name)
    }

    fn add(&mut self, verb: &'static str, pattern: &str, class: String, action: String, name: Option<String>, handler: Handler) -> &mut Route {
        let handler: Handler = match self.filter.clone() {
            Some(filter) => Arc::new(move |c: &mut Ctx| filter(c, &*handler)),
            None => handler,
        };
        let pattern = self.full_pattern(pattern);
        let module = &self.scope.module;
        let (controller_class, controller) = if class.is_empty() {
            (class, String::new())
        } else if module.is_empty() {
            (class.clone(), controller_dir(&class))
        } else {
            let namespace: Vec<String> = module.split('/').map(cruet::to_pascal_case).collect();
            (format!("{}::{class}", namespace.join("::")), format!("{module}/{}", controller_dir(&class)))
        };
        self.routes.push(Route {
            verb,
            segments: parse_pattern(&pattern),
            pattern,
            name,
            controller,
            controller_class,
            action,
            name_prefix: self.scope.name.clone(),
            skip_csrf: false,
            handler,
        });
        self.routes.last_mut().unwrap()
    }

    /// `get "about"` is named `about`; paths with params get no default name.
    /// In `member`/`collection` every verb is named, like `publish_post`.
    fn default_name(&self, verb: &str, pattern: &str) -> Option<String> {
        (!pattern.contains([':', '*']) && (verb == "GET" || self.scope.member.is_some()))
            .then(|| pattern.trim_matches('/').replace(['/', '-', '.'], "_"))
            .filter(|n| !n.is_empty())
            .map(|n| match &self.scope.member {
                Some(member) => self.name(&n, member),
                None => self.name("", &n),
            })
            .filter(|n| !self.routes.iter().any(|r| r.name.as_deref() == Some(n)))
    }

    fn add_fn<F>(&mut self, verb: &'static str, pattern: &str, handler: F) -> &mut Route
    where
        F: Fn(&mut Ctx) -> Result<Response> + Send + Sync + 'static,
    {
        let (class, action) = names_for::<F>();
        let name = self.default_name(verb, pattern);
        self.add(verb, pattern, class, action, name, Arc::new(handler))
    }

    /// `get "/about", to: "pages#about"` is `r.get("/about", PagesController::about)`.
    pub fn get<F>(&mut self, pattern: &str, handler: F) -> &mut Route
    where
        F: Fn(&mut Ctx) -> Result<Response> + Send + Sync + 'static,
    {
        self.add_fn("GET", pattern, handler)
    }

    pub fn post<F>(&mut self, pattern: &str, handler: F) -> &mut Route
    where
        F: Fn(&mut Ctx) -> Result<Response> + Send + Sync + 'static,
    {
        self.add_fn("POST", pattern, handler)
    }

    pub fn patch<F>(&mut self, pattern: &str, handler: F) -> &mut Route
    where
        F: Fn(&mut Ctx) -> Result<Response> + Send + Sync + 'static,
    {
        self.add_fn("PATCH", pattern, handler)
    }

    pub fn put<F>(&mut self, pattern: &str, handler: F) -> &mut Route
    where
        F: Fn(&mut Ctx) -> Result<Response> + Send + Sync + 'static,
    {
        self.add_fn("PUT", pattern, handler)
    }

    pub fn delete<F>(&mut self, pattern: &str, handler: F) -> &mut Route
    where
        F: Fn(&mut Ctx) -> Result<Response> + Send + Sync + 'static,
    {
        self.add_fn("DELETE", pattern, handler)
    }

    /// `get "/old", to: redirect("/new")`: a 301 to `to`, where `%{name}`
    /// is replaced by that path param, as in `redirect("/articles/%{id}")`.
    pub fn get_redirect(&mut self, pattern: &str, to: &str) -> &mut Route {
        let name = self.default_name("GET", pattern);
        let target = to.to_string();
        let handler = move |c: &mut Ctx| {
            let location = c.params().iter().fold(target.clone(), |l, (k, v)| l.replace(&format!("%{{{k}}}"), &escape_path(v)));
            Ok(c.redirect(&location, 301))
        };
        self.add("GET", pattern, String::new(), format!("redirect(301, {to})"), name, Arc::new(handler))
    }

    /// `root "posts#index"` is `r.root(PostsController::index)`.
    pub fn root<F>(&mut self, handler: F) -> &mut Route
    where
        F: Fn(&mut Ctx) -> Result<Response> + Send + Sync + 'static,
    {
        let (class, action) = names_for::<F>();
        let name = self.name("", "root");
        self.add("GET", "/", class, action, Some(name), Arc::new(handler))
    }

    /// Routes drawn inside run `C`'s `before_action`/`after_action`:
    /// `r.controller::<PagesController>(|r| { r.get("/about", PagesController::about); })`
    pub fn controller<C: Controller>(&mut self, draw: impl FnOnce(&mut Routes)) {
        let previous = self.filter.replace(Arc::new(|c: &mut Ctx, action: &dyn Fn(&mut Ctx) -> Result<Response>| run_action::<C>(c, action)));
        draw(self);
        self.filter = previous;
    }

    fn scoped(&mut self, scope: Scope, draw: impl FnOnce(&mut Routes)) {
        let previous = std::mem::replace(&mut self.scope, scope);
        draw(self);
        self.scope = previous;
    }

    /// `namespace :admin do ... end`: `/admin` paths, `admin_` helpers and
    /// `Admin::PostsController` with views in `app/views/admin/posts`.
    pub fn namespace(&mut self, name: &str, draw: impl FnOnce(&mut Routes)) {
        let module = if self.scope.module.is_empty() { name.to_string() } else { format!("{}/{name}", self.scope.module) };
        let scope = Scope { path: self.full_pattern(name), name: format!("{}{name}_", self.scope.name), module, resource: None, member: None };
        self.scoped(scope, draw);
    }

    /// `scope "/v1" do ... end`: a path prefix only.
    pub fn scope(&mut self, path: &str, draw: impl FnOnce(&mut Routes)) {
        let scope = Scope { path: self.full_pattern(path), ..self.scope.clone() };
        self.scoped(scope, draw);
    }

    /// `member do post :publish end` in a resources block: `/posts/:id/publish`, `publish_post`.
    pub fn member(&mut self, draw: impl FnOnce(&mut Routes)) {
        let resource = self.scope.resource.clone().expect("`member` is only allowed inside a resources block");
        let scope = Scope { path: resource.member_path, name: resource.outer_name, member: Some(resource.member_name), resource: None, ..self.scope.clone() };
        self.scoped(scope, draw);
    }

    /// `collection do get :search end` in a resources block: `/posts/search`, `search_posts`.
    pub fn collection(&mut self, draw: impl FnOnce(&mut Routes)) {
        let resource = self.scope.resource.clone().expect("`collection` is only allowed inside a resources block");
        let scope =
            Scope { path: resource.collection_path, name: resource.outer_name, member: Some(resource.collection_name), resource: None, ..self.scope.clone() };
        self.scoped(scope, draw);
    }

    /// `resources :posts`: the seven `RESTful` routes, drawn when the returned
    /// [`Resources`] is dropped, so options and a block chain on.
    pub fn resources<C: Controller>(&mut self, name: &str) -> Resources<'_, C> {
        Resources::new(self, name, false, &["index", "create", "new", "edit", "show", "update", "destroy"])
    }

    /// `resources :posts, only: [:index, :show]`
    pub fn resources_only<C: Controller>(&mut self, name: &str, only: &[&str]) -> Resources<'_, C> {
        self.resources::<C>(name).only(only)
    }

    fn add_resources<C: Controller>(&mut self, name: &str, actions: &[String], param: &str) {
        let class = type_name::<C>().rsplit("::").next().unwrap_or("").to_string();
        let singular = cruet::to_singular(name);
        let base = format!("/{name}");
        let member = format!("/{name}/:{param}");
        let (index_name, show_name) = (self.name("", name), self.name("", &singular));
        let table: [(&str, &'static str, String, Option<String>, Handler); 8] = [
            ("index", "GET", base.clone(), Some(index_name.clone()), Arc::new(|c: &mut Ctx| C::index(c))),
            ("create", "POST", base.clone(), None, Arc::new(|c: &mut Ctx| C::create(c))),
            ("new", "GET", format!("{base}/new"), Some(self.name("new", &singular)), Arc::new(|c: &mut Ctx| C::new(c))),
            ("edit", "GET", format!("{member}/edit"), Some(self.name("edit", &singular)), Arc::new(|c: &mut Ctx| C::edit(c))),
            ("show", "GET", member.clone(), Some(show_name.clone()), Arc::new(|c: &mut Ctx| C::show(c))),
            ("update", "PATCH", member.clone(), None, Arc::new(|c: &mut Ctx| C::update(c))),
            ("update", "PUT", member.clone(), None, Arc::new(|c: &mut Ctx| C::update(c))),
            ("destroy", "DELETE", member.clone(), None, Arc::new(|c: &mut Ctx| C::destroy(c))),
        ];
        for (action, verb, pattern, route_name, handler) in table {
            if actions.iter().any(|a| a == action) {
                // A name is only attached to the first route that uses it, like Rails.
                let route_name = route_name.filter(|n| !self.routes.iter().any(|r| r.name.as_deref() == Some(n)));
                self.add(verb, &pattern, class.clone(), action.to_string(), route_name, handler);
            }
        }
        // `posts_path` must exist even when only `create` was requested.
        self.name_first(&base, index_name);
        self.name_first(&member, show_name);
    }

    /// Names the first route at `pattern` unless a route already has `name`.
    fn name_first(&mut self, pattern: &str, name: String) {
        let pattern = self.full_pattern(pattern);
        if !self.routes.iter().any(|r| r.name.as_deref() == Some(name.as_str()))
            && let Some(r) = self.routes.iter_mut().find(|r| r.pattern == pattern)
        {
            r.name = Some(name);
        }
    }

    /// `resource :session`: a singular resource with no index and no id in
    /// its paths (`/session`, `/session/new`, `/session/edit`).
    pub fn resource<C: Controller>(&mut self, name: &str) -> Resources<'_, C> {
        Resources::new(self, name, true, &["create", "new", "edit", "show", "update", "destroy"])
    }

    /// `resource :session, only: [:new, :create, :destroy]`
    pub fn resource_only<C: Controller>(&mut self, name: &str, only: &[&str]) -> Resources<'_, C> {
        self.resource::<C>(name).only(only)
    }

    fn add_resource<C: Controller>(&mut self, name: &str, actions: &[String]) {
        let class = type_name::<C>().rsplit("::").next().unwrap_or("").to_string();
        let base = format!("/{name}");
        let show_name = self.name("", name);
        let table: [(&str, &'static str, String, Option<String>, Handler); 7] = [
            ("create", "POST", base.clone(), None, Arc::new(|c: &mut Ctx| C::create(c))),
            ("new", "GET", format!("{base}/new"), Some(self.name("new", name)), Arc::new(|c: &mut Ctx| C::new(c))),
            ("edit", "GET", format!("{base}/edit"), Some(self.name("edit", name)), Arc::new(|c: &mut Ctx| C::edit(c))),
            ("show", "GET", base.clone(), Some(show_name.clone()), Arc::new(|c: &mut Ctx| C::show(c))),
            ("update", "PATCH", base.clone(), None, Arc::new(|c: &mut Ctx| C::update(c))),
            ("update", "PUT", base.clone(), None, Arc::new(|c: &mut Ctx| C::update(c))),
            ("destroy", "DELETE", base.clone(), None, Arc::new(|c: &mut Ctx| C::destroy(c))),
        ];
        for (action, verb, pattern, route_name, handler) in table {
            if actions.iter().any(|a| a == action) {
                self.add(verb, &pattern, class.clone(), action.to_string(), route_name, handler);
            }
        }
        // `session_path` must exist even without `show`.
        self.name_first(&base, show_name);
    }

    pub fn all(&self) -> &[Route] {
        &self.routes
    }

    /// Finds the route for a request, returning it with its path params.
    pub fn recognize(&self, verb: &str, path: &str) -> Option<(&Route, Vec<(String, String)>)> {
        let verb = if verb == "HEAD" { "GET" } else { verb };
        self.routes.iter().filter(|r| r.verb == verb).find_map(|r| r.matches(path).map(|p| (r, p)))
    }

    /// Finds the route for a request, returning its path params and any
    /// trailing `(.:format)` extension stripped during matching.
    pub(crate) fn recognize_with_format(&self, verb: &str, path: &str) -> Option<RouteMatch<'_>> {
        let verb = if verb == "HEAD" { "GET" } else { verb };
        let split = split_format(path);
        self.routes.iter().filter(|r| r.verb == verb).find_map(|r| r.matches_with_format(path, split))
    }

    /// `post_path(@post)` is `routes.path("post", &["4"])`. Like Rails'
    /// `UrlGenerationError`, an unknown name or a missing argument is an error.
    pub fn path(&self, name: &str, args: &[String]) -> std::result::Result<String, String> {
        let route = self.routes.iter().find(|r| r.name.as_deref() == Some(name)).ok_or_else(|| format!("undefined route helper `{name}_path`"))?;
        route.generate(args).map_err(|e| format!("{e} for `{name}_path`"))
    }

    /// Generates a named path with `default_url_options` (filling matching path
    /// parameters such as `:locale` and appending remaining entries as query params).
    pub fn path_with_options(&self, name: &str, args: &[String], options: &std::collections::BTreeMap<String, String>) -> std::result::Result<String, String> {
        let route = self.routes.iter().find(|r| r.name.as_deref() == Some(name)).ok_or_else(|| format!("undefined route helper `{name}_path`"))?;
        route.generate_with_options(args, options).map_err(|e| format!("{e} for `{name}_path`"))
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.routes.iter().filter_map(|r| r.name.as_deref())
    }

    /// The `bin/rails routes` table.
    pub fn table(&self) -> String {
        let rows: Vec<[String; 4]> =
            self.routes.iter().map(|r| [r.name.clone().unwrap_or_default(), r.verb.to_string(), format!("{}(.:format)", r.pattern), r.endpoint()]).collect();
        let header = ["Prefix".to_string(), "Verb".into(), "URI Pattern".into(), "Controller#Action".into()];
        let width = |i: usize| rows.iter().chain(std::iter::once(&header)).map(|r| r[i].len()).max().unwrap_or(0);
        let (w0, w1, w2) = (width(0), width(1), width(2));
        let mut out = String::new();
        for row in std::iter::once(&header).chain(rows.iter()) {
            out.push_str(&format!("{:>w0$} {:<w1$} {:<w2$} {}\n", row[0], row[1], row[2], row[3]));
        }
        out
    }
}

type Block<'a> = Box<dyn FnOnce(&mut Routes) + 'a>;

/// `resources :posts, ... do ... end`, drawn when dropped:
///
/// ```
/// # use nails::prelude::*;
/// # struct PostsController;
/// # impl Controller for PostsController {}
/// # impl PostsController {
/// #     fn publish(_: &mut Ctx) -> Result<Response> { Ok(Response::text(200, "")) }
/// #     fn search(_: &mut Ctx) -> Result<Response> { Ok(Response::text(200, "")) }
/// # }
/// # struct CommentsController;
/// # impl Controller for CommentsController {}
/// # let mut r = Routes::new();
/// r.resources::<PostsController>("posts").except(&["destroy"]).draw(|r| {
///     r.member(|r| { r.post("publish", PostsController::publish); });
///     r.collection(|r| { r.get("search", PostsController::search); });
///     r.resources::<CommentsController>("comments");
/// });
/// ```
pub struct Resources<'a, C: Controller> {
    routes: &'a mut Routes,
    name: String,
    singular: bool,
    actions: Vec<String>,
    param: String,
    block: Option<Block<'a>>,
    controller: PhantomData<C>,
}

impl<'a, C: Controller> Resources<'a, C> {
    fn new(routes: &'a mut Routes, name: &str, singular: bool, actions: &[&str]) -> Self {
        let actions = actions.iter().map(ToString::to_string).collect();
        Self { routes, name: name.to_string(), singular, actions, param: "id".into(), block: None, controller: PhantomData }
    }

    /// `only: [:index, :show]`
    pub fn only(mut self, only: &[&str]) -> Self {
        self.actions.retain(|a| only.contains(&a.as_str()));
        self
    }

    /// `except: [:destroy]`
    pub fn except(mut self, except: &[&str]) -> Self {
        self.actions.retain(|a| !except.contains(&a.as_str()));
        self
    }

    /// `param: :token`: `/passwords/:token/edit`, and `:password_token` for nested routes.
    pub fn param(mut self, param: &str) -> Self {
        self.param = param.to_string();
        self
    }

    /// The `do ... end` block: nested resources and `member`/`collection` routes,
    /// drawn before the resource's own so `/posts/search` wins over `/posts/:id`.
    pub fn draw(mut self, block: impl FnOnce(&mut Routes) + 'a) -> Self {
        self.block = Some(Box::new(block));
        self
    }
}

impl<C: Controller> Drop for Resources<'_, C> {
    fn drop(&mut self) {
        let (name, singular, actions, param, block) =
            (self.name.clone(), self.singular, std::mem::take(&mut self.actions), self.param.clone(), self.block.take());
        self.routes.controller::<C>(|r| {
            if let Some(block) = block {
                let one = if singular { name.clone() } else { cruet::to_singular(&name) };
                let collection_path = r.full_pattern(&name);
                let member_path = if singular { collection_path.clone() } else { format!("{collection_path}/:{param}") };
                let path = if singular { collection_path.clone() } else { format!("{collection_path}/:{one}_{param}") };
                let resource =
                    ResourceScope { outer_name: r.scope.name.clone(), member_path, member_name: one.clone(), collection_path, collection_name: name.clone() };
                let scope = Scope { path, name: r.name("", &format!("{one}_")), resource: Some(resource), member: None, ..r.scope.clone() };
                r.scoped(scope, block);
            }
            if singular {
                r.add_resource::<C>(&name, &actions);
            } else {
                r.add_resources::<C>(&name, &actions, &param);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct PostsController;
    impl Controller for PostsController {}
    impl PostsController {
        fn publish(_: &mut Ctx) -> Result<Response> {
            Ok(Response::text(200, ""))
        }
        fn search(_: &mut Ctx) -> Result<Response> {
            Ok(Response::text(200, ""))
        }
    }
    struct CommentsController;
    impl Controller for CommentsController {}

    #[test]
    fn resources_routes() {
        let mut r = Routes::new();
        r.resources::<PostsController>("posts");
        let (route, params) = r.recognize("GET", "/posts/7/edit").unwrap();
        assert_eq!(route.action, "edit");
        assert_eq!(route.controller, "posts");
        assert_eq!(params, vec![("id".to_string(), "7".to_string())]);
        assert_eq!(r.recognize("DELETE", "/posts/7").unwrap().0.action, "destroy");
        assert_eq!(r.path("edit_post", &["7".into()]).as_deref(), Ok("/posts/7/edit"));
        assert_eq!(r.path("posts", &[]).as_deref(), Ok("/posts"));
        assert_eq!(r.path("new_post", &[]).as_deref(), Ok("/posts/new"));
        assert!(r.recognize("GET", "/nope").is_none());
        assert_eq!(r.path("post", &[]).unwrap_err(), "missing argument :id for `post_path`");
        assert_eq!(r.path("nope", &[]).unwrap_err(), "undefined route helper `nope_path`");
    }

    #[test]
    fn params_round_trip() {
        let mut r = Routes::new();
        r.resources::<PostsController>("posts");
        for id in ["c++", "a b", "a/b", "é", "100%"] {
            let path = r.path("post", &[id.into()]).unwrap();
            assert_eq!(r.recognize("GET", &path).unwrap().1, vec![("id".to_string(), id.to_string())], "{path}");
        }
        assert_eq!(r.path("post", &["a/b c".into()]).as_deref(), Ok("/posts/a%2Fb%20c"));
    }

    #[test]
    fn singular_resource_routes() {
        struct SessionsController;
        impl Controller for SessionsController {}

        let mut r = Routes::new();
        r.resource_only::<SessionsController>("session", &["new", "create", "destroy"]);
        let (route, params) = r.recognize("DELETE", "/session").unwrap();
        assert_eq!((route.action.as_str(), route.controller.as_str()), ("destroy", "sessions"));
        assert!(params.is_empty());
        assert_eq!(r.recognize("GET", "/session/new").unwrap().0.action, "new");
        assert!(r.recognize("GET", "/session").is_none());
        assert_eq!(r.path("session", &[]).as_deref(), Ok("/session"));
        assert_eq!(r.path("new_session", &[]).as_deref(), Ok("/session/new"));
    }

    #[test]
    fn handler_names() {
        mod pages {
            use super::*;
            pub struct PagesController;
            impl PagesController {
                pub fn about(_: &mut Ctx) -> Result<Response> {
                    Ok(Response::text(200, "hi"))
                }
            }
            pub fn home(_: &mut Ctx) -> Result<Response> {
                Ok(Response::text(200, "hi"))
            }
        }
        let mut r = Routes::new();
        r.get("/about", pages::PagesController::about);
        let route = &r.all()[0];
        assert_eq!(route.controller_class, "PagesController");
        assert_eq!(route.action, "about");
        assert_eq!(route.name.as_deref(), Some("about"));
        r.get("/home", pages::home);
        assert_eq!((r.all()[1].controller_class.as_str(), r.all()[1].controller.as_str()), ("PagesController", "pages"));
    }

    #[test]
    fn nested_resources_with_member_and_collection_routes() {
        let mut r = Routes::new();
        r.resources::<PostsController>("posts").draw(|r| {
            r.member(|r| {
                r.post("publish", PostsController::publish);
            });
            r.collection(|r| {
                r.get("search", PostsController::search);
            });
            r.resources::<CommentsController>("comments");
        });
        assert_eq!(r.recognize("GET", "/posts/search").unwrap().0.action, "search");
        assert_eq!(r.recognize("POST", "/posts/1/publish").unwrap().0.controller_class, "PostsController");
        let (route, params) = r.recognize("GET", "/posts/1/comments/2/edit").unwrap();
        assert_eq!((route.controller.as_str(), route.action.as_str()), ("comments", "edit"));
        assert_eq!(params, vec![("post_id".to_string(), "1".to_string()), ("id".to_string(), "2".to_string())]);
        let path = |name: &str, args: &[&str]| r.path(name, &args.iter().map(ToString::to_string).collect::<Vec<_>>()).unwrap();
        assert_eq!(path("post_comments", &["1"]), "/posts/1/comments");
        assert_eq!(path("new_post_comment", &["1"]), "/posts/1/comments/new");
        assert_eq!(path("edit_post_comment", &["1", "2"]), "/posts/1/comments/2/edit");
        assert_eq!(path("post_comment", &["1", "2"]), "/posts/1/comments/2");
        assert_eq!(path("publish_post", &["1"]), "/posts/1/publish");
        assert_eq!(path("search_posts", &[]), "/posts/search");
    }

    #[test]
    fn namespaces_and_scopes() {
        let mut r = Routes::new();
        r.namespace("admin", |r| {
            r.resources_only::<PostsController>("posts", &["index"]).draw(|r| {
                r.resources_only::<CommentsController>("comments", &["index", "show"]);
            });
        });
        r.scope("/v1", |r| {
            r.resources_only::<PostsController>("posts", &["index"]);
        });
        let (route, _) = r.recognize("GET", "/admin/posts/1/comments/2").unwrap();
        assert_eq!((route.controller_class.as_str(), route.controller.as_str()), ("Admin::CommentsController", "admin/comments"));
        assert_eq!(r.path("admin_post_comment", &["1".into(), "2".into()]).as_deref(), Ok("/admin/posts/1/comments/2"));
        assert_eq!(r.path("posts", &[]).as_deref(), Ok("/v1/posts"));
        assert_eq!(
            r.table(),
            "             Prefix Verb URI Pattern                                  Controller#Action
admin_post_comments GET  /admin/posts/:post_id/comments(.:format)     admin/comments#index
 admin_post_comment GET  /admin/posts/:post_id/comments/:id(.:format) admin/comments#show
        admin_posts GET  /admin/posts(.:format)                       admin/posts#index
              posts GET  /v1/posts(.:format)                          posts#index
"
        );
    }

    #[test]
    fn param_and_except() {
        let mut r = Routes::new();
        r.resources::<PostsController>("passwords").param("token").except(&["index", "show", "destroy"]);
        let (route, params) = r.recognize("GET", "/passwords/abc/edit").unwrap();
        assert_eq!(route.action, "edit");
        assert_eq!(params, vec![("token".to_string(), "abc".to_string())]);
        assert!(r.recognize("DELETE", "/passwords/abc").is_none());
        assert_eq!(r.path("edit_password", &["abc".into()]).as_deref(), Ok("/passwords/abc/edit"));
        assert_eq!(r.path("password", &["abc".into()]).as_deref(), Ok("/passwords/abc"));
    }

    #[test]
    fn glob_segments_take_the_rest_of_the_path() {
        let mut r = Routes::new();
        r.get("/files/*path/raw", PostsController::search).as_("raw_file");
        assert_eq!(r.recognize("GET", "/files/a/b%20c/raw").unwrap().1, vec![("path".to_string(), "a/b c".to_string())]);
        assert!(r.recognize("GET", "/files/raw").is_none());
        assert_eq!(r.path("raw_file", &["a/b c".into()]).as_deref(), Ok("/files/a/b%20c/raw"));
    }

    #[test]
    fn format_extension_respects_literal_glob_and_dotted_param_paths() {
        let mut r = Routes::new();
        r.get("/feed.xml", PostsController::search);
        r.resources_only::<PostsController>("posts", &["index", "show"]);
        r.get("/users/:username", PostsController::show);
        r.get("/files/*path", PostsController::search);

        let m = r.recognize_with_format("GET", "/feed.xml").unwrap();
        assert_eq!((m.route.pattern.as_str(), m.params.as_slice(), m.format.as_deref()), ("/feed.xml", &[][..], None));

        let m = r.recognize_with_format("GET", "/posts.json").unwrap();
        assert_eq!((m.route.action.as_str(), m.params.as_slice(), m.format.as_deref()), ("index", &[][..], Some("json")));

        let m = r.recognize_with_format("GET", "/posts/1.json").unwrap();
        assert_eq!((m.route.action.as_str(), m.params, m.format.as_deref()), ("show", vec![("id".into(), "1".into())], Some("json")));

        let m = r.recognize_with_format("GET", "/users/alice.smith").unwrap();
        assert_eq!((m.route.pattern.as_str(), m.params, m.format.as_deref()), ("/users/:username", vec![("username".into(), "alice.smith".into())], None));

        let m = r.recognize_with_format("GET", "/files/images/logo.png").unwrap();
        assert_eq!((m.route.pattern.as_str(), m.params, m.format.as_deref()), ("/files/*path", vec![("path".into(), "images/logo.png".into())], None));

        let m = r.recognize_with_format("GET", "/files/data.json").unwrap();
        assert_eq!((m.route.pattern.as_str(), m.params, m.format.as_deref()), ("/files/*path", vec![("path".into(), "data.json".into())], None));
    }

    // Rails: ActionDispatch::Routing::RouteSet default_url_options
    // https://guides.rubyonrails.org/v8.1/i18n.html#setting-the-locale-from-url-params
    #[test]
    fn path_with_options_drops_default_when_positional_arg_fills_segment() {
        let mut r = Routes::new();
        r.get("/:locale/books/:id", PostsController::show).as_("localized_book");
        r.get("/books/:id", PostsController::show).as_("book");

        let locale_en = std::collections::BTreeMap::from([("locale".into(), "en".into())]);
        assert_eq!(r.path_with_options("localized_book", &["es".into(), "42".into()], &locale_en).as_deref(), Ok("/es/books/42"));
        assert_eq!(r.path_with_options("localized_book", &["42".into()], &locale_en).as_deref(), Ok("/en/books/42"));

        let with_extra = std::collections::BTreeMap::from([("locale".into(), "en".into()), ("tab".into(), "reviews".into())]);
        assert_eq!(r.path_with_options("localized_book", &["es".into(), "42".into()], &with_extra).as_deref(), Ok("/es/books/42?tab=reviews"));
        assert_eq!(r.path_with_options("book", &["42".into()], &locale_en).as_deref(), Ok("/books/42?locale=en"));
    }
}
