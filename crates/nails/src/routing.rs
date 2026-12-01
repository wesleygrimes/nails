//! ActionDispatch::Routing: `config/routes.rs` draws into a `Routes` table,
//! which recognizes requests and generates named `*_path` helpers.

use std::any::type_name;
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

#[derive(Clone, Debug, PartialEq)]
enum Segment {
    Literal(String),
    Param(String),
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
    pub(crate) handler: Handler,
}

impl Route {
    /// `as: :name`
    pub fn as_(&mut self, name: &str) -> &mut Self {
        self.name = Some(name.to_string());
        self
    }

    fn matches(&self, path: &str) -> Option<Vec<(String, String)>> {
        let parts: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
        if parts.len() != self.segments.len() {
            return None;
        }
        let mut params = vec![];
        for (seg, part) in self.segments.iter().zip(parts) {
            match seg {
                Segment::Literal(l) if l == part => {}
                Segment::Literal(_) => return None,
                Segment::Param(name) => params.push((name.clone(), percent_decode_str(part).decode_utf8_lossy().into_owned())),
            }
        }
        Some(params)
    }

    fn generate(&self, args: &[String]) -> std::result::Result<String, String> {
        let mut args = args.iter();
        let path = self
            .segments
            .iter()
            .map(|s| match s {
                Segment::Literal(l) => Ok(l.clone()),
                Segment::Param(p) => args.next().map(|a| utf8_percent_encode(a, SEGMENT).to_string()).ok_or_else(|| format!("missing argument :{p}")),
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(format!("/{}", path.join("/")))
    }

    pub fn param_names(&self) -> Vec<&str> {
        self.segments.iter().filter_map(|s| if let Segment::Param(p) = s { Some(p.as_str()) } else { None }).collect()
    }
}

fn parse_pattern(pattern: &str) -> Vec<Segment> {
    pattern
        .split('/')
        .filter(|s| !s.is_empty())
        .map(|s| match s.strip_prefix(':') {
            Some(p) => Segment::Param(p.to_string()),
            None => Segment::Literal(s.to_string()),
        })
        .collect()
}

/// Turns a handler's Rust type name into `("PostsController", "index")`.
fn names_for<F>() -> (String, String) {
    let full = type_name::<F>();
    // `<blog::app::PostsController as nails::Controller>::index` or `blog::app::pages::home`
    let cleaned = full.replace(['<', '>'], "");
    let cleaned = cleaned.split(" as ").next().map(|s| s.to_string()).unwrap_or_default();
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

#[derive(Default, Clone)]
pub struct Routes {
    pub(crate) routes: Vec<Route>,
    filter: Option<Filter>,
}

impl Routes {
    pub fn new() -> Self {
        Self::default()
    }

    fn add(&mut self, verb: &'static str, pattern: &str, class: String, action: String, name: Option<String>, handler: Handler) -> &mut Route {
        let handler: Handler = match self.filter.clone() {
            Some(filter) => Arc::new(move |c: &mut Ctx| filter(c, &*handler)),
            None => handler,
        };
        let pattern = if pattern.starts_with('/') { pattern.to_string() } else { format!("/{pattern}") };
        self.routes.push(Route {
            verb,
            segments: parse_pattern(&pattern),
            pattern,
            name,
            controller: controller_dir(&class),
            controller_class: class,
            action,
            handler,
        });
        self.routes.last_mut().unwrap()
    }

    fn add_fn<F>(&mut self, verb: &'static str, pattern: &str, handler: F) -> &mut Route
    where
        F: Fn(&mut Ctx) -> Result<Response> + Send + Sync + 'static,
    {
        let (class, action) = names_for::<F>();
        // `get "about"` is named `about`; paths with params get no default name.
        let name = (!pattern.contains(':') && verb == "GET")
            .then(|| pattern.trim_matches('/').replace(['/', '-', '.'], "_"))
            .filter(|n| !n.is_empty() && !self.routes.iter().any(|r| r.name.as_deref() == Some(n)));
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

    /// `root "posts#index"` is `r.root(PostsController::index)`.
    pub fn root<F>(&mut self, handler: F) -> &mut Route
    where
        F: Fn(&mut Ctx) -> Result<Response> + Send + Sync + 'static,
    {
        let (class, action) = names_for::<F>();
        self.add("GET", "/", class, action, Some("root".into()), Arc::new(handler))
    }

    /// Routes drawn inside run `C`'s `before_action`/`after_action`:
    /// `r.controller::<PagesController>(|r| { r.get("/about", PagesController::about); })`
    pub fn controller<C: Controller>(&mut self, draw: impl FnOnce(&mut Routes)) {
        let previous = self.filter.replace(Arc::new(|c: &mut Ctx, action: &dyn Fn(&mut Ctx) -> Result<Response>| run_action::<C>(c, action)));
        draw(self);
        self.filter = previous;
    }

    /// `resources :posts`: the seven RESTful routes.
    pub fn resources<C: Controller>(&mut self, name: &str) {
        self.resources_only::<C>(name, &["index", "create", "new", "edit", "show", "update", "destroy"]);
    }

    /// `resources :posts, only: [:index, :show]`
    pub fn resources_only<C: Controller>(&mut self, name: &str, only: &[&str]) {
        self.controller::<C>(|r| r.add_resources::<C>(name, only));
    }

    fn add_resources<C: Controller>(&mut self, name: &str, only: &[&str]) {
        let class = type_name::<C>().rsplit("::").next().unwrap_or("").to_string();
        let singular = cruet::to_singular(name);
        let base = format!("/{name}");
        let member = format!("/{name}/:id");
        let table: [(&str, &'static str, String, Option<String>, Handler); 8] = [
            ("index", "GET", base.clone(), Some(name.to_string()), Arc::new(|c: &mut Ctx| C::index(c))),
            ("create", "POST", base.clone(), None, Arc::new(|c: &mut Ctx| C::create(c))),
            ("new", "GET", format!("{base}/new"), Some(format!("new_{singular}")), Arc::new(|c: &mut Ctx| C::new(c))),
            ("edit", "GET", format!("{member}/edit"), Some(format!("edit_{singular}")), Arc::new(|c: &mut Ctx| C::edit(c))),
            ("show", "GET", member.clone(), Some(singular.clone()), Arc::new(|c: &mut Ctx| C::show(c))),
            ("update", "PATCH", member.clone(), None, Arc::new(|c: &mut Ctx| C::update(c))),
            ("update", "PUT", member.clone(), None, Arc::new(|c: &mut Ctx| C::update(c))),
            ("destroy", "DELETE", member.clone(), None, Arc::new(|c: &mut Ctx| C::destroy(c))),
        ];
        for (action, verb, pattern, route_name, handler) in table {
            if only.contains(&action) {
                // A name is only attached to the first route that uses it, like Rails.
                let route_name = route_name.filter(|n| !self.routes.iter().any(|r| r.name.as_deref() == Some(n)));
                self.add(verb, &pattern, class.clone(), action.to_string(), route_name, handler);
            }
        }
        // `posts_path` must exist even when only `create` was requested.
        if !self.routes.iter().any(|r| r.name.as_deref() == Some(name))
            && let Some(r) = self.routes.iter_mut().find(|r| r.pattern == base)
        {
            r.name = Some(name.to_string());
        }
        if !self.routes.iter().any(|r| r.name.as_deref() == Some(singular.as_str()))
            && let Some(r) = self.routes.iter_mut().find(|r| r.pattern == member)
        {
            r.name = Some(singular);
        }
    }

    /// `resource :session`: a singular resource with no index and no id in
    /// its paths (`/session`, `/session/new`, `/session/edit`).
    pub fn resource<C: Controller>(&mut self, name: &str) {
        self.resource_only::<C>(name, &["create", "new", "edit", "show", "update", "destroy"]);
    }

    /// `resource :session, only: [:new, :create, :destroy]`
    pub fn resource_only<C: Controller>(&mut self, name: &str, only: &[&str]) {
        self.controller::<C>(|r| r.add_resource::<C>(name, only));
    }

    fn add_resource<C: Controller>(&mut self, name: &str, only: &[&str]) {
        let class = type_name::<C>().rsplit("::").next().unwrap_or("").to_string();
        let base = format!("/{name}");
        let table: [(&str, &'static str, String, Option<String>, Handler); 7] = [
            ("create", "POST", base.clone(), None, Arc::new(|c: &mut Ctx| C::create(c))),
            ("new", "GET", format!("{base}/new"), Some(format!("new_{name}")), Arc::new(|c: &mut Ctx| C::new(c))),
            ("edit", "GET", format!("{base}/edit"), Some(format!("edit_{name}")), Arc::new(|c: &mut Ctx| C::edit(c))),
            ("show", "GET", base.clone(), Some(name.to_string()), Arc::new(|c: &mut Ctx| C::show(c))),
            ("update", "PATCH", base.clone(), None, Arc::new(|c: &mut Ctx| C::update(c))),
            ("update", "PUT", base.clone(), None, Arc::new(|c: &mut Ctx| C::update(c))),
            ("destroy", "DELETE", base.clone(), None, Arc::new(|c: &mut Ctx| C::destroy(c))),
        ];
        for (action, verb, pattern, route_name, handler) in table {
            if only.contains(&action) {
                self.add(verb, &pattern, class.clone(), action.to_string(), route_name, handler);
            }
        }
        // `session_path` must exist even without `show`.
        if !self.routes.iter().any(|r| r.name.as_deref() == Some(name))
            && let Some(r) = self.routes.iter_mut().find(|r| r.pattern == base)
        {
            r.name = Some(name.to_string());
        }
    }

    pub fn all(&self) -> &[Route] {
        &self.routes
    }

    /// Finds the route for a request, returning it with its path params.
    pub fn recognize(&self, verb: &str, path: &str) -> Option<(&Route, Vec<(String, String)>)> {
        let verb = if verb == "HEAD" { "GET" } else { verb };
        self.routes.iter().filter(|r| r.verb == verb).find_map(|r| r.matches(path).map(|p| (r, p)))
    }

    /// `post_path(@post)` is `routes.path("post", &["4"])`. Like Rails'
    /// `UrlGenerationError`, an unknown name or a missing argument is an error.
    pub fn path(&self, name: &str, args: &[String]) -> std::result::Result<String, String> {
        let route = self.routes.iter().find(|r| r.name.as_deref() == Some(name)).ok_or_else(|| format!("undefined route helper `{name}_path`"))?;
        route.generate(args).map_err(|e| format!("{e} for `{name}_path`"))
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.routes.iter().filter_map(|r| r.name.as_deref())
    }

    /// The `bin/rails routes` table.
    pub fn table(&self) -> String {
        let rows: Vec<[String; 4]> = self
            .routes
            .iter()
            .map(|r| {
                [
                    r.name.clone().unwrap_or_default(),
                    r.verb.to_string(),
                    format!("{}(.:format)", r.pattern),
                    format!("{}#{}", controller_dir(&r.controller_class), r.action),
                ]
            })
            .collect();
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

#[cfg(test)]
mod tests {
    use super::*;

    struct PostsController;
    impl Controller for PostsController {}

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
}
