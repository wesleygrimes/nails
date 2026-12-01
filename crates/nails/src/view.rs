//! ActionView: templates live in `app/views/**/*.html.jinja`, render inside
//! `layouts/application.html.jinja` via `{{ yield }}`, and get Rails' core
//! helpers (`link_to`, `button_to`, `form_with`, route `*_path` helpers ...).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

use minijinja::value::{Kwargs, Object, Rest};
use minijinja::{AutoEscape, Environment, Error as TemplateError, ErrorKind, State, Value};

use crate::app::AppState;
use crate::controller::Ctx;
use crate::error::Result;

pub const EXTENSION: &str = "html.jinja";

/// HTML-escapes a string (`ERB::Util.html_escape`).
pub fn h(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

/// Escapes a template value unless it is already marked safe.
fn h_value(v: &Value) -> String {
    if v.is_safe() { v.to_string() } else { h(&v.to_string()) }
}

fn safe(s: String) -> Value {
    Value::from_safe_string(s)
}

fn present(v: &Value) -> bool {
    !(v.is_undefined() || v.is_none())
}

/// Whole-minute times drop `:00` so the browser shows its usual minute
/// picker; other seconds stay so saving the form doesn't lose them.
fn datetime_local_value(v: &str) -> &str {
    let v = v.get(..19).unwrap_or(v);
    v.strip_suffix(":00").unwrap_or(v)
}

#[derive(Debug, Default)]
struct ViewState {
    content_for: BTreeMap<String, String>,
    form: Option<(String, Value)>,
}

/// The request-specific data helpers need. It travels in the render context
/// under [`VIEW_REQUEST`] so one compiled environment can serve every request.
#[derive(Debug)]
struct ViewRequest {
    host: String,
    token: String,
    state: Mutex<ViewState>,
}

impl Object for ViewRequest {}

const VIEW_REQUEST: &str = "__nails_view_request";

impl ViewRequest {
    fn value(host: String, token: String) -> Value {
        Value::from_object(Self { host, token, state: Mutex::default() })
    }

    fn from_state(state: &State) -> std::result::Result<Arc<Self>, TemplateError> {
        state
            .lookup(VIEW_REQUEST)
            .and_then(|v| v.downcast_object::<Self>())
            .ok_or_else(|| TemplateError::new(ErrorKind::InvalidOperation, "view helper used outside a Nails render"))
    }
}

/// Renders `key="value"` pairs for every remaining keyword argument;
/// `data_turbo_confirm` becomes `data-turbo-confirm`.
fn html_attrs(kwargs: &Kwargs, skip: &[&str]) -> std::result::Result<String, TemplateError> {
    let mut out = String::new();
    for key in kwargs.args() {
        if skip.contains(&key) {
            continue;
        }
        let v: Value = kwargs.get(key)?;
        let name = key.replace('_', "-");
        if v.is_undefined() || v.is_none() || v == Value::from(false) {
            continue;
        }
        if v == Value::from(true) {
            out.push_str(&format!(" {name}"));
        } else {
            out.push_str(&format!(" {name}=\"{}\"", h_value(&v)));
        }
    }
    Ok(out)
}

fn hidden(name: &str, value: &str) -> String {
    format!("<input type=\"hidden\" name=\"{}\" value=\"{}\" autocomplete=\"off\">", h(name), h(value))
}

fn arg_to_param(v: &Value) -> String {
    match v.get_attr("id") {
        Ok(id) if present(&id) => id.to_string(),
        _ => v.to_string(),
    }
}

fn route_error(message: String) -> TemplateError {
    TemplateError::new(ErrorKind::InvalidOperation, message)
}

/// The template environment. Outside development it is built once, so
/// templates are read and compiled on first use and then reused.
fn environment(app: &Arc<AppState>) -> Arc<Environment<'static>> {
    static CACHED: OnceLock<Arc<Environment<'static>>> = OnceLock::new();
    if app.env == "development" {
        return Arc::new(build_environment(app.clone()));
    }
    CACHED.get_or_init(|| Arc::new(build_environment(app.clone()))).clone()
}

fn build_environment(app: Arc<AppState>) -> Environment<'static> {
    let mut env = Environment::new();
    env.set_loader(minijinja::path_loader(app.root.join("app/views")));
    // JSON templates (the jbuilder equivalent) JSON-encode every `{{ value }}`.
    // Plain-text mail templates are not escaped at all.
    env.set_auto_escape_callback(|name| {
        if name.ends_with(".json.jinja") {
            AutoEscape::Json
        } else if name.ends_with(".text.jinja") {
            AutoEscape::None
        } else {
            AutoEscape::Html
        }
    });
    // Like Rails' `escape_html_entities_in_json`, so JSON is safe inside `<script>`.
    env.set_formatter(|out, state, value| {
        if state.auto_escape() != AutoEscape::Json || value.is_safe() {
            return minijinja::escape_formatter(out, state, value);
        }
        let json = serde_json::to_string(value).map_err(|e| TemplateError::new(ErrorKind::BadSerialization, "unable to format to JSON").with_source(e))?;
        let json = json.replace('<', "\\u003c").replace('>', "\\u003e").replace('&', "\\u0026");
        out.write_str(&json).map_err(TemplateError::from)
    });
    env.set_keep_trailing_newline(true);

    // Route helpers: posts_path(), post_path(post), post_url(post, format="json") ...
    for name in app.routes.names().map(str::to_string).collect::<Vec<_>>() {
        for (suffix, absolute) in [("path", false), ("url", true)] {
            let app = app.clone();
            let route = name.clone();
            env.add_function(
                format!("{name}_{suffix}"),
                move |state: &State, args: Rest<Value>, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
                    let format: Option<String> = kwargs.get("format")?;
                    let args: Vec<String> = args.iter().map(arg_to_param).collect();
                    let path = app.routes.path(&route, &args).map_err(route_error)?;
                    let prefix = if absolute { ViewRequest::from_state(state)?.host.clone() } else { String::new() };
                    let url = match format {
                        Some(f) => format!("{prefix}{path}.{f}"),
                        None => format!("{prefix}{path}"),
                    };
                    // minijinja's HTML escaping turns `/` into `&#x2f;`; `h` leaves it readable.
                    Ok(if state.auto_escape() == AutoEscape::Html { safe(h(&url)) } else { Value::from(url) })
                },
            );
        }
    }

    env.add_function("link_to", |text: Value, url: Value, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
        let attrs = html_attrs(&kwargs, &[])?;
        Ok(safe(format!("<a href=\"{}\"{attrs}>{}</a>", h_value(&url), h_value(&text))))
    });

    env.add_function("button_to", |state: &State, text: Value, url: Value, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
        let method: Option<String> = kwargs.get("method")?;
        let confirm: Option<String> = kwargs.get("confirm")?;
        let attrs = html_attrs(&kwargs, &["method", "confirm"])?;
        let method = method.unwrap_or_else(|| "post".into()).to_lowercase();
        let override_field = if method == "post" { String::new() } else { hidden("_method", &method) };
        let confirm = confirm.map(|c| format!(" data-turbo-confirm=\"{}\"", h(&c))).unwrap_or_default();
        Ok(safe(format!(
            "<form class=\"button_to\" method=\"post\" action=\"{}\"{confirm}>{override_field}<button type=\"submit\"{attrs}>{}</button>{}</form>",
            h_value(&url),
            h_value(&text),
            hidden("authenticity_token", &ViewRequest::from_state(state)?.token)
        )))
    });

    // form_with(model=post, scope="post") ... end_form()
    let a = app.clone();
    env.add_function("form_with", move |state: &State, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
        let model: Option<Value> = kwargs.get("model")?;
        let scope: Option<String> = kwargs.get("scope")?;
        let url: Option<Value> = kwargs.get("url")?;
        let method: Option<String> = kwargs.get("method")?;
        let attrs = html_attrs(&kwargs, &["model", "scope", "url", "method"])?;
        let model = model.unwrap_or(Value::UNDEFINED);
        let persisted = model.get_attr("id").map(|id| id.is_true()).unwrap_or(false);
        let (url, method) = match (url, &scope) {
            (Some(u), _) => (h_value(&u), method.unwrap_or_else(|| "post".into())),
            (None, Some(scope)) if persisted => {
                (h(&a.routes.path(scope, &[arg_to_param(&model)]).map_err(route_error)?), method.unwrap_or_else(|| "patch".into()))
            }
            (None, Some(scope)) => (h(&a.routes.path(&cruet::to_plural(scope), &[]).map_err(route_error)?), method.unwrap_or_else(|| "post".into())),
            (None, None) => return Err(TemplateError::new(ErrorKind::MissingArgument, "form_with needs `url` or `scope`")),
        };
        let request = ViewRequest::from_state(state)?;
        request.state.lock().unwrap().form = Some((scope.unwrap_or_default(), model));
        let method = method.to_lowercase();
        let override_field = if method == "post" || method == "get" { String::new() } else { hidden("_method", &method) };
        let form_method = if method == "get" { "get" } else { "post" };
        Ok(safe(format!(
            "<form action=\"{url}\" accept-charset=\"UTF-8\" method=\"{form_method}\"{attrs}>{override_field}{}",
            hidden("authenticity_token", &request.token)
        )))
    });

    env.add_function("end_form", |state: &State| -> std::result::Result<Value, TemplateError> {
        ViewRequest::from_state(state)?.state.lock().unwrap().form = None;
        Ok(safe("</form>".into()))
    });

    // Field helpers read the scope and model set by form_with.
    let field = |state: &State, name: &str| -> std::result::Result<(String, String, Value), TemplateError> {
        let request = ViewRequest::from_state(state)?;
        let guard = request.state.lock().unwrap();
        let (scope, model) = guard.form.clone().ok_or_else(|| TemplateError::new(ErrorKind::InvalidOperation, "form field helper used outside form_with"))?;
        let raw = model.get_attr("__nails_raw").and_then(|raw| raw.get_attr(name)).unwrap_or(Value::UNDEFINED);
        let value = if raw.is_undefined() { model.get_attr(name).unwrap_or(Value::UNDEFINED) } else { raw };
        let (input_name, id) = if scope.is_empty() { (name.to_string(), name.to_string()) } else { (format!("{scope}[{name}]"), format!("{scope}_{name}")) };
        Ok((input_name, id, value))
    };

    env.add_function("label", move |state: &State, name: String, text: Option<String>, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
        let (_, id, _) = field(state, &name)?;
        let attrs = html_attrs(&kwargs, &[])?;
        let text = text.unwrap_or_else(|| crate::record::humanize(&name));
        Ok(safe(format!("<label for=\"{id}\"{attrs}>{}</label>", h(&text))))
    });

    for (helper, input_type) in [
        ("text_field", "text"),
        ("email_field", "email"),
        ("password_field", "password"),
        ("number_field", "number"),
        ("date_field", "date"),
        ("datetime_field", "datetime-local"),
        ("hidden_field", "hidden"),
        ("url_field", "url"),
        ("telephone_field", "tel"),
    ] {
        env.add_function(helper, move |state: &State, name: String, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
            let (input_name, id, value) = field(state, &name)?;
            let attrs = html_attrs(&kwargs, &[])?;
            let value = if input_type != "password" && present(&value) {
                let v = value.to_string();
                let v = if input_type == "datetime-local" { datetime_local_value(&v) } else { &v };
                format!(" value=\"{}\"", h(v))
            } else {
                String::new()
            };
            Ok(safe(format!("<input type=\"{input_type}\"{value} name=\"{}\" id=\"{id}\"{attrs}>", h(&input_name))))
        });
    }

    env.add_function("text_area", move |state: &State, name: String, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
        let (input_name, id, value) = field(state, &name)?;
        let attrs = html_attrs(&kwargs, &[])?;
        let value = if present(&value) { h(&value.to_string()) } else { String::new() };
        Ok(safe(format!("<textarea name=\"{}\" id=\"{id}\"{attrs}>\n{value}</textarea>", h(&input_name))))
    });

    env.add_function("check_box", move |state: &State, name: String, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
        let (input_name, id, value) = field(state, &name)?;
        let attrs = html_attrs(&kwargs, &[])?;
        let checked = if value.is_true() { " checked" } else { "" };
        Ok(safe(format!(
            "<input name=\"{0}\" type=\"hidden\" value=\"0\" autocomplete=\"off\"><input type=\"checkbox\" value=\"1\"{checked} name=\"{0}\" id=\"{id}\"{attrs}>",
            h(&input_name)
        )))
    });

    env.add_function("submit", |state: &State, text: Option<String>, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
        let attrs = html_attrs(&kwargs, &[])?;
        let request = ViewRequest::from_state(state)?;
        let text = text.unwrap_or_else(|| {
            let guard = request.state.lock().unwrap();
            match &guard.form {
                Some((scope, model)) => {
                    let verb = if model.get_attr("id").map(|v| v.is_true()).unwrap_or(false) { "Update" } else { "Create" };
                    format!("{verb} {}", cruet::to_sentence_case(scope))
                }
                None => "Save changes".into(),
            }
        });
        Ok(safe(format!("<input type=\"submit\" name=\"commit\" value=\"{0}\" data-disable-with=\"{0}\"{attrs}>", h(&text))))
    });

    env.add_function("csrf_meta_tags", |state: &State| -> std::result::Result<Value, TemplateError> {
        let token = &ViewRequest::from_state(state)?.token;
        Ok(safe(format!("<meta name=\"csrf-param\" content=\"authenticity_token\">\n    <meta name=\"csrf-token\" content=\"{}\">", h(token))))
    });

    // content_for("title", "Posts") stores; content_for("title") reads.
    env.add_function("content_for", |state: &State, name: String, value: Option<Value>| -> std::result::Result<Value, TemplateError> {
        let request = ViewRequest::from_state(state)?;
        let mut guard = request.state.lock().unwrap();
        Ok(match value {
            Some(v) => {
                guard.content_for.entry(name).or_default().push_str(&h_value(&v));
                Value::from("")
            }
            None => guard.content_for.get(&name).cloned().map(safe).unwrap_or(Value::UNDEFINED),
        })
    });

    env.add_function("pluralize", |count: i64, singular: String, plural: Option<String>| -> String {
        let word = if count == 1 { singular } else { plural.unwrap_or_else(|| cruet::to_plural(&singular)) };
        format!("{count} {word}")
    });

    env.add_function("simple_format", |text: String| -> Value {
        let paragraphs: Vec<String> = text.split("\n\n").map(|p| format!("<p>{}</p>", h(p).replace('\n', "<br>\n"))).collect();
        safe(paragraphs.join("\n\n"))
    });

    env.add_filter("truncate", |s: String, length: Option<usize>| -> String {
        let length = length.unwrap_or(30);
        if s.chars().count() <= length { s } else { format!("{}...", s.chars().take(length.saturating_sub(3)).collect::<String>()) }
    });

    env
}

/// Renders a template inside the application layout.
pub(crate) fn render_page(ctx: &mut Ctx, template: &str, locals: Value) -> Result<String> {
    let token = if ctx.app.api_only { String::new() } else { ctx.csrf_token() };
    let host = ctx.request.base_url();
    let env = environment(&ctx.app);

    let mut vars: BTreeMap<String, Value> = BTreeMap::new();
    vars.insert(VIEW_REQUEST.into(), ViewRequest::value(host, token));
    vars.insert("flash".into(), Value::from_serialize(&ctx.flash_now));
    for key in ["notice", "alert"] {
        if let Some(message) = ctx.flash_now.get(key) {
            vars.insert(key.into(), Value::from(message.clone()));
        }
    }
    vars.insert("params".into(), Value::from_serialize(&ctx.params));
    vars.insert("controller_name".into(), Value::from(ctx.controller_name.clone()));
    vars.insert("action_name".into(), Value::from(ctx.action_name.clone()));
    if let Ok(keys) = locals.try_iter() {
        for key in keys {
            let value = locals.get_item(&key).unwrap_or(Value::UNDEFINED);
            vars.insert(key.to_string(), value);
        }
    }

    let format = ctx.format.clone();
    let body = env.get_template(&format!("{template}.{format}.jinja"))?.render(&vars)?;
    let layout = format!("layouts/application.{EXTENSION}");
    if format == "html" && ctx.app.root.join("app/views").join(&layout).exists() {
        vars.insert("yield".into(), safe(body));
        Ok(env.get_template(&layout)?.render(&vars)?)
    } else {
        Ok(body)
    }
}

/// Renders `app/views/{template}.{format}.jinja` for a mailer, inside
/// `layouts/mailer.{format}.jinja` when present. None if the template is missing.
pub(crate) fn render_mail(template: &str, format: &str, locals: &Value) -> Result<Option<String>> {
    let app = crate::app::current().ok_or_else(|| crate::Error::Other("Mailers need a booted Nails application".into()))?.clone();
    let name = format!("{template}.{format}.jinja");
    if !app.root.join("app/views").join(&name).exists() {
        return Ok(None);
    }
    let host = format!("{}://{}", app.default_protocol, app.default_host);
    let env = environment(&app);
    let mut vars: BTreeMap<String, Value> = BTreeMap::new();
    vars.insert(VIEW_REQUEST.into(), ViewRequest::value(host, String::new()));
    if let Ok(keys) = locals.try_iter() {
        for key in keys {
            vars.insert(key.to_string(), locals.get_item(&key).unwrap_or(Value::UNDEFINED));
        }
    }
    let body = env.get_template(&name)?.render(&vars)?;
    let layout = format!("layouts/mailer.{format}.jinja");
    if app.root.join("app/views").join(&layout).exists() {
        vars.insert("yield".into(), if format == "html" { safe(body) } else { Value::from(body) });
        Ok(Some(env.get_template(&layout)?.render(&vars)?))
    } else {
        Ok(Some(body))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::controller::Controller;
    use crate::routing::Routes;

    struct PostsController;
    impl Controller for PostsController {}

    #[test]
    fn helpers_escape_hostile_input() {
        let mut routes = Routes::new();
        routes.resources::<PostsController>("posts");
        let env = build_environment(Arc::new(crate::app::tests::app("test", routes)));
        let x = r#"<script>"'&"#;
        let post = minijinja::context! { id => 1, title => x, body => x, __nails_raw => minijinja::context! { views => x } };
        let render = |name: &str, source: &str| {
            let ctx = minijinja::context! { __nails_view_request => ViewRequest::value(String::new(), x.into()), x, post };
            env.render_named_str(name, source, ctx).unwrap()
        };
        let e = "&lt;script&gt;&quot;&#39;&amp;";
        let token = format!("<input type=\"hidden\" name=\"authenticity_token\" value=\"{e}\" autocomplete=\"off\">");
        for (source, expected) in [
            ("{{ x }}", "&lt;script&gt;&quot;&#x27;&amp;".to_string()),
            ("{{ link_to(x, x) }}", format!("<a href=\"{e}\">{e}</a>")),
            ("{{ post_path(x) }}", "/posts/%3Cscript%3E%22&#39;&amp;".to_string()),
            ("{{ link_to(x, post_path(x)) }}", format!("<a href=\"/posts/%3Cscript%3E%22&#39;&amp;\">{e}</a>")),
            (
                "{{ button_to(x, x, confirm=x) }}",
                format!(
                    "<form class=\"button_to\" method=\"post\" action=\"{e}\" data-turbo-confirm=\"{e}\"><button type=\"submit\">{e}</button>{token}</form>"
                ),
            ),
            ("{{ content_for('t', x) }}{{ content_for('t') }}", e.to_string()),
            (
                "{{ form_with(model=post, scope='post', url='/posts') }}{{ text_field('title') }}{{ text_area('body') }}{{ hidden_field('views') }}{{ label('title', x) }}{{ submit(x) }}{{ end_form() }}",
                format!(
                    "<form action=\"/posts\" accept-charset=\"UTF-8\" method=\"post\">{token}<input type=\"text\" value=\"{e}\" name=\"post[title]\" id=\"post_title\">\
                     <textarea name=\"post[body]\" id=\"post_body\">\n{e}</textarea><input type=\"hidden\" value=\"{e}\" name=\"post[views]\" id=\"post_views\">\
                     <label for=\"post_title\">{e}</label><input type=\"submit\" name=\"commit\" value=\"{e}\" data-disable-with=\"{e}\"></form>"
                ),
            ),
            ("{{ simple_format(x ~ '\\n' ~ x) }}", format!("<p>{e}<br>\n{e}</p>")),
            ("{{ x | truncate(5) }}", "&lt;s...".to_string()),
        ] {
            assert_eq!(render("t.html.jinja", source), expected, "{source}");
        }
        assert_eq!(render("t.json.jinja", "{{ x }} {{ post_url(1) }}"), r#""\u003cscript\u003e\"'\u0026" "/posts/1""#);
        assert_eq!(render("t.text.jinja", "{{ x }}"), x);
    }

    #[test]
    fn datetime_local_value_keeps_seconds_only_when_set() {
        assert_eq!(datetime_local_value("2026-12-01 20:59:00"), "2026-12-01 20:59");
        assert_eq!(datetime_local_value("2026-12-01 20:59:24.029562"), "2026-12-01 20:59:24");
    }
}
