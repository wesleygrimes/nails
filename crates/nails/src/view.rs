//! `ActionView`: templates live in `app/views/**/*.html.jinja`, render inside
//! `layouts/application.html.jinja` via `{{ yield }}`, and get Rails' core
//! helpers (`link_to`, `button_to`, `form_with`, route `*_path` helpers ...).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

use minijinja::value::ValueKind;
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

/// Serializes a template value for JSON views, dropping the hidden
/// `__nails_*` fields models carry for view helpers and keeping key order.
struct PublicJson<'a>(&'a Value);

impl serde::Serialize for PublicJson<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::{Error, SerializeMap, SerializeSeq};
        match self.0.kind() {
            ValueKind::Map => {
                let mut map = serializer.serialize_map(None)?;
                for key in self.0.try_iter().map_err(S::Error::custom)? {
                    if key.as_str().is_some_and(|k| k.starts_with("__nails_")) {
                        continue;
                    }
                    map.serialize_entry(&key, &PublicJson(&self.0.get_item(&key).map_err(S::Error::custom)?))?;
                }
                map.end()
            }
            ValueKind::Seq => {
                let mut seq = serializer.serialize_seq(self.0.len())?;
                for item in self.0.try_iter().map_err(S::Error::custom)? {
                    seq.serialize_element(&PublicJson(&item))?;
                }
                seq.end()
            }
            _ => self.0.serialize(serializer),
        }
    }
}

/// Rails' `sanitized_value`: the radio button id suffix for a value.
fn sanitized_value(v: &str) -> String {
    v.chars()
        .filter_map(|c| match c {
            '.' => Some('_'),
            c if c.is_whitespace() => Some('_'),
            c if c.is_alphanumeric() || c == '_' || c == '-' => Some(c),
            _ => None,
        })
        .collect::<String>()
        .to_lowercase()
}

/// `#rrggbb` lowercased, or black like Rails' `color_field`.
fn color_value(v: &str) -> String {
    let hex = v.char_indices().find_map(|(i, c)| {
        let candidate = v.get(i..i + 7)?;
        (c == '#' && candidate[1..].chars().all(|c| c.is_ascii_hexdigit())).then_some(candidate)
    });
    hex.unwrap_or("#000000").to_lowercase()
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
        let json = serde_json::to_string(&PublicJson(value))
            .map_err(|e| TemplateError::new(ErrorKind::BadSerialization, "unable to format to JSON").with_source(e))?;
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
        let form_method = if method == "get" { "get" } else { "post" };
        let override_field = if method == "post" || method == "get" { String::new() } else { hidden("_method", &method) };
        let token = if method == "get" { String::new() } else { hidden("authenticity_token", &ViewRequest::from_state(state)?.token) };
        let confirm = confirm.map_or_default(|c| format!(" data-turbo-confirm=\"{}\"", h(&c)));
        Ok(safe(format!(
            "<form class=\"button_to\" method=\"{form_method}\" action=\"{}\"{confirm}>{override_field}<button type=\"submit\"{attrs}>{}</button>{token}</form>",
            h_value(&url),
            h_value(&text),
        )))
    });

    // form_with(model=post, scope="post") ... end_form()
    let a = app.clone();
    env.add_function("form_with", move |state: &State, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
        let model: Option<Value> = kwargs.get("model")?;
        let scope: Option<String> = kwargs.get("scope")?;
        let url: Option<Value> = kwargs.get("url")?;
        let method: Option<String> = kwargs.get("method")?;
        let multipart: Option<bool> = kwargs.get("multipart")?;
        let attrs = html_attrs(&kwargs, &["model", "scope", "url", "method", "multipart"])?;
        let model = model.unwrap_or(Value::UNDEFINED);
        let persisted = model.get_attr("id").is_ok_and(|id| id.is_true());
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
        let token = if method == "get" { String::new() } else { hidden("authenticity_token", &request.token) };
        let enctype = if multipart.unwrap_or(false) { "enctype=\"multipart/form-data\" " } else { "" };
        Ok(safe(format!("<form {enctype}action=\"{url}\" accept-charset=\"UTF-8\" method=\"{form_method}\"{attrs}>{override_field}{token}")))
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
        let (input_name, id) = if scope.is_empty() { (name.to_string(), h(name)) } else { (format!("{scope}[{name}]"), h(&format!("{scope}_{name}"))) };
        Ok((input_name, id, value))
    };

    env.add_function("label", move |state: &State, name: String, text: Option<String>, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
        let (_, id, _) = field(state, &name)?;
        let value: Option<String> = kwargs.get("value")?;
        let attrs = html_attrs(&kwargs, &["value"])?;
        let (id, text) = match value {
            Some(v) => (format!("{id}_{}", sanitized_value(&v)), text.unwrap_or_else(|| crate::record::humanize(&v))),
            None => (id, text.unwrap_or_else(|| crate::record::humanize(&name))),
        };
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
        ("search_field", "search"),
        ("time_field", "time"),
        ("color_field", "color"),
    ] {
        env.add_function(helper, move |state: &State, name: String, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
            let (input_name, id, value) = field(state, &name)?;
            let attrs = html_attrs(&kwargs, &[])?;
            let value = if input_type == "color" {
                format!(" value=\"{}\"", color_value(&value.to_string()))
            } else if input_type != "password" && present(&value) {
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

    env.add_function("file_field", move |state: &State, name: String, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
        let (input_name, id, _) = field(state, &name)?;
        let multiple: Option<bool> = kwargs.get("multiple")?;
        let direct_upload: Option<bool> = kwargs.get("direct_upload")?;
        let include_hidden: Option<bool> = kwargs.get("include_hidden")?;
        let mut attrs = html_attrs(&kwargs, &["multiple", "direct_upload", "include_hidden"])?;
        if direct_upload.unwrap_or(false)
            && let Some(url) = crate::storage::direct_uploads_path()
        {
            attrs.push_str(&format!(" data-direct-upload-url=\"{}\"", h(&url)));
        }
        let is_multiple = multiple.unwrap_or(false);
        let (multiple_attr, final_name, hidden_input) = if is_multiple {
            let arr_name = format!("{input_name}[]");
            let emit_hidden =
                include_hidden.unwrap_or_else(|| crate::storage::active_backend().is_some() && crate::storage::multiple_file_field_include_hidden());
            let hidden_html = if emit_hidden { hidden(&arr_name, "") } else { String::new() };
            ("multiple=\"multiple\" ", arr_name, hidden_html)
        } else {
            ("", input_name, String::new())
        };
        Ok(safe(format!("{hidden_input}<input {multiple_attr}type=\"file\" name=\"{}\" id=\"{id}\"{attrs}>", h(&final_name))))
    });

    env.add_function("radio_button", move |state: &State, name: String, tag_value: Value, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
        let (input_name, id, value) = field(state, &name)?;
        let attrs = html_attrs(&kwargs, &[])?;
        let tag_value = tag_value.to_string();
        let checked = if present(&value) && value.to_string() == tag_value { " checked=\"checked\"" } else { "" };
        Ok(safe(format!(
            "<input type=\"radio\" value=\"{}\"{checked} name=\"{}\" id=\"{id}_{}\"{attrs}>",
            h(&tag_value),
            h(&input_name),
            sanitized_value(&tag_value)
        )))
    });

    // Shared by select and collection_select; `choices` are (label, value) pairs.
    let select = move |state: &State, name: &str, choices: Vec<(Value, Value)>, kwargs: &Kwargs| -> std::result::Result<Value, TemplateError> {
        let (input_name, id, value) = field(state, name)?;
        let selected: Option<Value> = kwargs.get("selected")?;
        let include_blank: Option<Value> = kwargs.get("include_blank")?;
        let prompt: Option<Value> = kwargs.get("prompt")?;
        let multiple = kwargs.get::<Option<bool>>("multiple")?.unwrap_or(false);
        let attrs = html_attrs(kwargs, &["selected", "include_blank", "prompt", "multiple"])?;
        let selected = selected.unwrap_or(value);
        let selected: Vec<String> = if selected.kind() == ValueKind::Seq {
            selected.try_iter()?.map(|v| v.to_string()).collect()
        } else if present(&selected) {
            vec![selected.to_string()]
        } else {
            vec![]
        };
        let mut options: Vec<String> = choices
            .iter()
            .map(|(label, value)| {
                let checked = if selected.contains(&value.to_string()) { " selected=\"selected\"" } else { "" };
                format!("<option{checked} value=\"{}\">{}</option>", h_value(value), h_value(label))
            })
            .collect();
        if let Some(blank) = include_blank.filter(Value::is_true) {
            let blank = if blank.kind() == ValueKind::String {
                format!("<option value=\"\">{}</option>", h_value(&blank))
            } else {
                "<option value=\"\" label=\" \"></option>".into()
            };
            options.insert(0, blank);
        }
        if let Some(prompt) = prompt.filter(|p| p.is_true() && selected.iter().all(String::is_empty)) {
            let text = if prompt.kind() == ValueKind::String { h_value(&prompt) } else { "Please select".into() };
            options.insert(0, format!("<option value=\"\">{text}</option>"));
        }
        let (name, hidden_input, multiple) = if multiple {
            let name = h(&format!("{input_name}[]"));
            let hidden_input = format!("<input name=\"{name}\" type=\"hidden\" value=\"\" autocomplete=\"off\">");
            (name, hidden_input, " multiple=\"multiple\"")
        } else {
            (h(&input_name), String::new(), "")
        };
        Ok(safe(format!("{hidden_input}<select{multiple} name=\"{name}\" id=\"{id}\"{attrs}>{}</select>", options.join("\n"))))
    };

    env.add_function("select", move |state: &State, name: String, choices: Value, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
        let choices = choices
            .try_iter()?
            .map(|c| if c.kind() == ValueKind::Seq { Ok((c.get_item(&Value::from(0))?, c.get_item(&Value::from(1))?)) } else { Ok((c.clone(), c)) })
            .collect::<std::result::Result<_, TemplateError>>()?;
        select(state, &name, choices, &kwargs)
    });

    // collection_select(name, collection, value_method, text_method); minijinja
    // functions take at most five arguments, so the methods come in as `Rest`.
    env.add_function(
        "collection_select",
        move |state: &State, name: String, collection: Value, methods: Rest<String>, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
            let [value_method, text_method] = methods.as_slice() else {
                return Err(TemplateError::new(ErrorKind::MissingArgument, "collection_select needs `value_method` and `text_method`"));
            };
            let choices = collection
                .try_iter()?
                .map(|item| Ok((item.get_attr(text_method)?, item.get_attr(value_method)?)))
                .collect::<std::result::Result<_, TemplateError>>()?;
            select(state, &name, choices, &kwargs)
        },
    );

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
                    let verb = if model.get_attr("id").is_ok_and(|v| v.is_true()) { "Update" } else { "Create" };
                    format!("{verb} {}", cruet::to_sentence_case(scope))
                }
                None => "Save changes".into(),
            }
        });
        Ok(safe(format!("<input type=\"submit\" name=\"commit\" value=\"{0}\" data-disable-with=\"{0}\"{attrs}>", h(&text))))
    });

    // dom_id(post) is `post_1`, or `new_post` unsaved; dom_id(post, "edit") is `edit_post_1`.
    env.add_function("dom_id", |record: Value, prefix: Option<String>| -> std::result::Result<Value, TemplateError> {
        let key = record.get_attr("__nails_model")?;
        if !present(&key) {
            return Err(TemplateError::new(ErrorKind::InvalidOperation, "dom_id needs a model"));
        }
        let id = record.get_attr("id")?;
        let id_str = id.is_true().then(|| id.to_string());
        let dom_id = dom_id_str(&key.to_string(), id_str.as_deref(), prefix.as_deref());
        Ok(safe(h(&dom_id)))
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
            None => guard.content_for.get(&name).cloned().map_or(Value::UNDEFINED, safe),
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

    env.add_function("action_cable_meta_tag", || -> std::result::Result<Value, TemplateError> {
        let srv = crate::cable::server();
        let cfg = srv.config();
        let url = cfg.url.as_deref().or(cfg.mount_path.as_deref()).ok_or_else(|| {
            TemplateError::new(ErrorKind::InvalidOperation, "No Action Cable URL configured -- please configure this at Cable::url or Cable::mount_path")
        })?;
        Ok(safe(format!("<meta name=\"action-cable-url\" content=\"{}\">", h(url))))
    });

    let turbo_app = app.clone();
    env.add_function("turbo_stream_from", move |args: Rest<Value>, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
        let mut parts = Vec::with_capacity(args.len());
        for arg in args.iter() {
            if let Ok(id) = arg.get_attr("id")
                && present(&id)
                && let Some(model_name) = arg
                    .get_attr("__nails_model_name")
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_string))
                    .or_else(|| arg.get_attr("__nails_model").ok().and_then(|v| v.as_str().map(cruet::to_pascal_case)))
            {
                parts.push(format!("{model_name}:{id}"));
            } else if present(arg) {
                let s = arg.to_string();
                if !s.is_empty() {
                    parts.push(s);
                }
            }
        }
        if parts.is_empty() {
            return Err(TemplateError::new(ErrorKind::InvalidOperation, "turbo_stream_from requires at least one streamable argument"));
        }
        let stream_name = parts.join(":");
        let channel: Option<String> = kwargs.get("channel")?;
        let channel = channel.unwrap_or_else(|| crate::cable::turbo::TURBO_STREAMS_CHANNEL.to_string());
        let attrs = html_attrs(&kwargs, &["channel"])?;
        let signed = crate::cable::turbo::sign_stream_name_with_key(&stream_name, &turbo_app.turbo_stream_key());
        Ok(safe(format!("<turbo-cable-stream-source channel=\"{}\" signed-stream-name=\"{}\"{attrs}></turbo-cable-stream-source>", h(&channel), h(&signed))))
    });

    for (fn_name, mode, absolute) in [
        ("rails_blob_path", crate::storage::StorageRouteMode::Default, false),
        ("rails_blob_url", crate::storage::StorageRouteMode::Default, true),
        ("rails_representation_path", crate::storage::StorageRouteMode::Default, false),
        ("rails_representation_url", crate::storage::StorageRouteMode::Default, true),
        ("rails_storage_redirect_path", crate::storage::StorageRouteMode::Redirect, false),
        ("rails_storage_redirect_url", crate::storage::StorageRouteMode::Redirect, true),
        ("rails_storage_proxy_path", crate::storage::StorageRouteMode::Proxy, false),
        ("rails_storage_proxy_url", crate::storage::StorageRouteMode::Proxy, true),
    ] {
        env.add_function(fn_name, move |state: &State, source: Value, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
            let disposition: Option<String> = kwargs.get("disposition")?;
            let expires_in: Option<u64> = kwargs.get("expires_in")?;
            let path = crate::storage::resolve_view_path(&source, mode, disposition.as_deref(), expires_in)
                .ok_or_else(|| route_error(format!("{fn_name} expects an Active Storage blob, attachment, variant, or preview")))?
                .map_err(route_error)?;
            let prefix = if absolute { ViewRequest::from_state(state)?.host.clone() } else { String::new() };
            let url = format!("{prefix}{path}");
            Ok(if state.auto_escape() == AutoEscape::Html { safe(h(&url)) } else { Value::from(url) })
        });
    }

    env.add_function("url_for", |state: &State, source: Value, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
        let disposition: Option<String> = kwargs.get("disposition")?;
        let expires_in: Option<u64> = kwargs.get("expires_in")?;
        if let Some(res) = crate::storage::resolve_view_path(&source, crate::storage::StorageRouteMode::Default, disposition.as_deref(), expires_in) {
            let path = res.map_err(route_error)?;
            return Ok(if state.auto_escape() == AutoEscape::Html { safe(h(&path)) } else { Value::from(path) });
        }
        let s = source.to_string();
        Ok(if state.auto_escape() == AutoEscape::Html { safe(h(&s)) } else { Value::from(s) })
    });

    env.add_function("image_tag", |source: Value, kwargs: Kwargs| -> std::result::Result<Value, TemplateError> {
        let attrs = html_attrs(&kwargs, &[])?;
        let src = if let Some(res) = crate::storage::resolve_view_path(&source, crate::storage::StorageRouteMode::Default, None, None) {
            res.map_err(route_error)?
        } else {
            source.to_string()
        };
        Ok(safe(format!("<img src=\"{}\"{attrs}>", h(&src))))
    });

    env.add_filter("truncate", |s: String, length: Option<usize>| -> String {
        let length = length.unwrap_or(30);
        if s.chars().count() <= length { s } else { format!("{}...", s.chars().take(length.saturating_sub(3)).collect::<String>()) }
    });

    env
}

/// Renders an inline `MiniJinja` template string with all Rails view helpers registered.
pub fn render_inline(ctx: &mut Ctx, source: &str, locals: Value) -> Result<String> {
    let token = if ctx.app.api_only { String::new() } else { ctx.csrf_token() };
    let host = ctx.request.base_url();
    let env = environment(&ctx.app);
    let mut vars: BTreeMap<String, Value> = BTreeMap::new();
    vars.insert(VIEW_REQUEST.into(), ViewRequest::value(host, token));
    if let Ok(keys) = locals.try_iter() {
        for key in keys {
            let value = locals.get_item(&key).unwrap_or(Value::UNDEFINED);
            vars.insert(key.to_string(), value);
        }
    }
    Ok(env.render_named_str("inline.html.jinja", source, &vars)?)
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

/// Renders a `MiniJinja` HTML partial without layout (for Turbo Stream broadcasts
/// or programmatic rendering). Accepts `"posts/post"` (resolving to
/// `app/views/posts/_post.html.jinja` if present, else `posts/post.html.jinja`)
/// or an explicit template path.
pub fn render_partial(partial: &str, locals: Value) -> Result<String> {
    let app = crate::app::current().ok_or_else(|| crate::Error::Other("Rendering partials needs a booted Nails application".into()))?.clone();
    let views_root = app.root.join("app/views");
    let template_name = if partial.ends_with(".jinja") {
        partial.to_string()
    } else {
        let underscored = match partial.rsplit_once('/') {
            Some((dir, name)) if !name.starts_with('_') => format!("{dir}/_{name}.{EXTENSION}"),
            Some(_) => format!("{partial}.{EXTENSION}"),
            None if !partial.starts_with('_') => format!("_{partial}.{EXTENSION}"),
            None => format!("{partial}.{EXTENSION}"),
        };
        if views_root.join(&underscored).exists() { underscored } else { format!("{partial}.{EXTENSION}") }
    };
    let host = format!("{}://{}", app.default_protocol, app.default_host);
    let env = environment(&app);
    let mut vars: BTreeMap<String, Value> = BTreeMap::new();
    vars.insert(VIEW_REQUEST.into(), ViewRequest::value(host, String::new()));
    if let Ok(keys) = locals.try_iter() {
        for key in keys {
            vars.insert(key.to_string(), locals.get_item(&key).unwrap_or(Value::UNDEFINED));
        }
    }
    Ok(env.get_template(&template_name)?.render(&vars)?)
}

fn dom_id_str(key: &str, id: Option<&str>, prefix: Option<&str>) -> String {
    match (id, prefix) {
        (Some(id), Some(prefix)) => format!("{prefix}_{key}_{id}"),
        (Some(id), None) => format!("{key}_{id}"),
        (None, prefix) => format!("{}_{key}", prefix.unwrap_or("new")),
    }
}

/// Rails `dom_id(record)`: `"post_1"` for a persisted record, `"new_post"` when unsaved.
/// Matches the `{{ dom_id(record) }}` template helper.
pub fn dom_id<M: crate::Model>(record: &M) -> String {
    let id = (!record.is_new_record()).then(|| record.id().to_string());
    dom_id_str(M::PARAM_KEY, id.as_deref(), None)
}

/// Rails `dom_id(record, prefix)`: `"edit_post_1"` for a persisted record, `"edit_post"` when unsaved.
/// Matches the `{{ dom_id(record, prefix) }}` template helper.
pub fn dom_id_with<M: crate::Model>(record: &M, prefix: &str) -> String {
    let id = (!record.is_new_record()).then(|| record.id().to_string());
    dom_id_str(M::PARAM_KEY, id.as_deref(), Some(prefix))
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
        let _cable_guard = crate::app::tests::CABLE_TEST_LOCK.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let env = build_environment(Arc::new(crate::app::tests::app("test", routes)));
        let x = r#"<script>"'&"#;
        let post = minijinja::context! {
            id => 1, title => x, body => x, status => x, tag_ids => vec![1, 3], __nails_model => "post", __nails_raw => minijinja::context! { views => x }
        };
        let new_post = minijinja::context! { id => (), __nails_model => "post" };
        let authors = vec![minijinja::context! { id => x, name => x }, minijinja::context! { id => 2, name => "b" }];
        let render = |name: &str, source: &str| {
            let ctx = minijinja::context! { __nails_view_request => ViewRequest::value(String::new(), x.into()), x, post, new_post, authors };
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
            (
                "{{ button_to('Search', '/search', method='get') }}",
                "<form class=\"button_to\" method=\"get\" action=\"/search\"><button type=\"submit\">Search</button></form>".to_string(),
            ),
            (
                "{{ form_with(url='/search', method='get') }}{{ text_field('q') }}{{ end_form() }}",
                "<form action=\"/search\" accept-charset=\"UTF-8\" method=\"get\"><input type=\"text\" name=\"q\" id=\"q\"></form>".to_string(),
            ),
            (
                "{{ form_with(url='/posts', scope=x) }}{{ label(x, 'L') }}{{ text_field(x) }}{{ end_form() }}",
                format!(
                    "<form action=\"/posts\" accept-charset=\"UTF-8\" method=\"post\">{token}\
                     <label for=\"{e}_{e}\">L</label><input type=\"text\" name=\"{e}[{e}]\" id=\"{e}_{e}\"></form>"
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
            (
                "{{ form_with(model=post, scope='post', url='/posts', multipart=true) }}{{ end_form() }}",
                format!("<form enctype=\"multipart/form-data\" action=\"/posts\" accept-charset=\"UTF-8\" method=\"post\">{token}</form>"),
            ),
            ("{{ dom_id(post) }} {{ dom_id(post, x) }} {{ dom_id(new_post) }} {{ dom_id(new_post, 'edit') }}", format!("post_1 {e}_post_1 new_post edit_post")),
            ("{{ simple_format(x ~ '\\n' ~ x) }}", format!("<p>{e}<br>\n{e}</p>")),
            ("{{ x | truncate(5) }}", "&lt;s...".to_string()),
        ] {
            assert_eq!(render("t.html.jinja", source), expected, "{source}");
        }
        for (fields, expected) in [
            (
                "{{ select('status', [[x, x], 'a'], include_blank=true) }}",
                format!(
                    "<select name=\"post[status]\" id=\"post_status\"><option value=\"\" label=\" \"></option>\n\
                     <option selected=\"selected\" value=\"{e}\">{e}</option>\n<option value=\"a\">a</option></select>"
                ),
            ),
            (
                "{{ select('tag_ids', [[x, 1], ['b', 2], ['c', 3]], multiple=true) }}",
                format!(
                    "<input name=\"post[tag_ids][]\" type=\"hidden\" value=\"\" autocomplete=\"off\"><select multiple=\"multiple\" name=\"post[tag_ids][]\" id=\"post_tag_ids\">\
                     <option selected=\"selected\" value=\"1\">{e}</option>\n<option value=\"2\">b</option>\n<option selected=\"selected\" value=\"3\">c</option></select>"
                ),
            ),
            (
                "{{ collection_select('author_id', authors, 'id', 'name', prompt=x) }}",
                format!(
                    "<select name=\"post[author_id]\" id=\"post_author_id\"><option value=\"\">{e}</option>\n\
                     <option value=\"{e}\">{e}</option>\n<option value=\"2\">b</option></select>"
                ),
            ),
            (
                "{{ radio_button('status', x) }}{{ label('status', value='in review') }}",
                format!(
                    "<input type=\"radio\" value=\"{e}\" checked=\"checked\" name=\"post[status]\" id=\"post_status_script\">\
                     <label for=\"post_status_in_review\">In review</label>"
                ),
            ),
            ("{{ time_field('title') }}", format!("<input type=\"time\" value=\"{e}\" name=\"post[title]\" id=\"post_title\">")),
            ("{{ search_field('title') }}", format!("<input type=\"search\" value=\"{e}\" name=\"post[title]\" id=\"post_title\">")),
            ("{{ color_field('title') }}", "<input type=\"color\" value=\"#000000\" name=\"post[title]\" id=\"post_title\">".to_string()),
            ("{{ file_field('photos', multiple=true) }}", "<input multiple=\"multiple\" type=\"file\" name=\"post[photos][]\" id=\"post_photos\">".to_string()),
        ] {
            let source = format!("{{{{ form_with(model=post, scope='post', url='/posts') }}}}{fields}{{{{ end_form() }}}}");
            let form = format!("<form action=\"/posts\" accept-charset=\"UTF-8\" method=\"post\">{token}{expected}</form>");
            assert_eq!(render("t.html.jinja", &source), form, "{fields}");
        }
        assert_eq!(render("t.html.jinja", "{{ action_cable_meta_tag() }}"), "<meta name=\"action-cable-url\" content=\"/cable\">");
        let turbo_tag = render("t.html.jinja", "{{ turbo_stream_from(post, 'comments') }}");
        assert!(turbo_tag.starts_with("<turbo-cable-stream-source channel=\"Turbo::StreamsChannel\" signed-stream-name=\""));
        assert!(turbo_tag.ends_with("\"></turbo-cable-stream-source>"));
        let signed = turbo_tag.split("signed-stream-name=\"").nth(1).unwrap().split('"').next().unwrap();
        let app_for_verify = crate::app::tests::app("test", Routes::new());
        assert_eq!(crate::cable::turbo::verify_stream_name_with_key(signed, &app_for_verify.turbo_stream_key()).as_deref(), Some("Post:1:comments"));
        let api_key = minijinja::context! { id => 9, __nails_model => "api_key", __nails_model_name => "APIKey" };
        let env2 = build_environment(Arc::new(crate::app::tests::app("test", Routes::new())));
        let acronym_tag = env2.render_named_str("t.html.jinja", "{{ turbo_stream_from(api_key) }}", minijinja::context! { api_key }).unwrap();
        let acronym_signed = acronym_tag.split("signed-stream-name=\"").nth(1).unwrap().split('"').next().unwrap();
        assert_eq!(crate::cable::turbo::verify_stream_name_with_key(acronym_signed, &app_for_verify.turbo_stream_key()).as_deref(), Some("APIKey:9"));
        assert_eq!(render("t.json.jinja", "{{ x }} {{ post_url(1) }}"), r#""\u003cscript\u003e\"'\u0026" "/posts/1""#);
        assert_eq!(render("t.text.jinja", "{{ x }}"), x);
        assert_eq!(
            render("t.json.jinja", "{{ [new_post, post] }}"),
            r#"[{"id":null},{"id":1,"title":"\u003cscript\u003e\"'\u0026","body":"\u003cscript\u003e\"'\u0026","status":"\u003cscript\u003e\"'\u0026","tag_ids":[1,3]}]"#
        );
    }

    #[test]
    fn datetime_local_value_keeps_seconds_only_when_set() {
        assert_eq!(datetime_local_value("2026-12-01 20:59:00"), "2026-12-01 20:59");
        assert_eq!(datetime_local_value("2026-12-01 20:59:24.029562"), "2026-12-01 20:59:24");
    }

    #[test]
    fn color_value_keeps_hex_colors_only() {
        assert_eq!(color_value("#ABCdef"), "#abcdef");
        assert_eq!(color_value("red"), "#000000");
    }
}
