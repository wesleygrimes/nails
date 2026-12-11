//! `ActionController::Parameters`: a flat view of query, form and path params
//! with Rails-style nesting (`post[title]`), `require` and `permit`.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use crate::{Date, DateTime};
use rust_decimal::Decimal;
use serde::Serialize;

use crate::error::{Error, Result};

#[derive(Clone, Debug, Default, Serialize)]
#[serde(transparent)]
pub struct Params {
    map: BTreeMap<String, Value>,
}

/// Keys ending in `[]` (`tag_ids[]`) collect every value; others keep the last.
#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
enum Value {
    One(String),
    Many(Vec<String>),
}

impl Value {
    fn values(&self) -> &[String] {
        match self {
            Value::One(v) => std::slice::from_ref(v),
            Value::Many(v) => v,
        }
    }
}

impl Params {
    pub fn new() -> Self {
        Self::default()
    }

    /// Builds params from pairs: `Params::from_pairs(&[("title", "Hello")])`.
    pub fn from_pairs(pairs: &[(&str, &str)]) -> Self {
        let mut p = Self::new();
        for (k, v) in pairs {
            p.insert(*k, *v);
        }
        p
    }

    /// Sets `key`, or appends to it when the key ends in `[]`.
    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<String>) {
        let (key, value) = (key.into(), value.into());
        if !key.ends_with("[]") {
            self.map.insert(key, Value::One(value));
            return;
        }
        match self.map.entry(key).or_insert_with(|| Value::Many(vec![])) {
            Value::Many(values) => values.push(value),
            one @ Value::One(_) => *one = Value::Many(vec![value]),
        }
    }

    /// The value of `key`; for an array, its last element.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.map.get(key).and_then(|v| v.values().last()).map(String::as_str)
    }

    /// Every value of an array param: `get_all("tag_ids")` reads `tag_ids[]`,
    /// falling back to a scalar `tag_ids`.
    pub fn get_all(&self, key: &str) -> Vec<&str> {
        let name = key.strip_suffix("[]").unwrap_or(key);
        let value = self.map.get(&format!("{name}[]")).or_else(|| self.map.get(name));
        value.map_or_default(|v| v.values().iter().map(String::as_str).collect())
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.map.contains_key(key)
    }

    /// Every `(key, value)` pair; an array key repeats once per element.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.map.iter().flat_map(|(k, v)| v.values().iter().map(move |v| (k.as_str(), v.as_str())))
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// `params[:id]`, parsed as an integer primary key.
    pub fn id(&self) -> Result<i64> {
        let raw = self.get("id").ok_or_else(|| Error::ParameterMissing("param is missing or the value is empty: id".into()))?;
        raw.parse().map_err(|_| Error::RecordNotFound(format!("Couldn't find record with 'id'={raw}")))
    }

    /// `params.require(:post)`: the nested `post[...]` keys, or 400 if absent.
    pub fn require(&self, key: &str) -> Result<Params> {
        let prefix = format!("{key}[");
        let mut nested = Params::new();
        for (k, v) in &self.map {
            if let Some(rest) = k.strip_prefix(&prefix) {
                // post[title] -> title, post[tags][] -> tags[]
                let (head, tail) = rest.split_once(']').unwrap_or((rest, ""));
                nested.map.insert(format!("{head}{tail}"), v.clone());
            }
        }
        if nested.is_empty() {
            return Err(Error::ParameterMissing(format!("param is missing or the value is empty: {key}")));
        }
        Ok(nested)
    }

    /// `.permit(:title, tag_ids: [])` is `.permit(&["title", "tag_ids[]"])`:
    /// drop everything not explicitly allowed.
    pub fn permit(&self, keys: &[&str]) -> Params {
        let unpermitted: Vec<String> =
            self.map.keys().filter(|k| !keys.contains(&k.as_str())).map(|k| format!(":{}", k.strip_suffix("[]").unwrap_or(k))).collect();
        if !unpermitted.is_empty() {
            let noun = if unpermitted.len() == 1 { "parameter" } else { "parameters" };
            crate::log(format!("Unpermitted {noun}: {}", unpermitted.join(", ")));
        }
        let map = self.map.iter().filter(|(k, _)| keys.contains(&k.as_str())).map(|(k, v)| (k.clone(), v.clone())).collect();
        Params { map }
    }

    /// Rails 8 `params.expect(post: [:title, tag_ids: []])` is
    /// `params.expect("post", &["title", "tag_ids[]"])`: require + permit in one step.
    pub fn expect(&self, key: &str, fields: &[&str]) -> Result<Params> {
        Ok(self.require(key)?.permit(fields))
    }

    /// The query-string/form parser behind `request.params`.
    pub fn parse_urlencoded(&mut self, input: &[u8]) {
        for (k, v) in form_urlencoded::parse(input) {
            self.insert(k, v);
        }
    }

    /// Rails-style inspect output for the request log, with secrets filtered
    /// and `post[title]` keys nested: `{"post" => {"title" => "Hi", "tag_ids" => ["1"]}}`.
    pub fn inspect(&self) -> String {
        fn shown(k: &str, v: &Value) -> String {
            let one = |v: &String| if is_filtered(k) { "\"[FILTERED]\"".into() } else { format!("{v:?}") };
            match v {
                Value::One(v) => one(v),
                Value::Many(vs) => format!("[{}]", vs.iter().map(one).collect::<Vec<_>>().join(", ")),
            }
        }
        #[derive(Default)]
        struct Hash {
            leaves: Vec<String>,
            nested: BTreeMap<String, Hash>,
        }
        fn render(hash: Hash) -> String {
            let nested = hash.nested.into_iter().map(|(k, h)| format!("{k:?} => {}", render(h)));
            format!("{{{}}}", hash.leaves.into_iter().chain(nested).collect::<Vec<_>>().join(", "))
        }
        let mut root = Hash::default();
        for (k, v) in self.map.iter().filter(|(k, _)| k.as_str() != "authenticity_token" && k.as_str() != "_method") {
            let k = k.strip_suffix("[]").unwrap_or(k);
            let mut path: Vec<&str> = k.split('[').map(|s| s.trim_end_matches(']')).collect();
            let leaf = path.pop().unwrap_or_default();
            let hash = path.into_iter().fold(&mut root, |h, seg| h.nested.entry(seg.to_string()).or_default());
            hash.leaves.push(format!("{leaf:?} => {}", shown(leaf, v)));
        }
        render(root)
    }

    /// Rails' `ParamsWrapper`: copies the JSON body's top-level `keys` under
    /// `wrapper`, so `{"title": ..}` also arrives as `post[title]`.
    pub(crate) fn wrap(&mut self, wrapper: &str, keys: &[String]) {
        let wrapped: Vec<(String, Value)> = self
            .map
            .iter()
            .filter(|(k, _)| keys.iter().any(|j| *k == j || k.starts_with(&format!("{j}["))))
            .map(|(k, v)| {
                let (head, tail) = k.split_once('[').map(|(h, t)| (h, format!("[{t}"))).unwrap_or((k, String::new()));
                (format!("{wrapper}[{head}]{tail}"), v.clone())
            })
            .collect();
        self.map.extend(wrapped);
    }

    /// An array param with no values, from an empty JSON array.
    pub(crate) fn insert_empty_array(&mut self, key: String) {
        self.map.entry(key).or_insert_with(|| Value::Many(vec![]));
    }
}

/// Rails' generated `filter_parameters`: partial, case-insensitive name matches.
const FILTER_PARAMETERS: [&str; 12] = ["passw", "email", "secret", "token", "_key", "crypt", "salt", "certificate", "otp", "ssn", "cvv", "cvc"];

/// Values never written to the log, in params, SQL or job arguments. Extend
/// the list with `NAILS_FILTER_PARAMETERS=pin,dob`.
pub(crate) fn is_filtered(name: &str) -> bool {
    static EXTRA: OnceLock<Vec<String>> = OnceLock::new();
    let extra = EXTRA.get_or_init(|| {
        std::env::var("NAILS_FILTER_PARAMETERS").unwrap_or_default().split(',').map(|s| s.trim().to_ascii_lowercase()).filter(|s| !s.is_empty()).collect()
    });
    filtered_by(name, extra)
}

fn filtered_by(name: &str, extra: &[String]) -> bool {
    let name = name.to_ascii_lowercase();
    FILTER_PARAMETERS.iter().copied().chain(extra.iter().map(String::as_str)).any(|f| name.contains(f))
}

/// Replaces filtered values anywhere in a JSON document, for logging.
pub(crate) fn filter_json(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                if is_filtered(k) {
                    *v = "[FILTERED]".into();
                } else {
                    filter_json(v);
                }
            }
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(filter_json),
        _ => {}
    }
}

/// Type casting from a form string into a model attribute, the job
/// `ActiveModel::Type` does in Rails.
pub trait FromParam: Sized {
    /// The validation error when a value doesn't cast.
    const INVALID: &'static str = "is invalid";
    /// The `errors.messages.<key>` I18n error key when a value doesn't cast.
    const INVALID_KEY: &'static str = "invalid";

    fn from_param(value: &str) -> Option<Self>;
}

impl FromParam for String {
    fn from_param(value: &str) -> Option<Self> {
        Some(value.to_string())
    }
}

macro_rules! from_param_parse {
    ($($t:ty),*) => {$(
        impl FromParam for $t {
            const INVALID: &'static str = "is not a number";
            const INVALID_KEY: &'static str = "not_a_number";

            fn from_param(value: &str) -> Option<Self> { value.trim().parse().ok() }
        }
    )*};
}
from_param_parse!(i64, i32, u32, u64, f64, f32, Decimal);

impl FromParam for bool {
    fn from_param(value: &str) -> Option<Self> {
        Some(!matches!(value.trim().to_ascii_lowercase().as_str(), "" | "0" | "f" | "false" | "off" | "no"))
    }
}

impl FromParam for DateTime {
    fn from_param(value: &str) -> Option<Self> {
        let s = value.trim();
        if !s.contains(':') {
            return None;
        }
        s.parse().ok()
    }
}

impl FromParam for Date {
    fn from_param(value: &str) -> Option<Self> {
        value.trim().parse().ok()
    }
}

impl<T: FromParam> FromParam for Option<T> {
    const INVALID: &'static str = T::INVALID;
    const INVALID_KEY: &'static str = T::INVALID_KEY;

    fn from_param(value: &str) -> Option<Self> {
        if value.trim().is_empty() { Some(None) } else { T::from_param(value).map(Some) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: ActionController::Parameters#require and #permit
    // https://api.rubyonrails.org/v8.1.0/classes/ActionController/Parameters.html
    #[test]
    fn require_and_permit() {
        let mut p = Params::new();
        p.parse_urlencoded(b"post%5Btitle%5D=Hi&post%5Badmin%5D=1&id=4");
        let post = p.require("post").unwrap().permit(&["title"]);
        assert_eq!(post.get("title"), Some("Hi"));
        assert_eq!(post.get("admin"), None);
        assert_eq!(p.id().unwrap(), 4);
        assert!(matches!(p.require("user"), Err(Error::ParameterMissing(_))));
    }

    // Rails: ActionController::Parameters#expect and nested array params
    // https://guides.rubyonrails.org/v8.1/action_controller_overview.html#strong-parameters
    #[test]
    fn array_params() {
        let mut p = Params::new();
        p.parse_urlencoded(b"post%5Btitle%5D=Hi&post%5Btag_ids%5D%5B%5D=1&post%5Btag_ids%5D%5B%5D=2&post%5Btag_ids%5D=9");
        let post = p.expect("post", &["title", "tag_ids[]"]).unwrap();
        assert_eq!((post.get_all("tag_ids"), post.get("tag_ids[]"), post.get("tag_ids")), (vec!["1", "2"], Some("2"), None));
        assert_eq!(post.get_all("title"), ["Hi"]);
        assert_eq!(p.require("post").unwrap().permit(&["title", "tag_ids"]).get_all("tag_ids"), ["9"]);
        assert_eq!(
            Params::from_pairs(&[("tag_ids[]", "1"), ("tag_ids[]", "2"), ("user[otp][]", "3"), ("user[name]", "Ann")]).inspect(),
            r#"{"tag_ids" => ["1", "2"], "user" => {"name" => "Ann", "otp" => ["[FILTERED]"]}}"#
        );
        assert_eq!(
            Params::from_pairs(&[("items[0][name]", "a"), ("items[1][name]", "b")]).inspect(),
            r#"{"items" => {"0" => {"name" => "a"}, "1" => {"name" => "b"}}}"#
        );
        let mut empty = Params::new();
        empty.insert_empty_array("post[tag_ids][]".into());
        let post = empty.expect("post", &["tag_ids[]"]).unwrap();
        assert!(post.contains_key("tag_ids[]") && post.get_all("tag_ids").is_empty());
    }

    // Rails: config.filter_parameters defaults
    // https://guides.rubyonrails.org/v8.1/action_controller_overview.html#parameters-filtering
    #[test]
    fn filter_parameters() {
        for name in ["password_confirmation", "email_address", "api_key", "OTP_code", "card_CVV", "authenticity_token"] {
            assert!(filtered_by(name, &[]), "{name}");
        }
        assert!(!filtered_by("title", &[]));
        assert!(filtered_by("pin_number", &["pin".into()]));
        let mut args = serde_json::json!({"user": {"email": "a@b.c", "name": "Ann"}});
        filter_json(&mut args);
        assert_eq!(args, serde_json::json!({"user": {"email": "[FILTERED]", "name": "Ann"}}));
    }
}
