//! `ActionController::Parameters`: a flat view of query, form and path params
//! with Rails-style nesting (`post[title]`), `require` and `permit`.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use chrono::{NaiveDate, NaiveDateTime};
use serde::Serialize;

use crate::error::{Error, Result};

#[derive(Clone, Debug, Default, Serialize)]
#[serde(transparent)]
pub struct Params {
    map: BTreeMap<String, String>,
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

    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.map.insert(key.into(), value.into());
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.map.get(key).map(String::as_str)
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.map.contains_key(key)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.map.iter().map(|(k, v)| (k.as_str(), v.as_str()))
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
                nested.insert(format!("{head}{tail}"), v.clone());
            }
        }
        if nested.is_empty() {
            return Err(Error::ParameterMissing(format!("param is missing or the value is empty: {key}")));
        }
        Ok(nested)
    }

    /// `.permit(:title, :body)`: drop everything not explicitly allowed.
    pub fn permit(&self, keys: &[&str]) -> Params {
        let unpermitted: Vec<String> = self.map.keys().filter(|k| !keys.contains(&k.as_str())).map(|k| format!(":{k}")).collect();
        if !unpermitted.is_empty() {
            let noun = if unpermitted.len() == 1 { "parameter" } else { "parameters" };
            crate::log(format!("Unpermitted {noun}: {}", unpermitted.join(", ")));
        }
        let map = self.map.iter().filter(|(k, _)| keys.contains(&k.as_str())).map(|(k, v)| (k.clone(), v.clone())).collect();
        Params { map }
    }

    /// Rails 8 `params.expect(post: [:title, :body])` is
    /// `params.expect("post", &["title", "body"])`: require + permit in one step.
    pub fn expect(&self, key: &str, fields: &[&str]) -> Result<Params> {
        Ok(self.require(key)?.permit(fields))
    }

    /// The query-string/form parser behind `request.params`.
    pub fn parse_urlencoded(&mut self, input: &[u8]) {
        for (k, v) in form_urlencoded::parse(input) {
            self.map.insert(k.into_owned(), v.into_owned());
        }
    }

    /// Rails-style inspect output for the request log, with secrets filtered
    /// and `post[title]` keys nested: `{"post" => {"title" => "Hi"}}`.
    pub fn inspect(&self) -> String {
        fn shown(k: &str, v: &str) -> String {
            if is_filtered(k) { "\"[FILTERED]\"".into() } else { format!("{v:?}") }
        }
        let mut top: Vec<(String, String)> = vec![];
        let mut nested: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (k, v) in self.map.iter().filter(|(k, _)| k.as_str() != "authenticity_token" && k.as_str() != "_method") {
            match k.split_once('[') {
                Some((outer, inner)) => {
                    let inner = inner.trim_end_matches(']');
                    nested.entry(outer.to_string()).or_default().push(format!("{inner:?} => {}", shown(inner, v)));
                }
                None => top.push((k.clone(), format!("{k:?} => {}", shown(k, v)))),
            }
        }
        let mut parts: Vec<String> = top.into_iter().map(|(_, s)| s).collect();
        parts.extend(nested.into_iter().map(|(k, inner)| format!("{k:?} => {{{}}}", inner.join(", "))));
        format!("{{{}}}", parts.join(", "))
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
            fn from_param(value: &str) -> Option<Self> { value.trim().parse().ok() }
        }
    )*};
}
from_param_parse!(i64, i32, u32, u64, f64, f32);

impl FromParam for bool {
    fn from_param(value: &str) -> Option<Self> {
        Some(!matches!(value.trim().to_ascii_lowercase().as_str(), "" | "0" | "f" | "false" | "off" | "no"))
    }
}

impl FromParam for NaiveDateTime {
    fn from_param(value: &str) -> Option<Self> {
        ["%Y-%m-%dT%H:%M", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S%.f"]
            .iter()
            .find_map(|fmt| NaiveDateTime::parse_from_str(value.trim(), fmt).ok())
    }
}

impl FromParam for NaiveDate {
    fn from_param(value: &str) -> Option<Self> {
        NaiveDate::parse_from_str(value.trim(), "%Y-%m-%d").ok()
    }
}

impl<T: FromParam> FromParam for Option<T> {
    fn from_param(value: &str) -> Option<Self> {
        if value.trim().is_empty() { Some(None) } else { Some(T::from_param(value)) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
