//! `ActionController::Parameters`: a flat view of query, form and path params
//! with Rails-style nesting (`post[title]`), `require` and `permit`.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, OnceLock};

use crate::{Date, DateTime};
use rust_decimal::Decimal;
use serde::Serialize;

use crate::error::{Error, Result};

/// `ActionDispatch::Http::UploadedFile`: a file received in a `multipart/form-data`
/// request or created with [`crate::testing::fixture_file_upload`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadedFile {
    pub original_filename: String,
    pub content_type: Option<String>,
    pub bytes: Arc<[u8]>,
}

impl UploadedFile {
    pub fn new(filename: impl Into<String>, content_type: Option<String>, bytes: impl Into<Vec<u8>>) -> Self {
        Self { original_filename: filename.into(), content_type, bytes: Arc::from(bytes.into().into_boxed_slice()) }
    }

    /// Reads a file from disk into an [`UploadedFile`], guessing its content type
    /// from the extension when `content_type` is `None`.
    pub fn from_path(path: impl AsRef<Path>, content_type: Option<&str>) -> Result<Self> {
        let path = path.as_ref();
        let bytes = std::fs::read(path).map_err(|e| Error::Other(format!("Cannot read uploaded file {}: {e}", path.display())))?;
        let filename = path.file_name().and_then(|n| n.to_str()).unwrap_or("upload").to_string();
        let ct = content_type.map(str::to_string).or_else(|| mime_guess::from_path(path).first_raw().map(str::to_string));
        Ok(Self::new(filename, ct, bytes))
    }

    pub fn original_filename(&self) -> &str {
        &self.original_filename
    }

    pub fn content_type(&self) -> Option<&str> {
        self.content_type.as_deref()
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn size(&self) -> usize {
        self.bytes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
}

#[derive(Clone, Debug, Default)]
pub struct Params {
    map: BTreeMap<String, Value>,
    files: BTreeMap<String, Vec<UploadedFile>>,
}

impl Serialize for Params {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        self.map.serialize(serializer)
    }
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

    /// Attaches an [`UploadedFile`] under `key` (appends when `key` ends in `[]`).
    pub fn insert_file(&mut self, key: impl Into<String>, file: UploadedFile) {
        let key = key.into();
        if key.ends_with("[]") {
            self.files.entry(key).or_default().push(file);
        } else {
            self.files.insert(key, vec![file]);
        }
    }

    /// Returns the last uploaded file for `key` (or `key[]`).
    pub fn file(&self, key: &str) -> Option<&UploadedFile> {
        let name = key.strip_suffix("[]").unwrap_or(key);
        self.files.get(key).or_else(|| self.files.get(name)).or_else(|| self.files.get(&format!("{name}[]"))).and_then(|v| v.last())
    }

    /// Returns all uploaded files for `key` (checking `key[]` then `key`).
    pub fn files(&self, key: &str) -> &[UploadedFile] {
        let name = key.strip_suffix("[]").unwrap_or(key);
        self.files.get(&format!("{name}[]")).or_else(|| self.files.get(name)).map_or(&[], Vec::as_slice)
    }

    /// Iterates over every `(key, files)` entry in uploaded files.
    pub fn iter_files(&self) -> impl Iterator<Item = (&str, &[UploadedFile])> {
        self.files.iter().map(|(k, v)| (k.as_str(), v.as_slice()))
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.map.contains_key(key) || self.files.contains_key(key)
    }

    /// Every `(key, value)` pair; an array key repeats once per element.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.map.iter().flat_map(|(k, v)| v.values().iter().map(move |v| (k.as_str(), v.as_str())))
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty() && self.files.is_empty()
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
        for (k, v) in &self.files {
            if let Some(rest) = k.strip_prefix(&prefix) {
                let (head, tail) = rest.split_once(']').unwrap_or((rest, ""));
                nested.files.insert(format!("{head}{tail}"), v.clone());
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
        let mut unpermitted: Vec<String> = self
            .map
            .keys()
            .chain(self.files.keys())
            .filter(|k| !keys.contains(&k.as_str()))
            .map(|k| format!(":{}", k.strip_suffix("[]").unwrap_or(k)))
            .collect();
        unpermitted.sort();
        unpermitted.dedup();
        if !unpermitted.is_empty() {
            let noun = if unpermitted.len() == 1 { "parameter" } else { "parameters" };
            crate::log(format!("Unpermitted {noun}: {}", unpermitted.join(", ")));
        }
        let map = self.map.iter().filter(|(k, _)| keys.contains(&k.as_str())).map(|(k, v)| (k.clone(), v.clone())).collect();
        let files = self.files.iter().filter(|(k, _)| keys.contains(&k.as_str())).map(|(k, v)| (k.clone(), v.clone())).collect();
        Params { map, files }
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

    /// Parses a `multipart/form-data; boundary=...` request body into scalar params
    /// and [`UploadedFile`] entries.
    pub fn parse_multipart(&mut self, content_type: &str, body: &[u8]) {
        let Some(boundary) = multipart_boundary(content_type) else {
            return;
        };
        let delim = format!("--{boundary}").into_bytes();
        let Some((first_start, first_is_end)) = find_boundary(body, 0, &delim) else {
            return;
        };
        if first_is_end {
            return;
        }
        const MAX_MULTIPART_PARTS: usize = 1_000;
        let mut part_start = skip_line_ending(body, first_start + delim.len());
        let mut parts_parsed = 0usize;
        while part_start <= body.len() && parts_parsed < MAX_MULTIPART_PARTS {
            let Some((delim_pos, is_end)) = find_boundary(body, part_start, &delim) else {
                break;
            };
            let mut part = &body[part_start..delim_pos];
            if let Some(stripped) = part.strip_suffix(b"\r\n") {
                part = stripped;
            } else if let Some(stripped) = part.strip_suffix(b"\n") {
                part = stripped;
            }
            self.parse_multipart_part(part);
            parts_parsed += 1;
            if is_end {
                break;
            }
            part_start = skip_line_ending(body, delim_pos + delim.len());
        }
    }

    fn parse_multipart_part(&mut self, part: &[u8]) {
        let (header_bytes, body_bytes) = if let Some(i) = find_bytes(part, b"\r\n\r\n") {
            (&part[..i], &part[i + 4..])
        } else if let Some(i) = find_bytes(part, b"\n\n") {
            (&part[..i], &part[i + 2..])
        } else {
            return;
        };
        let headers = String::from_utf8_lossy(header_bytes);
        let mut name: Option<String> = None;
        let mut filename: Option<String> = None;
        let mut part_content_type: Option<String> = None;
        for line in headers.lines() {
            if let Some((k, v)) = line.split_once(':') {
                let k = k.trim();
                let v = v.trim();
                if k.eq_ignore_ascii_case("content-disposition") {
                    name = header_param(v, "name");
                    filename = header_param(v, "filename");
                } else if k.eq_ignore_ascii_case("content-type") {
                    part_content_type = Some(v.to_string());
                }
            }
        }
        let Some(name) = name else {
            return;
        };
        match filename {
            Some(fname) => {
                // Browsers submit an empty filename with 0 bytes when a file input is left blank.
                if fname.is_empty() && body_bytes.is_empty() {
                    return;
                }
                self.insert_file(name, UploadedFile::new(fname, part_content_type, body_bytes.to_vec()));
            }
            None => {
                self.insert(name, String::from_utf8_lossy(body_bytes).into_owned());
            }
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
        fn shown_file(f: &UploadedFile) -> String {
            format!(
                "#<ActionDispatch::Http::UploadedFile @original_filename={:?}, @content_type={:?}>",
                f.original_filename,
                f.content_type.as_deref().unwrap_or("application/octet-stream")
            )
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
        for (k, files) in &self.files {
            let is_array = k.ends_with("[]");
            let k = k.strip_suffix("[]").unwrap_or(k);
            let mut path: Vec<&str> = k.split('[').map(|s| s.trim_end_matches(']')).collect();
            let leaf = path.pop().unwrap_or_default();
            let hash = path.into_iter().fold(&mut root, |h, seg| h.nested.entry(seg.to_string()).or_default());
            let formatted = if is_array || files.len() > 1 {
                format!("[{}]", files.iter().map(shown_file).collect::<Vec<_>>().join(", "))
            } else {
                files.first().map_or_else(|| "nil".into(), shown_file)
            };
            hash.leaves.push(format!("{leaf:?} => {formatted}"));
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

fn multipart_boundary(content_type: &str) -> Option<String> {
    header_param(content_type, "boundary").filter(|b| !b.is_empty())
}

fn header_param(header: &str, name: &str) -> Option<String> {
    let bytes = header.as_bytes();
    let mut i = 0;
    // Skip leading header value before the first unquoted ';'.
    while i < bytes.len() && bytes[i] != b';' {
        i += 1;
    }
    while i < bytes.len() {
        if bytes[i] == b';' {
            i += 1;
        }
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let key_start = i;
        while i < bytes.len() && bytes[i] != b'=' && bytes[i] != b';' {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'=' {
            continue;
        }
        let key = header[key_start..i].trim();
        i += 1; // skip '='
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let value = if i < bytes.len() && bytes[i] == b'"' {
            i += 1;
            let mut out = String::new();
            while i < bytes.len() {
                if bytes[i] == b'\\' && i + 1 < bytes.len() {
                    out.push(bytes[i + 1] as char);
                    i += 2;
                } else if bytes[i] == b'"' {
                    i += 1;
                    break;
                } else {
                    let ch = header[i..].chars().next()?;
                    out.push(ch);
                    i += ch.len_utf8();
                }
            }
            while i < bytes.len() && bytes[i] != b';' {
                i += 1;
            }
            out
        } else {
            let val_start = i;
            while i < bytes.len() && bytes[i] != b';' {
                i += 1;
            }
            header[val_start..i].trim().to_string()
        };
        if key.eq_ignore_ascii_case(name) {
            return Some(value);
        }
    }
    None
}

fn skip_line_ending(body: &[u8], pos: usize) -> usize {
    if body.get(pos..pos + 2) == Some(b"\r\n") {
        pos + 2
    } else if body.get(pos) == Some(&b'\n') {
        pos + 1
    } else {
        pos
    }
}

/// Finds the next RFC 7578 multipart delimiter `--<boundary>` starting at or after `from`.
/// Requires the delimiter to be at start-of-body or immediately preceded by a line break,
/// and immediately followed by `\r\n`, `\n`, `--`, or EOF so boundary substrings inside file
/// data do not truncate the payload.
fn find_boundary(body: &[u8], from: usize, delim: &[u8]) -> Option<(usize, bool)> {
    let mut cursor = from;
    while cursor <= body.len() {
        let rel = find_bytes(&body[cursor..], delim)?;
        let idx = cursor + rel;
        let valid_prefix = idx == 0 || body.get(idx - 1) == Some(&b'\n');
        let after = idx + delim.len();
        let is_end = body.get(after..after + 2) == Some(b"--") && matches!(body.get(after + 2), None | Some(b'\r' | b'\n' | b' ' | b'\t'));
        let valid_suffix = is_end || after == body.len() || matches!(body.get(after), Some(b'\r' | b'\n'));
        if valid_prefix && valid_suffix {
            return Some((idx, is_end));
        }
        cursor = idx + 1;
    }
    None
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || needle.len() > haystack.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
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

pub(crate) const DEFAULT_FROM_PARAM_INVALID: &str = "is invalid";

/// Type casting from a form string into a model attribute, the job
/// `ActiveModel::Type` does in Rails.
pub trait FromParam: Sized {
    /// The validation error when a value doesn't cast.
    const INVALID: &'static str = DEFAULT_FROM_PARAM_INVALID;
    /// Optional `errors.messages.<key>` I18n error key when a value doesn't cast.
    ///
    /// When `None`, implementations that keep the default [`Self::INVALID`]
    /// translate `"invalid"`, while custom implementations that override
    /// [`Self::INVALID`] preserve their literal message.
    const INVALID_KEY: Option<&'static str> = None;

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
            const INVALID_KEY: Option<&'static str> = Some("not_a_number");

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
    const INVALID_KEY: Option<&'static str> = T::INVALID_KEY;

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

    // Rails: ActionDispatch::Http::UploadedFile and multipart/form-data parameter parsing
    // https://api.rubyonrails.org/v8.1.0/classes/ActionDispatch/Http/UploadedFile.html
    #[test]
    fn multipart_form_parsing_with_files_and_strong_params() {
        let boundary = "----TestBoundary";
        let ct = format!("multipart/form-data; boundary={boundary}");
        let mut body = Vec::new();
        body.extend_from_slice(
            b"------TestBoundary\r\nContent-Disposition: form-data; name=\"post[title]\"\r\n\r\nHello\r\n\
              ------TestBoundary\r\nContent-Disposition: form-data; name=\"post[avatar]\"; filename=\"face.png\"\r\nContent-Type: image/png\r\n\r\n\x89PNG\r\n\
              ------TestBoundary\r\nContent-Disposition: form-data; name=\"post[photos][]\"; filename=\"a.jpg\"\r\nContent-Type: image/jpeg\r\n\r\nAAA\r\n\
              ------TestBoundary\r\nContent-Disposition: form-data; name=\"post[photos][]\"; filename=\"b.jpg\"\r\nContent-Type: image/jpeg\r\n\r\nBBB\r\n\
              ------TestBoundary\r\nContent-Disposition: form-data; name=\"post[empty]\"; filename=\"\"\r\nContent-Type: application/octet-stream\r\n\r\n\r\n\
              ------TestBoundary\r\nContent-Disposition: form-data; name=\"post[blocked]\"; filename=\"x.txt\"\r\nContent-Type: text/plain\r\n\r\nNO\r\n\
              ------TestBoundary--\r\n",
        );
        let mut p = Params::new();
        p.parse_multipart(&ct, &body);
        assert!(p.file("post[empty]").is_none());
        let post = p.expect("post", &["title", "avatar", "photos[]"]).unwrap();
        assert_eq!(post.get("title"), Some("Hello"));
        let avatar = post.file("avatar").expect("avatar file");
        assert_eq!(avatar.original_filename(), "face.png");
        assert_eq!(avatar.content_type(), Some("image/png"));
        assert_eq!(avatar.bytes(), b"\x89PNG");
        assert_eq!(post.files("photos").len(), 2);
        assert_eq!(post.files("photos")[1].original_filename(), "b.jpg");
        assert!(post.file("blocked").is_none());
        assert!(post.inspect().contains("ActionDispatch::Http::UploadedFile"));
    }

    #[test]
    fn multipart_preserves_semicolons_in_filenames_and_boundary_substrings_in_bodies() {
        let boundary = "BOUNDARY";
        let ct = format!("multipart/form-data; boundary={boundary}");
        let body = b"--BOUNDARY\r\nContent-Disposition: form-data; name=\"doc\"; filename=\"report;final.pdf\"\r\nContent-Type: application/pdf\r\n\r\nhello--BOUNDARYworld\r\n--BOUNDARY--\r\n";
        let mut p = Params::new();
        p.parse_multipart(&ct, body);
        let doc = p.file("doc").expect("uploaded file");
        assert_eq!(doc.original_filename(), "report;final.pdf");
        assert_eq!(doc.bytes(), b"hello--BOUNDARYworld");
    }

    #[test]
    fn multipart_caps_part_count_to_prevent_dos() {
        let boundary = "B";
        let ct = format!("multipart/form-data; boundary={boundary}");
        let mut body = Vec::new();
        for i in 0..1050 {
            body.extend_from_slice(format!("--B\r\nContent-Disposition: form-data; name=\"f{i}\"\r\n\r\nv\r\n").as_bytes());
        }
        body.extend_from_slice(b"--B--\r\n");
        let mut p = Params::new();
        p.parse_multipart(&ct, &body);
        assert_eq!(p.get("f0"), Some("v"));
        assert_eq!(p.get("f999"), Some("v"));
        assert!(p.get("f1000").is_none(), "parts beyond MAX_MULTIPART_PARTS must be dropped");
    }
}
