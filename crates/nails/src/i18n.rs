//! Internationalization (`I18n`), matching Rails 8.1's `I18n` API,
//! `ActiveModel::Translation`, `ActiveSupport::HtmlSafeTranslation`, and
//! `I18n::Railtie`.
//!
//! Locale dictionaries live in `config/locales/**/*.yml` and override the
//! embedded Rails 8.1 English defaults. Active locale is thread-local (like
//! Ruby's `I18n.locale`) and automatically reset at the end of every HTTP
//! request, background job, and test via an RAII guard.

mod interpolate;
pub mod localize;
pub mod plural;
mod store;

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, RwLock};

pub use interpolate::{ArgValue, html_safe_key};
pub use localize::{Localizable, distance_of_time_in_words, relative_time_in_words};
pub use plural::{PluralCategory, PluralRule};

use crate::error::{Error, Result};
use store::{Node, ReloadMode, Store};

// ---------------------------------------------------------------------------
// Error type (`I18n::*`)
// ---------------------------------------------------------------------------

/// I18n-specific failures (`I18n::*`), wrapped by [`crate::Error::I18n`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum I18nError {
    /// `I18n::MissingTranslationData`
    MissingTranslation { locale: String, key: String },
    /// `I18n::InvalidLocale`
    InvalidLocale { locale: String },
    /// `I18n::MissingInterpolationArgument`
    MissingInterpolationArgument { key: String, string: String },
    /// `I18n::ReservedInterpolationKey`
    ReservedInterpolationKey { key: String },
    /// `I18n::InvalidPluralizationData`
    InvalidPluralizationData { locale: String, key: String, count: String },
    /// YAML parse or filesystem error while reading a locale file.
    LoadError { path: PathBuf, message: String },
}

impl I18nError {
    pub fn class_name(&self) -> &'static str {
        match self {
            Self::MissingTranslation { .. } => "I18n::MissingTranslationData",
            Self::InvalidLocale { .. } => "I18n::InvalidLocale",
            Self::MissingInterpolationArgument { .. } => "I18n::MissingInterpolationArgument",
            Self::ReservedInterpolationKey { .. } => "I18n::ReservedInterpolationKey",
            Self::InvalidPluralizationData { .. } => "I18n::InvalidPluralizationData",
            Self::LoadError { .. } => "I18n::InvalidLocaleData",
        }
    }
}

impl fmt::Display for I18nError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingTranslation { locale, key } => write!(f, "Translation missing: {locale}.{key}"),
            Self::InvalidLocale { locale } => write!(f, "{locale:?} is not a valid locale"),
            Self::MissingInterpolationArgument { key, string } => write!(f, "missing interpolation argument :{key} in {string:?}"),
            Self::ReservedInterpolationKey { key } => write!(f, "reserved key :{key} used in interpolation"),
            Self::InvalidPluralizationData { locale, key, count } => {
                write!(f, "translation data for {locale}.{key} cannot be used with :count => {count}")
            }
            Self::LoadError { path, message } => write!(f, "can not load translations from {}: {message}", path.display()),
        }
    }
}

impl std::error::Error for I18nError {}

// ---------------------------------------------------------------------------
// Configuration (`config.i18n.*`)
// ---------------------------------------------------------------------------

/// `config.i18n.fallbacks`
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Fallbacks {
    /// Look up only the requested locale (Rails default).
    #[default]
    None,
    /// Strip regional subtags (`pt-BR` -> `pt`) and fall back to `default_locale`.
    DefaultLocale,
    /// Explicit per-locale fallback map plus trailing default locales.
    Custom { map: BTreeMap<String, Vec<String>>, defaults: Vec<String> },
}

/// `config.i18n.raise_on_missing_translations` (`false` / `true` / `:strict`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MissingTranslationPolicy {
    /// Return `"Translation missing: ..."` (or `<span class="translation_missing">` in views).
    #[default]
    Default,
    /// Raise `I18nError::MissingTranslation` on view/controller/direct `t` misses.
    Raise,
    /// Also raise on `Model::human_attribute_name` misses (Rails' `:strict`).
    Strict,
}

/// Application I18n configuration installed via `Application::i18n`.
#[derive(Clone, Debug)]
pub struct I18n {
    pub(crate) default_locale: String,
    pub(crate) available_locales: Option<Vec<String>>,
    pub(crate) enforce_available_locales: bool,
    pub(crate) fallbacks: Fallbacks,
    pub(crate) missing_policy: MissingTranslationPolicy,
    pub(crate) debug_missing_translation: bool,
    pub(crate) customize_full_message: bool,
    pub(crate) load_paths: Vec<PathBuf>,
    pub(crate) plural_rules: BTreeMap<String, PluralRule>,
    pub(crate) extra_trees: BTreeMap<String, Node>,
}

impl Default for I18n {
    fn default() -> Self {
        Self {
            default_locale: "en".into(),
            available_locales: None,
            enforce_available_locales: true,
            fallbacks: Fallbacks::None,
            missing_policy: MissingTranslationPolicy::Default,
            debug_missing_translation: true,
            customize_full_message: false,
            load_paths: Vec::new(),
            plural_rules: BTreeMap::new(),
            extra_trees: BTreeMap::new(),
        }
    }
}

impl I18n {
    /// `config.i18n.default_locale = :es`
    pub fn default_locale(&mut self, locale: impl Into<String>) -> &mut Self {
        self.default_locale = locale.into();
        self
    }

    /// `config.i18n.available_locales = [:en, :es]`
    pub fn available_locales<I, S>(&mut self, locales: I) -> &mut Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.available_locales = Some(locales.into_iter().map(Into::into).collect());
        self
    }

    /// `config.i18n.enforce_available_locales = true`
    pub fn enforce_available_locales(&mut self, enforce: bool) -> &mut Self {
        self.enforce_available_locales = enforce;
        self
    }

    /// `config.i18n.fallbacks = ...`
    pub fn fallbacks(&mut self, fallbacks: Fallbacks) -> &mut Self {
        self.fallbacks = fallbacks;
        self
    }

    /// `config.i18n.raise_on_missing_translations = true`
    pub fn raise_on_missing_translations(&mut self, raise: bool) -> &mut Self {
        self.missing_policy = if raise { MissingTranslationPolicy::Raise } else { MissingTranslationPolicy::Default };
        self
    }

    /// Sets `MissingTranslationPolicy::Default`, `Raise`, or `Strict`.
    pub fn missing_translation_policy(&mut self, policy: MissingTranslationPolicy) -> &mut Self {
        self.missing_policy = policy;
        self
    }

    /// `ActionView::Base.debug_missing_translation` (default `true`).
    pub fn debug_missing_translation(&mut self, debug: bool) -> &mut Self {
        self.debug_missing_translation = debug;
        self
    }

    /// `config.active_model.i18n_customize_full_message = true`
    pub fn customize_full_message(&mut self, enabled: bool) -> &mut Self {
        self.customize_full_message = enabled;
        self
    }

    /// `config.i18n.load_path << path`: directory or `.yml` file loaded after `config/locales`.
    pub fn load_path(&mut self, path: impl Into<PathBuf>) -> &mut Self {
        self.load_paths.push(path.into());
        self
    }

    /// Registers a custom pluralization rule for `locale`.
    pub fn plural_rule(&mut self, locale: impl Into<String>, rule: PluralRule) -> &mut Self {
        self.plural_rules.insert(locale.into(), rule);
        self
    }

    /// Programmatically merges YAML translations (useful in tests or crates).
    pub fn store_yaml(&mut self, yaml: &str) -> Result<&mut Self> {
        let parsed = store::parse_yaml_str(yaml)?;
        store::merge_root(&mut self.extra_trees, parsed);
        Ok(self)
    }

    pub(crate) fn build(self, root: &Path, env: &str) -> Result<Store> {
        let mut paths = Vec::new();
        let default_dir = root.join("config/locales");
        if default_dir.exists() {
            paths.push(default_dir);
        }
        paths.extend(self.load_paths.iter().cloned());
        let reload_mode = if env == "development" { ReloadMode::WatchMtime } else { ReloadMode::Static };
        Store::with_config(self, paths, reload_mode).map_err(Error::I18n)
    }
}

// ---------------------------------------------------------------------------
// Global store & thread-local active locale
// ---------------------------------------------------------------------------

static STORE: OnceLock<RwLock<Arc<Store>>> = OnceLock::new();

fn store_lock() -> &'static RwLock<Arc<Store>> {
    STORE.get_or_init(|| RwLock::new(Arc::new(Store::embedded_default())))
}

/// Reads the current store snapshot with a single read-lock clone (zero disk I/O).
fn current_store() -> Arc<Store> {
    store_lock().read().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
}

/// Checks for modified or added locale YAML files once per request in development
/// (`ReloadMode::WatchMtime`) and swaps the store atomically when stale.
pub(crate) fn reload_if_stale() {
    let lock = store_lock();
    let stale = lock.read().unwrap_or_else(std::sync::PoisonError::into_inner).is_stale_on_disk();
    if !stale {
        return;
    }
    let mut write = lock.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    if write.is_stale_on_disk() {
        match Store::with_config(write.config.clone(), write.load_paths.clone(), write.reload_mode) {
            Ok(next) => *write = Arc::new(next),
            Err(e) => crate::log(format!("I18n reload failed (keeping previous translations): {e}")),
        }
    }
}

/// Installs the configured I18n store at application boot.
pub fn install(config: I18n, root: &Path, env: &str) -> Result<()> {
    let built = config.build(root, env)?;
    let mut guard = store_lock().write().unwrap_or_else(std::sync::PoisonError::into_inner);
    *guard = Arc::new(built);
    Ok(())
}

/// Forces reloading all configured YAML files from disk (`I18n.reload!`).
pub fn reload() -> Result<()> {
    let lock = store_lock();
    let mut write = lock.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    let next = Store::with_config(write.config.clone(), write.load_paths.clone(), write.reload_mode).map_err(Error::I18n)?;
    *write = Arc::new(next);
    Ok(())
}

/// Merges additional YAML translations into the active store at runtime
/// (`I18n.backend.store_translations`). Primarily useful in tests and scripts.
pub fn store_yaml(yaml: &str) -> Result<()> {
    let parsed = store::parse_yaml_str(yaml)?;
    let lock = store_lock();
    let mut write = lock.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut config = write.config.clone();
    let mut locales = write.locales.clone();
    store::merge_root(&mut config.extra_trees, parsed.clone());
    store::merge_root(&mut locales, parsed);
    *write =
        Arc::new(Store { config, load_paths: write.load_paths.clone(), reload_mode: write.reload_mode, loaded_mtimes: write.loaded_mtimes.clone(), locales });
    Ok(())
}

thread_local! {
    static CURRENT_LOCALE: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// RAII guard that restores the thread's previous locale on drop (even on panic).
pub(crate) struct LocaleGuard {
    previous: Option<String>,
}

impl Drop for LocaleGuard {
    fn drop(&mut self) {
        CURRENT_LOCALE.with(|cell| *cell.borrow_mut() = self.previous.take());
    }
}

/// Captures the current thread locale and clears it for a fresh scope (HTTP
/// request or test), restoring the previous value on drop.
pub(crate) fn reset_guard() -> LocaleGuard {
    let previous = CURRENT_LOCALE.with(|cell| cell.borrow_mut().take());
    LocaleGuard { previous }
}

/// Switches the active thread locale to `locale` (when available, otherwise
/// `default_locale`) until the returned [`LocaleGuard`] drops.
pub(crate) fn enter_locale(locale: Option<&str>) -> LocaleGuard {
    let store = current_store();
    let target = locale.filter(|l| store.locale_available(l)).map_or_else(|| store.config.default_locale.clone(), ToString::to_string);
    let previous = CURRENT_LOCALE.with(|cell| cell.borrow_mut().replace(target));
    LocaleGuard { previous }
}

/// Resets this thread's locale back to `default_locale`.
pub(crate) fn clear_thread_locale() {
    CURRENT_LOCALE.with(|cell| *cell.borrow_mut() = None);
}

/// `I18n.locale`: the active locale on this thread, or [`default_locale`].
pub fn locale() -> String {
    CURRENT_LOCALE.with(|cell| cell.borrow().clone()).unwrap_or_else(default_locale)
}

/// `I18n.default_locale`
pub fn default_locale() -> String {
    current_store().config.default_locale.clone()
}

/// `I18n.available_locales`
pub fn available_locales() -> Vec<String> {
    current_store().available_locales()
}

/// `I18n.locale_available?(locale)`
pub fn locale_available(locale: &str) -> bool {
    current_store().locale_available(locale)
}

/// Ordered locale lookup chain for the current thread locale (respecting
/// configured [`Fallbacks`]). Used by localized template resolution.
pub fn lookup_locales() -> Vec<String> {
    let store = current_store();
    store.lookup_chain(&locale())
}

/// `I18n.locale = locale`: sets the thread-local locale, enforcing
/// `available_locales` when configured. Prefer [`with_locale`] outside
/// controller actions.
pub fn set_locale(locale: impl Into<String>) -> Result<()> {
    let loc = locale.into();
    let store = current_store();
    if !store.locale_available(&loc) {
        return Err(Error::I18n(I18nError::InvalidLocale { locale: loc }));
    }
    CURRENT_LOCALE.with(|cell| *cell.borrow_mut() = Some(loc));
    Ok(())
}

/// `I18n.with_locale(locale) { ... }`: switches the locale on this thread for
/// the duration of `block` and restores the previous locale on return or panic.
pub fn with_locale<T>(locale: impl Into<String>, block: impl FnOnce() -> T) -> Result<T> {
    let loc = locale.into();
    let store = current_store();
    if !store.locale_available(&loc) {
        return Err(Error::I18n(I18nError::InvalidLocale { locale: loc }));
    }
    let previous = CURRENT_LOCALE.with(|cell| cell.borrow_mut().replace(loc));
    let _guard = LocaleGuard { previous };
    Ok(block())
}

// ---------------------------------------------------------------------------
// Translation API (`I18n.t`, `I18n.t!`, `I18n.translate`, `I18n.exists?`)
// ---------------------------------------------------------------------------

/// `I18n.t("hello")`: looks up `key` in the current locale. On a missing key,
/// returns `"Translation missing: <locale>.<key>"` (never panics).
pub fn t(key: &str) -> String {
    translate(key).resolve()
}

/// Starts a consuming translation builder for `key`.
pub fn translate<'a>(key: impl Into<Cow<'a, str>>) -> Translate<'a> {
    Translate::new(key)
}

/// `I18n.exists?(key)` in the current locale.
pub fn exists(key: &str) -> bool {
    exists_in(key, &locale())
}

/// `I18n.exists?(key, locale)`
pub fn exists_in(key: &str, locale: &str) -> bool {
    let store = current_store();
    store.locale_available(locale) && store.lookup(locale, key).is_some()
}

/// Fallback candidate in [`Translate::default_key`] / [`Translate::default_text`].
#[derive(Clone, Debug)]
pub enum DefaultFallback {
    /// Another translation key to look up (Rails' `default: :other_key`).
    Key(String),
    /// A literal fallback string (Rails' `default: "Not here"`).
    Text(String),
}

/// Consuming builder for `I18n.translate` with locale, scope, defaults, count,
/// interpolation variables, and HTML-safe handling.
#[derive(Clone, Debug)]
pub struct Translate<'a> {
    key: Cow<'a, str>,
    locale: Option<String>,
    scope: Vec<String>,
    defaults: Vec<DefaultFallback>,
    vars: BTreeMap<String, ArgValue>,
    count: Option<f64>,
    html_escape_vars: bool,
}

impl<'a> Translate<'a> {
    pub fn new(key: impl Into<Cow<'a, str>>) -> Self {
        Self { key: key.into(), locale: None, scope: Vec::new(), defaults: Vec::new(), vars: BTreeMap::new(), count: None, html_escape_vars: false }
    }

    pub fn locale(mut self, locale: impl Into<String>) -> Self {
        self.locale = Some(locale.into());
        self
    }

    /// `scope: "activerecord.errors.messages"` (may be called repeatedly to nest).
    pub fn scope(mut self, scope: impl AsRef<str>) -> Self {
        for part in scope.as_ref().split('.').filter(|s| !s.is_empty()) {
            self.scope.push(part.to_string());
        }
        self
    }

    /// `default: :fallback_key` — tries looking up another key before literal defaults.
    pub fn default_key(mut self, key: impl Into<String>) -> Self {
        self.defaults.push(DefaultFallback::Key(key.into()));
        self
    }

    /// Appends multiple fallback translation keys in lookup order.
    pub fn default_keys<I, S>(mut self, keys: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.defaults.extend(keys.into_iter().map(|k| DefaultFallback::Key(k.into())));
        self
    }

    /// `default: "Fallback text"` — literal fallback string (still interpolated).
    pub fn default_text(mut self, text: impl Into<String>) -> Self {
        self.defaults.push(DefaultFallback::Text(text.into()));
        self
    }

    /// `count: n` — drives pluralization and binds `%{count}` for interpolation.
    pub fn count(mut self, count: impl Into<ArgValue>) -> Self {
        let val = count.into();
        self.count = val.as_f64();
        self.vars.insert("count".into(), val);
        self
    }

    /// Adds one interpolation variable (`%{name}`).
    pub fn var(mut self, name: impl Into<String>, value: impl Into<ArgValue>) -> Self {
        let name = name.into();
        let val = value.into();
        if name == "count" {
            self.count = val.as_f64();
        }
        self.vars.insert(name, val);
        self
    }

    /// Enables HTML-escaping of interpolated non-safe variables (used by
    /// controller/view helpers when [`html_safe_key`] is true).
    pub(crate) fn html_escape_vars(mut self, escape: bool) -> Self {
        self.html_escape_vars = escape;
        self
    }

    /// Resolves to `Result<String>`, returning `Err(Error::I18n(..))` on any
    /// missing key, invalid locale, bad plural data, or missing variable.
    pub fn try_resolve(self) -> Result<String> {
        let store = current_store();
        self.resolve_in(&store).map_err(Error::I18n)
    }

    /// Resolves to `String`, formatting missing translations as
    /// `"Translation missing: <locale>.<key>"` (never panics).
    pub fn resolve(self) -> String {
        let store = current_store();
        match self.resolve_in(&store) {
            Ok(text) => text,
            Err(err) => err.to_string(),
        }
    }

    fn qualified_key(&self, key: &str) -> String {
        if self.scope.is_empty() {
            key.to_string()
        } else if key.is_empty() {
            self.scope.join(".")
        } else {
            format!("{}.{key}", self.scope.join("."))
        }
    }

    fn resolve_in(&self, store: &Store) -> std::result::Result<String, I18nError> {
        interpolate::check_reserved_keys(&self.vars)?;
        let active_locale = self.locale.clone().unwrap_or_else(locale);
        if !store.locale_available(&active_locale) {
            return Err(I18nError::InvalidLocale { locale: active_locale });
        }

        // Match Ruby `I18n::Backend::Fallbacks`: try the primary key and all key
        // defaults in each locale in the fallback chain before falling back to the
        // next locale, so a locale's own `errors.messages.blank` wins over a
        // fallback locale's model-specific override.
        let primary_key = self.qualified_key(&self.key);
        for candidate_locale in store.lookup_chain(&active_locale) {
            if let Some(node) = store.lookup_exact(&candidate_locale, &primary_key) {
                return self.finalize_node(store, &candidate_locale, &primary_key, node);
            }
            for fallback in &self.defaults {
                if let DefaultFallback::Key(alt_key) = fallback {
                    let full = self.qualified_key(alt_key);
                    if let Some(node) = store.lookup_exact(&candidate_locale, &full) {
                        return self.finalize_node(store, &candidate_locale, &full, node);
                    }
                }
            }
        }

        for fallback in &self.defaults {
            if let DefaultFallback::Text(literal) = fallback {
                return interpolate::interpolate(literal, &self.vars, self.html_escape_vars);
            }
        }

        Err(I18nError::MissingTranslation { locale: active_locale, key: primary_key })
    }

    fn finalize_node(&self, store: &Store, active_locale: &str, key: &str, node: &Node) -> std::result::Result<String, I18nError> {
        let template = match (node, self.count) {
            (Node::Text(s), _) => s.as_str(),
            (Node::Map(map), Some(count)) => {
                let custom_rule = store.config.plural_rules.get(active_locale).copied();
                let category = plural::select_key(active_locale, count, map.contains_key("zero"), custom_rule);
                map.get(category).or_else(|| map.get("other")).and_then(Node::as_str).ok_or_else(|| I18nError::InvalidPluralizationData {
                    locale: active_locale.to_string(),
                    key: key.to_string(),
                    count: count.to_string(),
                })?
            }
            (Node::Map(_), None) => {
                return Err(I18nError::InvalidPluralizationData { locale: active_locale.to_string(), key: key.to_string(), count: "none".into() });
            }
            (Node::Seq(items), _) => {
                let joined: Vec<&str> = items.iter().filter_map(Option::as_deref).collect();
                return Ok(joined.join(", "));
            }
        };
        interpolate::interpolate(template, &self.vars, self.html_escape_vars)
    }
}

pub(crate) fn debug_missing_translation() -> bool {
    current_store().config.debug_missing_translation
}

pub(crate) fn raise_on_missing_translations() -> bool {
    !matches!(current_store().config.missing_policy, MissingTranslationPolicy::Default)
}

pub(crate) fn strict_model_translations() -> bool {
    matches!(current_store().config.missing_policy, MissingTranslationPolicy::Strict)
}

pub(crate) fn customize_full_message() -> bool {
    current_store().config.customize_full_message
}

// ---------------------------------------------------------------------------
// Localization API (`I18n.l`, `I18n.localize`)
// ---------------------------------------------------------------------------

/// `I18n.l(date_or_time)` using the `"default"` format for the current locale.
pub fn l<T: Localizable + ?Sized>(value: &T) -> String {
    localize(value).resolve()
}

/// Starts a consuming localization builder (`i18n::localize(&dt).format("short").locale("es").resolve()`).
pub fn localize<T: Localizable + ?Sized>(value: &T) -> Localize<'_, T> {
    Localize { value, format: "default", locale: None }
}

pub struct Localize<'a, T: Localizable + ?Sized> {
    value: &'a T,
    format: &'a str,
    locale: Option<String>,
}

impl<'a, T: Localizable + ?Sized> Localize<'a, T> {
    /// Named format (`"default"`, `"short"`, `"long"`, custom key) or a raw strftime pattern.
    pub fn format(mut self, format: &'a str) -> Self {
        self.format = format;
        self
    }

    pub fn locale(mut self, locale: impl Into<String>) -> Self {
        self.locale = Some(locale.into());
        self
    }

    pub fn try_resolve(self) -> Result<String> {
        let store = current_store();
        let active = self.locale.unwrap_or_else(locale);
        localize::format_localizable(&store, &active, self.value, self.format).map_err(Error::I18n)
    }

    pub fn resolve(self) -> String {
        self.try_resolve().unwrap_or_else(|e| e.to_string())
    }
}

// ---------------------------------------------------------------------------
// ActiveModel & ActiveSupport helpers
// ---------------------------------------------------------------------------

/// `Model.model_name.human(count:)` — looks up `activerecord.models.<model_key>`,
/// falling back to the humanized model key.
pub fn human_model_name(model_key: &str, count: i64) -> String {
    translate(model_key).scope("activerecord.models").count(count).default_text(crate::record::humanize(model_key)).resolve()
}

/// `Model.human_attribute_name(attr)` — matches `ActiveModel::Translation`:
/// - plain attr (`"login"`): `activerecord.attributes.<model>.<attr>` -> `attributes.<attr>` -> `humanize(attr)`
/// - nested attr (`"role.admin"`): `activerecord.attributes.<model>/role.admin` -> `activerecord.attributes.role.admin` -> `attributes.role.admin` -> `humanize("admin")`
pub fn human_attribute_name(model_key: Option<&str>, attribute: &str) -> String {
    let primary;
    let mut fallbacks: Vec<String> = Vec::new();
    if let Some((ns, leaf)) = attribute.rsplit_once('.') {
        let ns_slash = ns.replace('.', "/");
        if let Some(model) = model_key {
            primary = format!("activerecord.attributes.{model}/{ns_slash}.{leaf}");
            fallbacks.push(format!("activerecord.attributes.{ns_slash}.{leaf}"));
            fallbacks.push(format!("attributes.{ns_slash}.{leaf}"));
        } else {
            primary = format!("activerecord.attributes.{ns_slash}.{leaf}");
            fallbacks.push(format!("attributes.{ns_slash}.{leaf}"));
        }
    } else if let Some(model) = model_key {
        primary = format!("activerecord.attributes.{model}.{attribute}");
        fallbacks.push(format!("attributes.{attribute}"));
    } else {
        primary = format!("attributes.{attribute}");
    }

    let mut builder = translate(&primary).count(1).default_keys(fallbacks);
    let fallback = attribute.rsplit_once('.').map_or(attribute, |(_, leaf)| if leaf.is_empty() { attribute } else { leaf });
    if !strict_model_translations() {
        builder = builder.default_text(crate::record::humanize(fallback));
    }
    builder.resolve()
}

/// `Array#to_sentence` using `support.array.*` from the active locale.
pub fn to_sentence<S: AsRef<str>>(items: &[S]) -> String {
    match items {
        [] => String::new(),
        [only] => only.as_ref().to_string(),
        [first, second] => {
            let connector = translate("two_words_connector").scope("support.array").default_text(" and ").resolve();
            format!("{}{connector}{}", first.as_ref(), second.as_ref())
        }
        [init @ .., last] => {
            let words = translate("words_connector").scope("support.array").default_text(", ").resolve();
            let last_conn = translate("last_word_connector").scope("support.array").default_text(", and ").resolve();
            let head: Vec<&str> = init.iter().map(AsRef::as_ref).collect();
            format!("{}{last_conn}{}", head.join(&words), last.as_ref())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: ActiveSupport::HtmlSafeTranslation.html_safe_translation_key?
    // https://guides.rubyonrails.org/v8.1/i18n.html#using-safe-html-translations
    #[test]
    fn html_safe_key_matches_rails_rule() {
        assert!(html_safe_key("hello_html"));
        assert!(html_safe_key("title.html"));
        assert!(html_safe_key("html"));
        assert!(html_safe_key("books.index.intro_html"));
        assert!(!html_safe_key("welcome"));
        assert!(!html_safe_key("xhtml"));
        assert!(!html_safe_key("myhtml"));
        assert!(!html_safe_key("html_title"));
    }

    // Rails: I18n interpolation, escaping and reserved keys
    // https://guides.rubyonrails.org/v8.1/i18n.html#passing-variables-to-translations
    #[test]
    fn interpolation_and_escaping() {
        let mut vars = BTreeMap::new();
        vars.insert("name".into(), ArgValue::Str("<Ada>".into()));
        vars.insert("safe".into(), ArgValue::SafeHtml("<b>Hi</b>".into()));

        assert_eq!(interpolate::interpolate("Hello %{name}!", &vars, false).unwrap(), "Hello <Ada>!");
        assert_eq!(interpolate::interpolate("Hello %{name} %{safe}", &vars, true).unwrap(), "Hello &lt;Ada&gt; <b>Hi</b>");
        assert_eq!(interpolate::interpolate("Literal %%{name} and %{name}", &vars, false).unwrap(), "Literal %{name} and <Ada>");
        assert!(
            matches!(interpolate::interpolate("Hi %{missing}", &vars, false), Err(I18nError::MissingInterpolationArgument { key, .. }) if key == "missing")
        );

        let mut bad = BTreeMap::new();
        bad.insert("scope".into(), ArgValue::Str("x".into()));
        assert!(matches!(interpolate::check_reserved_keys(&bad), Err(I18nError::ReservedInterpolationKey { key }) if key == "scope"));
    }

    // Rails: I18n pluralization (CLDR + explicit zero override)
    // https://guides.rubyonrails.org/v8.1/i18n.html#pluralization
    #[test]
    fn pluralization_rules_and_zero_override() {
        assert_eq!(plural::select_key("en", 0.0, true, None), "zero");
        assert_eq!(plural::select_key("en", 0.0, false, None), "other");
        assert_eq!(plural::select_key("en", 1.0, true, None), "one");
        assert_eq!(plural::select_key("en", 2.0, true, None), "other");

        assert_eq!(plural::select_key("fr", 0.0, false, None), "one");
        assert_eq!(plural::select_key("fr", 1.0, false, None), "one");
        assert_eq!(plural::select_key("fr", 2.0, false, None), "other");

        assert_eq!(plural::select_key("ru", 1.0, false, None), "one");
        assert_eq!(plural::select_key("ru", 2.0, false, None), "few");
        assert_eq!(plural::select_key("ru", 5.0, false, None), "many");
        assert_eq!(plural::select_key("ru", 11.0, false, None), "many");
        assert_eq!(plural::select_key("ru", 21.0, false, None), "one");

        assert_eq!(plural::select_key("ar", 0.0, false, None), "zero");
        assert_eq!(plural::select_key("ar", 2.0, false, None), "two");
        assert_eq!(plural::select_key("ar", 5.0, false, None), "few");
        assert_eq!(plural::select_key("ar", 15.0, false, None), "many");
        assert_eq!(plural::select_key("ar", 100.0, false, None), "other");

        assert_eq!(plural::select_key("ja", 1.0, false, None), "other");
    }

    // Rails: I18n::Locale::Fallbacks
    // https://guides.rubyonrails.org/v8.1/configuring.html#config-i18n-fallbacks
    #[test]
    fn fallback_chains_strip_subtags_and_apply_custom_map() {
        let mut s = Store::embedded_default();
        assert_eq!(s.lookup_chain("pt-BR"), vec!["pt-BR"]);

        s.config.fallbacks = Fallbacks::DefaultLocale;
        assert_eq!(s.lookup_chain("zh-Hans-CN"), vec!["zh-Hans-CN", "zh-Hans", "zh", "en"]);

        let mut map = BTreeMap::new();
        map.insert("ca".into(), vec!["es".into()]);
        s.config.fallbacks = Fallbacks::Custom { map, defaults: vec!["en".into()] };
        assert_eq!(s.lookup_chain("ca"), vec!["ca", "es", "en"]);
    }

    // Rails: I18n.l / I18n.localize with localized day/month names
    // https://guides.rubyonrails.org/v8.1/i18n.html#adding-date-time-formats
    #[test]
    fn localize_uses_locale_names_and_formats() {
        let mut store = Store::embedded_default();
        let es = store::parse_yaml_str(
            r#"
es:
  date:
    formats:
      long: "%A, %d de %B de %Y"
    day_names: [domingo, lunes, martes, miércoles, jueves, viernes, sábado]
    month_names: [~, enero, febrero, marzo, abril, mayo, junio, julio, agosto, septiembre, octubre, noviembre, diciembre]
  time:
    formats:
      short: "%H:%M %P"
    am: "a. m."
    pm: "p. m."
"#,
        )
        .unwrap();
        store::merge_root(&mut store.locales, es);

        let date: crate::Date = "2026-03-15".parse().unwrap();
        assert_eq!(localize::format_localizable(&store, "en", &date, "default").unwrap(), "2026-03-15");
        assert_eq!(localize::format_localizable(&store, "en", &date, "long").unwrap(), "March 15, 2026");
        assert_eq!(localize::format_localizable(&store, "es", &date, "long").unwrap(), "domingo, 15 de marzo de 2026");

        let dt: crate::DateTime = "2026-03-15T14:30:00".parse().unwrap();
        assert_eq!(localize::format_localizable(&store, "es", &dt, "short").unwrap(), "14:30 p. m.");
        assert_eq!(localize::format_localizable(&store, "en", &dt, "default").unwrap(), "Sun, 15 Mar 2026 14:30:00 +0000");
    }

    // Rails: Array#to_sentence and distance_of_time_in_words
    // https://guides.rubyonrails.org/v8.1/i18n.html#active-support-methods
    #[test]
    fn to_sentence_and_distance_in_words_use_default_en() {
        assert_eq!(to_sentence::<&str>(&[]), "");
        assert_eq!(to_sentence(&["apples"]), "apples");
        assert_eq!(to_sentence(&["apples", "oranges"]), "apples and oranges");
        assert_eq!(to_sentence(&["apples", "oranges", "pears"]), "apples, oranges, and pears");

        let a: crate::DateTime = "2026-03-15T10:00:00".parse().unwrap();
        let b: crate::DateTime = "2026-03-15T10:03:00".parse().unwrap();
        assert_eq!(distance_of_time_in_words(a, b, false), "3 minutes");
        let c: crate::DateTime = "2026-03-15T10:00:15".parse().unwrap();
        assert_eq!(distance_of_time_in_words(a, c, true), "less than 20 seconds");
    }

    // Rails: I18n.with_locale restores on panic
    // https://guides.rubyonrails.org/v8.1/i18n.html#managing-the-locale-across-requests
    #[test]
    fn with_locale_restores_after_panic() {
        assert_eq!(locale(), "en");
        let panicked = std::panic::catch_unwind(|| {
            let _ = with_locale("en", || panic!("boom"));
        });
        assert!(panicked.is_err());
        assert_eq!(locale(), "en");
    }

    // Rails: I18n::Railtie development file watcher reload
    // https://guides.rubyonrails.org/v8.1/i18n.html#configuring-the-load-paths-and-default-locale
    #[test]
    fn watch_mtime_reloads_modified_and_added_locale_files() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("config/locales");
        std::fs::create_dir_all(&dir).unwrap();
        let en = dir.join("en.yml");
        std::fs::write(&en, "en:\n  greeting: \"v1\"\n").unwrap();

        let mut store = Store::with_config(I18n::default(), vec![dir.clone()], ReloadMode::WatchMtime).unwrap();
        assert_eq!(store.lookup("en", "greeting").and_then(Node::as_str), Some("v1"));
        assert!(!store.is_stale_on_disk());

        // Edit existing file with different length (detected even within the same filesystem mtime tick).
        std::fs::write(&en, "en:\n  greeting: \"version two\"\n").unwrap();
        assert!(store.is_stale_on_disk());
        store.reload_from_disk().unwrap();
        assert_eq!(store.lookup("en", "greeting").and_then(Node::as_str), Some("version two"));
        assert!(!store.is_stale_on_disk());

        // Adding a new locale file also triggers reload.
        std::fs::write(dir.join("es.yml"), "es:\n  greeting: \"hola\"\n").unwrap();
        assert!(store.is_stale_on_disk());
        store.reload_from_disk().unwrap();
        assert_eq!(store.lookup("es", "greeting").and_then(Node::as_str), Some("hola"));
        assert!(!store.is_stale_on_disk());
    }
}
