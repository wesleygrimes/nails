//! Translation tree storage, YAML loading, deep merging, fallback resolution,
//! and development-mode hot reloading.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use crate::i18n::{Fallbacks, I18n, I18nError};

const DEFAULT_EN_YML: &str = include_str!("defaults/en.yml");

/// One node in the translation dictionary tree.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Node {
    Text(String),
    Seq(Vec<Option<String>>),
    Map(BTreeMap<String, Node>),
}

impl Node {
    pub(crate) fn as_str(&self) -> Option<&str> {
        match self {
            Self::Text(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub(crate) fn as_seq(&self) -> Option<&[Option<String>]> {
        match self {
            Self::Seq(items) => Some(items.as_slice()),
            _ => None,
        }
    }

    /// Deep-merges `other` into `self` (later files override earlier leaves,
    /// while nested maps merge recursively, matching `I18n::Backend::Simple`).
    pub(crate) fn deep_merge(&mut self, other: Self) {
        match (self, other) {
            (Self::Map(lhs), Self::Map(rhs)) => {
                for (k, v) in rhs {
                    match lhs.get_mut(&k) {
                        Some(existing) => existing.deep_merge(v),
                        None => {
                            lhs.insert(k, v);
                        }
                    }
                }
            }
            (slot, replacement) => *slot = replacement,
        }
    }

    /// Walks a dot-separated key path without allocating.
    pub(crate) fn get_dotted(&self, dotted: &str) -> Option<&Self> {
        let mut cur = self;
        let mut saw_any = false;
        for seg in dotted.split('.').filter(|s| !s.is_empty()) {
            saw_any = true;
            match cur {
                Self::Map(map) => cur = map.get(seg)?,
                _ => return None,
            }
        }
        saw_any.then_some(cur)
    }
}

/// Reload policy for locale files on disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReloadMode {
    Static,
    WatchMtime,
}

/// Immutable snapshot of loaded translations and active configuration.
/// Replaced atomically via `RwLock<Arc<Store>>` on boot or dev reload.
pub(crate) struct Store {
    pub(crate) config: I18n,
    pub(crate) load_paths: Vec<PathBuf>,
    pub(crate) reload_mode: ReloadMode,
    pub(crate) loaded_mtimes: BTreeMap<PathBuf, (SystemTime, u64)>,
    /// Merged dictionaries keyed by top-level locale string (`"en"`, `"pt-BR"`, ...).
    pub(crate) locales: BTreeMap<String, Node>,
}

impl Store {
    /// Standalone default store used before `Application` boots (unit tests, scripts).
    pub(crate) fn embedded_default() -> Self {
        let mut locales = BTreeMap::new();
        if let Ok(parsed) = parse_yaml_str(DEFAULT_EN_YML) {
            merge_root(&mut locales, parsed);
        }
        Self { config: I18n::default(), load_paths: Vec::new(), reload_mode: ReloadMode::Static, loaded_mtimes: BTreeMap::new(), locales }
    }

    pub(crate) fn with_config(config: I18n, load_paths: Vec<PathBuf>, reload_mode: ReloadMode) -> Result<Self, I18nError> {
        let mut store = Self { config, load_paths, reload_mode, loaded_mtimes: BTreeMap::new(), locales: BTreeMap::new() };
        store.reload_from_disk()?;
        Ok(store)
    }

    /// Loads embedded Rails 8.1 defaults, then all YAML files from `load_paths`
    /// in deterministic lexicographical order, then programmatic `extra_trees`.
    pub(crate) fn reload_from_disk(&mut self) -> Result<(), I18nError> {
        let mut locales = BTreeMap::new();
        merge_root(&mut locales, parse_yaml_str(DEFAULT_EN_YML)?);

        let files = collect_locale_files(&self.load_paths);
        let mut mtimes = BTreeMap::new();
        for file in files {
            let content = std::fs::read_to_string(&file).map_err(|e| I18nError::LoadError { path: file.clone(), message: e.to_string() })?;
            let parsed = parse_yaml_str(&content).map_err(|e| I18nError::LoadError { path: file.clone(), message: e.to_string() })?;
            merge_root(&mut locales, parsed);
            if let Ok(meta) = std::fs::metadata(&file)
                && let Ok(modified) = meta.modified()
            {
                mtimes.insert(file, (modified, meta.len()));
            }
        }
        for (loc, tree) in &self.config.extra_trees {
            merge_locale(&mut locales, loc, tree.clone());
        }

        self.locales = locales;
        self.loaded_mtimes = mtimes;
        Ok(())
    }

    pub(crate) fn is_stale_on_disk(&self) -> bool {
        if self.reload_mode != ReloadMode::WatchMtime || self.load_paths.is_empty() {
            return false;
        }
        let files = collect_locale_files(&self.load_paths);
        if files.len() != self.loaded_mtimes.len() {
            return true;
        }
        for file in files {
            let Ok(meta) = std::fs::metadata(&file) else {
                return true;
            };
            let Ok(modified) = meta.modified() else {
                return true;
            };
            if self.loaded_mtimes.get(&file) != Some(&(modified, meta.len())) {
                return true;
            }
        }
        false
    }

    pub(crate) fn available_locales(&self) -> Vec<String> {
        if let Some(configured) = &self.config.available_locales {
            return configured.clone();
        }
        self.locales.keys().cloned().collect()
    }

    pub(crate) fn locale_available(&self, locale: &str) -> bool {
        if !self.config.enforce_available_locales {
            return true;
        }
        self.available_locales().iter().any(|l| l == locale)
    }

    /// Computes the ordered locale fallback chain for `locale`, matching
    /// `I18n::Locale::Fallbacks`.
    pub(crate) fn lookup_chain(&self, locale: &str) -> Vec<String> {
        let mut chain = Vec::new();
        let mut seen = BTreeSet::new();
        let mut push = |tag: String| {
            if !tag.is_empty() && seen.insert(tag.clone()) {
                chain.push(tag);
            }
        };
        push(locale.to_string());
        match &self.config.fallbacks {
            Fallbacks::None => {}
            Fallbacks::DefaultLocale => {
                for parent in parent_tags(locale) {
                    push(parent);
                }
                push(self.config.default_locale.clone());
            }
            Fallbacks::Custom { map, defaults } => {
                for parent in parent_tags(locale) {
                    push(parent);
                }
                if let Some(targets) = map.get(locale) {
                    for target in targets {
                        push(target.clone());
                        for parent in parent_tags(target) {
                            push(parent);
                        }
                    }
                }
                for d in defaults {
                    push(d.clone());
                }
            }
        }
        chain
    }

    pub(crate) fn lookup_exact(&self, locale: &str, dotted: &str) -> Option<&Node> {
        self.locales.get(locale)?.get_dotted(dotted)
    }

    pub(crate) fn lookup(&self, locale: &str, dotted: &str) -> Option<&Node> {
        for candidate in self.lookup_chain(locale) {
            if let Some(node) = self.lookup_exact(&candidate, dotted) {
                return Some(node);
            }
        }
        None
    }
}

/// RFC 4647 language tag parent chain: `"zh-Hans-CN"` -> `["zh-Hans", "zh"]`.
fn parent_tags(locale: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = locale;
    while let Some((head, _)) = cur.rsplit_once(['-', '_']) {
        out.push(head.to_string());
        cur = head;
    }
    out
}

fn collect_locale_files(paths: &[PathBuf]) -> Vec<PathBuf> {
    fn walk(path: &Path, out: &mut Vec<PathBuf>) {
        if path.is_file() {
            if is_yaml(path) {
                out.push(path.to_path_buf());
            }
            return;
        }
        let Ok(entries) = std::fs::read_dir(path) else {
            return;
        };
        let mut children: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
        children.sort();
        for child in children {
            if child.is_dir() {
                walk(&child, out);
            } else if is_yaml(&child) {
                out.push(child);
            }
        }
    }
    let mut out = Vec::new();
    for path in paths {
        walk(path, &mut out);
    }
    out
}

fn is_yaml(path: &Path) -> bool {
    path.extension().and_then(|e| e.to_str()).is_some_and(|e| e.eq_ignore_ascii_case("yml") || e.eq_ignore_ascii_case("yaml"))
}

pub(crate) fn parse_yaml_str(source: &str) -> Result<BTreeMap<String, Node>, I18nError> {
    let value: serde_yaml::Value =
        serde_yaml::from_str(source).map_err(|e| I18nError::LoadError { path: PathBuf::from("<memory>"), message: e.to_string() })?;
    let serde_yaml::Value::Mapping(root) = value else {
        return Ok(BTreeMap::new());
    };
    let mut out = BTreeMap::new();
    for (k, v) in root {
        let Some(locale) = yaml_key_string(&k) else {
            continue;
        };
        if let Some(node) = yaml_to_node(v) {
            out.insert(locale, node);
        }
    }
    Ok(out)
}

/// Only string/number keys are kept (matching Rails' YAML warning in `en.yml`:
/// unquoted `true`/`false`/`yes`/`no` parse as booleans and are not string keys).
fn yaml_key_string(k: &serde_yaml::Value) -> Option<String> {
    match k {
        serde_yaml::Value::String(s) => Some(s.clone()),
        serde_yaml::Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn yaml_to_node(v: serde_yaml::Value) -> Option<Node> {
    match v {
        serde_yaml::Value::Null => None,
        serde_yaml::Value::String(s) => Some(Node::Text(s)),
        serde_yaml::Value::Number(n) => Some(Node::Text(n.to_string())),
        serde_yaml::Value::Bool(b) => Some(Node::Text(b.to_string())),
        serde_yaml::Value::Sequence(items) => {
            let seq = items
                .into_iter()
                .map(|item| match item {
                    serde_yaml::Value::Null => None,
                    serde_yaml::Value::String(s) => Some(s),
                    serde_yaml::Value::Number(n) => Some(n.to_string()),
                    serde_yaml::Value::Bool(b) => Some(b.to_string()),
                    other => serde_yaml::to_string(&other).ok().map(|s| s.trim().to_string()),
                })
                .collect();
            Some(Node::Seq(seq))
        }
        serde_yaml::Value::Mapping(map) => {
            let mut out = BTreeMap::new();
            for (k, val) in map {
                if let Some(key) = yaml_key_string(&k)
                    && let Some(node) = yaml_to_node(val)
                {
                    out.insert(key, node);
                }
            }
            Some(Node::Map(out))
        }
        serde_yaml::Value::Tagged(tagged) => yaml_to_node(tagged.value),
    }
}

pub(crate) fn merge_root(target: &mut BTreeMap<String, Node>, incoming: BTreeMap<String, Node>) {
    for (locale, node) in incoming {
        merge_locale(target, &locale, node);
    }
}

pub(crate) fn merge_locale(target: &mut BTreeMap<String, Node>, locale: &str, node: Node) {
    match target.get_mut(locale) {
        Some(existing) => existing.deep_merge(node),
        None => {
            target.insert(locale.to_string(), node);
        }
    }
}
