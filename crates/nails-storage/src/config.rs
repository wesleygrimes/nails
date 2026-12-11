//! Active Storage runtime configuration (`config/storage.yml` and global settings).

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use nails::error::{Error, Result};
use nails::storage::StorageError;
use serde_json::Value as Json;

use crate::processing::{Analyzer, Previewer, TransformerFactory, default_analyzers};

/// When newly attached blobs are analyzed (`config.active_storage.analyze`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AnalyzeMode {
    #[default]
    Later,
    Immediately,
    Lazily,
}

/// How view helpers resolve attachments to routes (`config.active_storage.resolve_model_to_route`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RouteResolution {
    #[default]
    Redirect,
    Proxy,
}

/// Configured image variant transformer (`config.active_storage.variant_processor`).
#[derive(Clone, Default)]
pub enum VariantProcessor {
    /// Pure-Rust `image` crate (default; zero external binaries).
    #[default]
    Image,
    /// Pass-through (`NullTransformer`) — disables variant transformations.
    Disabled,
    /// Application-supplied custom transformer factory.
    Custom(Arc<dyn TransformerFactory>),
}

impl std::fmt::Debug for VariantProcessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Image => f.write_str("Image"),
            Self::Disabled => f.write_str("Disabled"),
            Self::Custom(_) => f.write_str("Custom"),
        }
    }
}

impl PartialEq for VariantProcessor {
    fn eq(&self, other: &Self) -> bool {
        matches!((self, other), (Self::Image, Self::Image) | (Self::Disabled, Self::Disabled))
    }
}

/// Queue names for Active Storage background jobs (`config.active_storage.queues`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StorageQueues {
    pub analysis: Option<String>,
    pub purge: Option<String>,
    pub mirror: Option<String>,
    pub transform: Option<String>,
    pub sync_metadata: Option<String>,
}

/// One named service entry parsed from `config/storage.yml`.
#[derive(Clone, Debug, PartialEq)]
pub struct ServiceEntry {
    pub service: String,
    pub options: BTreeMap<String, Json>,
}

/// Authorization hook invoked before `POST /rails/active_storage/direct_uploads`.
/// Return `Ok(None)` to allow the request or `Ok(Some(response))` (e.g. `c.head(401)`) to reject it.
pub type DirectUploadAuthorizer = Arc<dyn Fn(&mut nails::Ctx) -> Result<Option<nails::Response>> + Send + Sync>;

/// Active Storage runtime configuration.
#[expect(clippy::struct_excessive_bools, reason = "mirrors Rails config.active_storage boolean flags")]
#[derive(Clone)]
pub struct StorageConfig {
    pub service: Option<String>,
    pub service_configurations: BTreeMap<String, ServiceEntry>,
    pub variant_processor: VariantProcessor,
    pub analyzers: Vec<Arc<dyn Analyzer>>,
    pub previewers: Vec<Arc<dyn Previewer>>,
    pub analyze: AnalyzeMode,
    pub queues: StorageQueues,
    pub variable_content_types: Vec<String>,
    pub web_image_content_types: Vec<String>,
    pub binary_content_type: String,
    pub content_types_to_serve_as_binary: Vec<String>,
    pub content_types_allowed_inline: Vec<String>,
    pub streaming_chunk_max_size: usize,
    pub streaming_max_ranges: usize,
    pub max_direct_upload_size: i64,
    pub max_metadata_bytes: usize,
    pub max_filename_bytes: usize,
    pub max_image_dimension: u32,
    pub max_image_decode_bytes: u64,
    pub allowed_hosts: Vec<String>,
    pub direct_upload_authorizer: Option<DirectUploadAuthorizer>,
    pub allow_attaching_blob_signed_ids: bool,
    pub service_urls_expire_in: Duration,
    pub urls_expire_in: Option<Duration>,
    pub touch_attachment_records: bool,
    pub routes_prefix: String,
    pub draw_routes: bool,
    pub draw_direct_upload_route: bool,
    pub resolve_model_to_route: RouteResolution,
    pub s3_public_uploads_via_acl: bool,
    pub multiple_file_field_include_hidden: bool,
}

impl std::fmt::Debug for StorageConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StorageConfig")
            .field("service", &self.service)
            .field("services", &self.service_configurations.keys().collect::<Vec<_>>())
            .field("variant_processor", &self.variant_processor)
            .field("analyzers_count", &self.analyzers.len())
            .field("previewers_count", &self.previewers.len())
            .field("analyze", &self.analyze)
            .field("queues", &self.queues)
            .field("max_direct_upload_size", &self.max_direct_upload_size)
            .field("allowed_hosts", &self.allowed_hosts)
            .field("has_direct_upload_authorizer", &self.direct_upload_authorizer.is_some())
            .finish_non_exhaustive()
    }
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            service: None,
            service_configurations: BTreeMap::new(),
            variant_processor: VariantProcessor::Image,
            analyzers: default_analyzers(),
            previewers: Vec::new(),
            analyze: AnalyzeMode::Later,
            queues: StorageQueues::default(),
            variable_content_types: strings(&["image/png", "image/gif", "image/jpeg", "image/tiff", "image/bmp", "image/vnd.microsoft.icon", "image/webp"]),
            web_image_content_types: strings(&["image/png", "image/jpeg", "image/gif", "image/webp"]),
            binary_content_type: "application/octet-stream".into(),
            content_types_to_serve_as_binary: strings(&[
                "text/html",
                "image/svg+xml",
                "application/postscript",
                "application/x-shockwave-flash",
                "text/xml",
                "application/xml",
                "application/xhtml+xml",
                "application/mathml+xml",
                "text/cache-manifest",
            ]),
            content_types_allowed_inline: strings(&[
                "image/webp",
                "image/avif",
                "image/png",
                "image/gif",
                "image/jpeg",
                "image/tiff",
                "image/bmp",
                "image/vnd.adobe.photoshop",
                "image/vnd.microsoft.icon",
                "application/pdf",
            ]),
            streaming_chunk_max_size: 100 * 1024 * 1024,
            streaming_max_ranges: 1,
            max_direct_upload_size: 5 * 1024 * 1024 * 1024,
            max_metadata_bytes: 16 * 1024,
            max_filename_bytes: 1024,
            max_image_dimension: 16_384,
            max_image_decode_bytes: 128 * 1024 * 1024,
            allowed_hosts: Vec::new(),
            direct_upload_authorizer: None,
            allow_attaching_blob_signed_ids: true,
            service_urls_expire_in: Duration::from_mins(5),
            urls_expire_in: None,
            touch_attachment_records: true,
            routes_prefix: "/rails/active_storage".into(),
            draw_routes: true,
            draw_direct_upload_route: true,
            resolve_model_to_route: RouteResolution::Redirect,
            s3_public_uploads_via_acl: true,
            multiple_file_field_include_hidden: true,
        }
    }
}

impl StorageConfig {
    pub fn service(mut self, name: impl Into<String>) -> Self {
        self.service = Some(name.into());
        self
    }

    pub fn variant_processor(mut self, processor: VariantProcessor) -> Self {
        self.variant_processor = processor;
        self
    }

    pub fn add_service(mut self, name: impl Into<String>, service: impl Into<String>, options: BTreeMap<String, Json>) -> Self {
        self.service_configurations.insert(name.into(), ServiceEntry { service: service.into(), options });
        self
    }

    pub fn add_disk_service(self, name: impl Into<String>, root: impl AsRef<Path>, public: bool) -> Self {
        let mut opts = BTreeMap::new();
        opts.insert("root".into(), Json::String(root.as_ref().to_string_lossy().into_owned()));
        opts.insert("public".into(), Json::Bool(public));
        self.add_service(name, "Disk", opts)
    }

    pub fn authorize_direct_uploads(mut self, f: impl Fn(&mut nails::Ctx) -> Result<Option<nails::Response>> + Send + Sync + 'static) -> Self {
        self.direct_upload_authorizer = Some(Arc::new(f));
        self
    }

    pub fn allowed_hosts(mut self, hosts: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.allowed_hosts = hosts.into_iter().map(Into::into).collect();
        self
    }

    /// Loads `config/storage/{env}.yml` (or `config/storage.yml`) relative to `root`.
    pub fn load_yaml_file(root: &Path, env: &str) -> Result<Option<BTreeMap<String, ServiceEntry>>> {
        let env_path = root.join(format!("config/storage/{env}.yml"));
        let path = if env_path.exists() { env_path } else { root.join("config/storage.yml") };
        if !path.exists() {
            return Ok(None);
        }
        let raw = std::fs::read_to_string(&path).map_err(|e| Error::Storage(StorageError::Configuration(format!("{}: {e}", path.display()))))?;
        Ok(Some(parse_storage_yaml(&raw, root)?))
    }
}

/// Parses `config/storage.yml`, expanding `${VAR}` / `${VAR:-default}` on parsed string
/// values (never on raw YAML text) and resolving relative `root:` paths.
pub fn parse_storage_yaml(raw: &str, root: &Path) -> Result<BTreeMap<String, ServiceEntry>> {
    let mut doc: serde_yaml::Value =
        serde_yaml::from_str(raw).map_err(|e| Error::Storage(StorageError::Configuration(format!("parsing config/storage.yml: {e}"))))?;
    expand_yaml_values(&mut doc);
    let Some(mapping) = doc.as_mapping() else {
        return Ok(BTreeMap::new());
    };
    let mut entries = BTreeMap::new();
    for (k, v) in mapping {
        let Some(name) = k.as_str() else { continue };
        let json_val = serde_json::to_value(v).map_err(|e| Error::Storage(StorageError::Configuration(format!("converting storage config '{name}': {e}"))))?;
        let Some(obj) = json_val.as_object() else { continue };
        let Some(service) = obj.get("service").and_then(Json::as_str).map(str::to_string) else { continue };
        let mut options = BTreeMap::new();
        for (ok, ov) in obj {
            if ok == "service" {
                continue;
            }
            if ok == "root"
                && let Some(rel) = ov.as_str()
            {
                let p = Path::new(rel);
                let resolved = if p.is_absolute() { p.to_path_buf() } else { root.join(p) };
                options.insert(ok.clone(), Json::String(resolved.to_string_lossy().into_owned()));
            } else {
                options.insert(ok.clone(), ov.clone());
            }
        }
        entries.insert(name.to_string(), ServiceEntry { service, options });
    }
    Ok(entries)
}

fn expand_yaml_values(val: &mut serde_yaml::Value) {
    match val {
        serde_yaml::Value::String(s) => *s = expand_env_vars(s),
        serde_yaml::Value::Sequence(seq) => {
            for item in seq {
                expand_yaml_values(item);
            }
        }
        serde_yaml::Value::Mapping(map) => {
            for (_, v) in map.iter_mut() {
                expand_yaml_values(v);
            }
        }
        _ => {}
    }
}

fn expand_env_vars(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(idx) = rest.find("${") {
        out.push_str(&rest[..idx]);
        let after = &rest[idx + 2..];
        if let Some(end) = after.find('}') {
            let expr = &after[..end];
            let (var, default) = expr.split_once(":-").map_or((expr, None), |(v, d)| (v, Some(d)));
            let val = std::env::var(var).ok().filter(|v| !v.is_empty()).or_else(|| default.map(str::to_string)).unwrap_or_default();
            out.push_str(&val);
            rest = &after[end + 1..];
        } else {
            out.push_str("${");
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| (*s).to_string()).collect()
}

pub fn config() -> StorageConfig {
    crate::with_runtime(|rt| rt.config.clone())
}

pub fn set_config(cfg: StorageConfig) {
    crate::with_runtime_mut(|rt| rt.config = cfg);
}

pub fn configure(f: impl FnOnce(&mut StorageConfig)) {
    crate::with_runtime_mut(|rt| f(&mut rt.config));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_storage_yaml_expands_env_in_string_leaves_without_yaml_injection() {
        let yaml = r#"
s3_test:
  service: S3
  bucket: my-bucket
  secret_access_key: "${NAILS_TEST_STORAGE_YAML_SECRET:-a: b # not a comment\ninjected: true}"
"#;
        let parsed = parse_storage_yaml(yaml, Path::new("/tmp")).unwrap();
        let entry = &parsed["s3_test"];
        assert_eq!(entry.service, "S3");
        assert!(!entry.options.contains_key("injected"), "env expansion must not inject sibling YAML keys");
        assert_eq!(entry.options["secret_access_key"].as_str(), Some("a: b # not a comment\ninjected: true"));
    }
}
