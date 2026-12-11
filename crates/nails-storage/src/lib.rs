//! Active Storage for Nails: model attachments (`#[has_one_attached]` / `#[has_many_attached]`),
//! `Disk`, `Mirror`, `S3`, and `GCS` services, pure-Rust `image` variants and analysis,
//! pluggable `Previewer` / `Analyzer` / `Transformer` traits, streaming/redirect controllers,
//! direct uploads, and background jobs.
//!
//! Install in `src/lib.rs`:
//! ```ignore
//! nails::Application::new("blog")
//!     .storage(nails_storage::install)
//! ```

extern crate self as nails_storage;

mod attached;
mod attachment;
mod blob;
mod config;
mod controllers;
mod disk;
#[cfg(feature = "gcs")]
mod gcs;
#[cfg(any(feature = "s3", feature = "gcs"))]
mod http;
mod jobs;
pub mod media;
mod mirror;
pub mod processing;
mod routes;
#[cfg(feature = "s3")]
mod s3;
pub mod schema;
mod service;
mod variant;
mod verifier;

use std::any::Any;
use std::path::Path;
use std::sync::{Arc, OnceLock, RwLock};

use nails::controller::Request;
use nails::error::Result;
use nails::jobs::Jobs;
use nails::record::Model;
use nails::routing::Routes;
use nails::storage::backend::{StorageBackend, active_backend};
use nails::storage::{Storage, StorageRouteMode};

pub use attached::{
    Attachable, AttachableInput, AttachedMany, AttachedManyRef, AttachedOne, AttachedOneRef, AttachmentDependent, AttachmentMacro, AttachmentReflection,
    HasAttachments, PreloadedAttachment, WithAttachedMany, WithAttachedOne, lookup_reflection, register_named_variant,
};
pub use attachment::{Attachment, VariantRecord};
pub use blob::{Blob, CreateBlobOptions, DirectUploadBlobOptions, FixtureSet};
pub use config::{
    AnalyzeMode, DirectUploadAuthorizer, RouteResolution, ServiceEntry, StorageConfig, StorageQueues, VariantProcessor, config, configure, parse_storage_yaml,
    set_config,
};
pub use disk::DiskService;
#[cfg(feature = "gcs")]
pub use gcs::{GcsConfig, GcsService, SignedUrlV2Params};
pub use jobs::{AnalyzeJob, CreateVariantsJob, MirrorJob, PurgeJob, SyncMetadataJob, TransformJob};
pub use media::{DigestType, Filename};
pub use mirror::MirrorService;
pub use processing::{Analyzer, ImageAnalyzer, ImageTransformer, NullAnalyzer, NullTransformer, Previewer, Transformer, TransformerFactory};
pub use routes::{
    RouteUrlOptions, rails_blob_path, rails_blob_url, rails_direct_uploads_path, rails_preview_path, rails_representation_path, rails_representation_url,
    rails_storage_proxy_path, rails_storage_proxy_url, rails_storage_redirect_path, rails_storage_redirect_url, rails_variant_path, rails_variant_proxy_path,
    rails_variant_redirect_path,
};
#[cfg(feature = "s3")]
pub use s3::{S3Config, S3Service};
pub use service::{
    DirectUploadOptions, OpenOptions, Service, ServiceConfigurator, ServiceMetadata, ServiceRegistry, UploadOptions, UrlOptions, default_service,
    fetch_service, install_registry, registry, set_default_service,
};
pub use variant::{NamedVariant, Preview, ProcessMode, Representation, Transformations, Variant, Variation, VariationInput};
pub use verifier::{MessageVerifier, UrlHostOptions, current_base_url, current_url_options, set_current_url_options, set_verifier, verifier, with_url_options};

/// Runtime hooks called by `#[nails::model]`'s `#[has_one_attached]` / `#[has_many_attached]` codegen.
#[doc(hidden)]
pub mod __private {
    pub use inventory;

    pub use crate::attached::{
        AttachmentChanges, ModelReflectionRegistration, analyze_all, assign_from_params, destroy_all_attachments, into_optional_service_name, load_attachment,
        load_attachments, load_blob, load_blobs, save_all, set_many, set_one, take_uploads, upload_pending,
    };
}

/// Common imports for models and controllers (`use nails_storage::prelude::*;`).
pub mod prelude {
    pub use crate::{
        AnalyzeMode, Attachable, AttachableInput, AttachedMany, AttachedManyRef, AttachedOne, AttachedOneRef, Attachment, Blob, CreateBlobOptions,
        DirectUploadBlobOptions, Filename, FixtureSet, NamedVariant, Preview, ProcessMode, Representation, RouteUrlOptions, Service, StorageConfig,
        Transformations, Variant, VariantProcessor, VariantRecord, Variation, VariationInput, rails_blob_path, rails_blob_url, rails_representation_path,
        rails_representation_url, rails_storage_proxy_path, rails_storage_proxy_url, rails_storage_redirect_path, rails_storage_redirect_url,
        rails_variant_path, rails_variant_proxy_path, rails_variant_redirect_path,
    };
}

/// Installs [`ActiveStorageBackend`] with default [`StorageConfig`].
pub fn install(storage: &mut Storage) {
    storage.backend(Arc::new(ActiveStorageBackend::new(StorageConfig::default())));
}

/// Like [`install`], with a closure to customize [`StorageConfig`].
pub fn install_with(storage: &mut Storage, configure_fn: impl FnOnce(StorageConfig) -> StorageConfig) {
    let cfg = configure_fn(StorageConfig::default());
    storage.backend(Arc::new(ActiveStorageBackend::new(cfg)));
}

/// Unified runtime state owned by [`ActiveStorageBackend`] (or the standalone fallback
/// when Active Storage APIs are used outside a booted [`nails::Application`]).
pub(crate) struct StorageRuntime {
    pub config: StorageConfig,
    pub registry: Arc<ServiceRegistry>,
    pub verifier: Option<MessageVerifier>,
}

impl StorageRuntime {
    fn from_config(config: StorageConfig) -> Self {
        let registry = Arc::new(ServiceRegistry::new(config.service_configurations.clone()));
        Self { config, registry, verifier: None }
    }
}

fn fallback_runtime() -> &'static RwLock<StorageRuntime> {
    static FALLBACK: OnceLock<RwLock<StorageRuntime>> = OnceLock::new();
    FALLBACK.get_or_init(|| RwLock::new(StorageRuntime::from_config(StorageConfig::default())))
}

pub(crate) fn with_runtime<R>(f: impl FnOnce(&StorageRuntime) -> R) -> R {
    if let Some(backend) = active_backend()
        && let Some(as_backend) = backend.as_any().downcast_ref::<ActiveStorageBackend>()
    {
        let guard = as_backend.runtime.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        return f(&guard);
    }
    let guard = fallback_runtime().read().unwrap_or_else(std::sync::PoisonError::into_inner);
    f(&guard)
}

pub(crate) fn with_runtime_mut<R>(f: impl FnOnce(&mut StorageRuntime) -> R) -> R {
    if let Some(backend) = active_backend()
        && let Some(as_backend) = backend.as_any().downcast_ref::<ActiveStorageBackend>()
    {
        let mut guard = as_backend.runtime.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        return f(&mut guard);
    }
    let mut guard = fallback_runtime().write().unwrap_or_else(std::sync::PoisonError::into_inner);
    f(&mut guard)
}

/// [`StorageBackend`] connecting `config/storage.yml`, Active Storage tables,
/// routes, background jobs, view helpers, and CLI commands into [`nails::Application`].
pub struct ActiveStorageBackend {
    base_config: StorageConfig,
    runtime: RwLock<StorageRuntime>,
}

impl std::fmt::Debug for ActiveStorageBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let rt = self.runtime.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        f.debug_struct("ActiveStorageBackend").field("config", &rt.config).field("registry", &rt.registry).finish_non_exhaustive()
    }
}

impl ActiveStorageBackend {
    pub fn new(config: StorageConfig) -> Self {
        let runtime = StorageRuntime::from_config(config.clone());
        Self { base_config: config, runtime: RwLock::new(runtime) }
    }
}

impl StorageBackend for ActiveStorageBackend {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn configure_for_env(&self, root: &Path, env: &str, for_test: bool) -> Result<()> {
        let mut cfg = self.base_config.clone();
        if let Some(yaml_services) = StorageConfig::load_yaml_file(root, env)? {
            for (name, entry) in yaml_services {
                cfg.service_configurations.entry(name).or_insert(entry);
            }
        }
        if cfg.service_configurations.is_empty() {
            let dir = if for_test { root.join("tmp/storage") } else { root.join("storage") };
            let name = if for_test { "test" } else { "local" };
            cfg = cfg.add_disk_service(name, dir, false);
        }
        let chosen = std::env::var("NAILS_STORAGE_SERVICE").ok().filter(|s| !s.is_empty()).or_else(|| cfg.service.clone()).or_else(|| {
            if for_test && cfg.service_configurations.contains_key("test") {
                Some("test".into())
            } else if cfg.service_configurations.contains_key(env) {
                Some(env.to_string())
            } else if cfg.service_configurations.contains_key("local") {
                Some("local".into())
            } else {
                cfg.service_configurations.keys().next().cloned()
            }
        });
        cfg.service.clone_from(&chosen);

        let reg = Arc::new(ServiceRegistry::new(cfg.service_configurations.clone()));
        if let Some(name) = chosen.as_deref() {
            // Eagerly validate and instantiate the selected default service on boot.
            let _ = reg.fetch(name)?;
        }
        *self.runtime.write().unwrap_or_else(std::sync::PoisonError::into_inner) = StorageRuntime { config: cfg, registry: reg, verifier: None };
        Ok(())
    }

    fn prepare_schema(&self) -> Result<()> {
        schema::ensure_tables()
    }

    fn register_jobs(&self, jobs: &mut Jobs) {
        jobs::register_jobs(jobs);
    }

    fn draw_routes(&self, routes: &mut Routes) {
        routes::draw_routes(routes);
    }

    fn run_command(&self, command: &str, _args: &[String], root: &Path, _env: &str) -> Option<Result<()>> {
        match command {
            "storage:status" => Some(run_status()),
            "active_storage:install" => Some(run_install_migration(root)),
            _ => None,
        }
    }

    fn on_request_start(&self, request: &Request) {
        set_current_url_options(Some(resolve_trusted_url_options(request)));
    }

    fn on_request_end(&self) {
        set_current_url_options(None);
    }

    fn direct_uploads_path(&self) -> Option<String> {
        let cfg = config();
        (cfg.draw_routes && cfg.draw_direct_upload_route).then(rails_direct_uploads_path)
    }

    fn multiple_file_field_include_hidden(&self) -> bool {
        config().multiple_file_field_include_hidden
    }

    fn resolve_view_path(
        &self,
        value: &minijinja::Value,
        mode: StorageRouteMode,
        disposition: Option<&str>,
        expires_in_secs: Option<u64>,
    ) -> Option<std::result::Result<String, String>> {
        routes::resolve_view_path(value, mode, disposition, expires_in_secs)
    }
}

fn is_valid_host_chars(host: &str) -> bool {
    !host.is_empty() && host.len() <= 253 && host.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'[' | b']' | b':'))
}

fn strip_host_port(value: &str) -> (&str, Option<u16>) {
    if let Some(end) = value.strip_prefix('[').and_then(|s| s.find(']')) {
        let host = &value[..=end + 1];
        let port = value[end + 2..].strip_prefix(':').and_then(|p| p.parse::<u16>().ok());
        (host, port)
    } else if let Some((h, p)) = value.rsplit_once(':')
        && let Ok(port) = p.parse::<u16>()
    {
        (h, Some(port))
    } else {
        (value, None)
    }
}

fn host_is_allowed(host: &str, app: Option<&nails::app::AppState>) -> bool {
    if !is_valid_host_chars(host) {
        return false;
    }
    let (host, _) = strip_host_port(host);
    let cfg_hosts = config().allowed_hosts;
    let env_hosts: Vec<String> =
        std::env::var("NAILS_ALLOWED_HOSTS").unwrap_or_default().split(',').map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect();
    let enforce = !cfg_hosts.is_empty() || !env_hosts.is_empty() || app.is_some_and(|a| a.env == "production");
    if !enforce {
        return true;
    }
    let matches_entry = |entry: &str| {
        let (entry_host, _) = strip_host_port(entry);
        if let Some(suffix) = entry_host.strip_prefix('.') {
            host.eq_ignore_ascii_case(suffix) || host.to_ascii_lowercase().ends_with(&entry_host.to_ascii_lowercase())
        } else {
            host.eq_ignore_ascii_case(entry_host)
        }
    };
    if cfg_hosts.iter().any(|h| matches_entry(h)) || env_hosts.iter().any(|h| matches_entry(h)) {
        return true;
    }
    app.is_some_and(|a| matches_entry(&a.default_host))
}

fn resolve_trusted_url_options(request: &Request) -> UrlHostOptions {
    let app = nails::app::current();
    if let Some(host) = request.host()
        && host_is_allowed(host, app.map(Arc::as_ref))
    {
        return UrlHostOptions { protocol: request.protocol().to_string(), host: host.to_string(), port: request.port() };
    }
    if let Some(app) = app {
        let (host, port) = strip_host_port(&app.default_host);
        return UrlHostOptions { protocol: app.default_protocol.clone(), host: host.to_string(), port };
    }
    UrlHostOptions { protocol: "http".into(), host: "localhost".into(), port: Some(3000) }
}

fn run_status() -> Result<()> {
    let cfg = config();
    let tables_exist = nails::record::with_connection(|c| c.table_exists("active_storage_blobs"))?;
    println!("Active Storage status:");
    println!("  service:           {}", cfg.service.as_deref().unwrap_or("(none)"));
    println!("  services:          {}", registry().names().join(", "));
    println!("  variant_processor: {:?}", cfg.variant_processor);
    if !tables_exist {
        println!("  tables:            not created (run `nails active_storage:install` and `nails db:migrate`)");
        return Ok(());
    }
    let blobs = Blob::count()?;
    let attachments = Attachment::count()?;
    let variants = VariantRecord::count()?;
    let unattached = Blob::unattached().count()?;
    println!("  blobs:             {blobs} ({unattached} unattached)");
    println!("  attachments:       {attachments}");
    println!("  variant_records:   {variants}");
    Ok(())
}

fn next_migration_version(migrate_dir: &Path) -> String {
    let mut ts: u64 = nails::now().strftime("%Y%m%d%H%M%S").to_string().parse().unwrap_or(1);
    let max_existing = std::fs::read_dir(migrate_dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            let trimmed = name.strip_prefix('m').unwrap_or(&name);
            let digits = trimmed.split('_').next()?;
            digits.parse::<u64>().ok()
        })
        .max();
    if let Some(max_v) = max_existing
        && ts <= max_v
    {
        ts = max_v.saturating_add(1);
    }
    ts.to_string()
}

fn run_install_migration(root: &Path) -> Result<()> {
    let migrate_dir = root.join("db/migrate");
    std::fs::create_dir_all(&migrate_dir)?;
    if std::fs::read_dir(&migrate_dir)?.flatten().any(|e| e.file_name().to_string_lossy().contains("create_active_storage_tables")) {
        println!("Active Storage migration already exists in db/migrate/");
        return Ok(());
    }
    let version = next_migration_version(&migrate_dir);
    let filename = format!("{version}_create_active_storage_tables.rs");
    let mod_name = format!("m{version}_create_active_storage_tables");
    std::fs::write(migrate_dir.join(&filename), schema::INSTALL_MIGRATION_SOURCE)?;
    println!("      create  db/migrate/{filename}");

    let mod_path = migrate_dir.join("mod.rs");
    if mod_path.exists() {
        let mut contents = std::fs::read_to_string(&mod_path)?;
        let mod_decl = format!("#[path = \"{filename}\"]\nmod {mod_name};");
        if !contents.contains(&mod_decl) {
            contents = format!("{mod_decl}\n{contents}");
        }
        let entry = format!("        Migration::new(\"{version}\", \"CreateActiveStorageTables\", {mod_name}::change),");
        if !contents.contains(&entry)
            && let Some(idx) = contents.rfind(']')
        {
            contents.insert_str(idx, &format!("{entry}\n    "));
        }
        std::fs::write(&mod_path, contents)?;
        println!("      update  db/migrate/mod.rs");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn next_migration_version_advances_past_existing_migrations_in_same_second() {
        let dir = tempfile::tempdir().unwrap();
        let now_str = nails::now().strftime("%Y%m%d%H%M%S").to_string();
        let now_num: u64 = now_str.parse().unwrap();
        let future = now_num + 5;
        std::fs::write(dir.path().join(format!("{future}_create_comments.rs")), "").unwrap();
        assert_eq!(next_migration_version(dir.path()), (future + 1).to_string());
    }

    #[test]
    fn install_migration_uses_digit_prefixed_filename_and_updates_mod() {
        let root = tempfile::tempdir().unwrap();
        let migrate_dir = root.path().join("db/migrate");
        std::fs::create_dir_all(&migrate_dir).unwrap();
        let now_num: u64 = nails::now().strftime("%Y%m%d%H%M%S").to_string().parse().unwrap();
        let existing = now_num + 10;
        std::fs::write(migrate_dir.join(format!("{existing}_create_posts.rs")), "").unwrap();
        std::fs::write(migrate_dir.join("mod.rs"), "use nails::Migration;\n\npub fn all() -> Vec<Migration> {\n    vec![\n    ]\n}\n").unwrap();

        run_install_migration(root.path()).unwrap();

        let expected_version = (existing + 1).to_string();
        let expected_file = format!("{expected_version}_create_active_storage_tables.rs");
        assert!(migrate_dir.join(&expected_file).exists());
        let mod_rs = std::fs::read_to_string(migrate_dir.join("mod.rs")).unwrap();
        assert!(mod_rs.contains(&format!("#[path = \"{expected_file}\"]")));
        assert!(mod_rs.contains(&format!("mod m{expected_version}_create_active_storage_tables;")));
        assert!(mod_rs.contains(&format!(
            "Migration::new(\"{expected_version}\", \"CreateActiveStorageTables\", m{expected_version}_create_active_storage_tables::change),"
        )));
    }
}
