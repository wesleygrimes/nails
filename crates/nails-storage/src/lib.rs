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

pub mod attached;
pub mod attachment;
pub mod blob;
pub mod config;
pub mod controllers;
pub mod disk;
#[cfg(feature = "gcs")]
pub mod gcs;
#[cfg(any(feature = "s3", feature = "gcs"))]
pub mod http;
pub mod jobs;
pub mod media;
pub mod mirror;
pub mod processing;
pub mod routes;
#[cfg(feature = "s3")]
pub mod s3;
pub mod schema;
pub mod service;
pub mod variant;
pub mod verifier;

use std::any::Any;
use std::path::Path;
use std::sync::{Arc, RwLock};

use nails::controller::Request;
use nails::error::Result;
use nails::jobs::Jobs;
use nails::record::Model;
use nails::routing::Routes;
use nails::storage::backend::StorageBackend;
use nails::storage::{Storage, StorageRouteMode};

pub use attached::{
    Attachable, AttachableInput, AttachedMany, AttachedManyRef, AttachedOne, AttachedOneRef, AttachmentChange, AttachmentChanges, AttachmentDependent,
    AttachmentMacro, AttachmentReflection, HasAttachments, PreloadedAttachment, WithAttachedMany, WithAttachedOne, lookup_reflection, register_model,
    register_model_reflections, register_named_variant,
};
pub use attachment::{Attachment, VariantRecord};
pub use blob::{Blob, CreateBlobOptions, DirectUploadBlobOptions, FixtureSet};
pub use config::{
    AnalyzeMode, DirectUploadAuthorizer, RouteResolution, ServiceEntry, StorageConfig, StorageQueues, VariantProcessor, config, configure, set_config,
};
pub use controllers::{
    BlobsProxyController, BlobsRedirectController, DirectUploadsController, DiskController, RepresentationsProxyController, RepresentationsRedirectController,
};
pub use disk::DiskService;
#[cfg(feature = "gcs")]
pub use gcs::{GcsConfig, GcsService};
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
pub fn install_with(storage: &mut Storage, configure_fn: impl FnOnce(&mut StorageConfig)) {
    let mut cfg = StorageConfig::default();
    configure_fn(&mut cfg);
    storage.backend(Arc::new(ActiveStorageBackend::new(cfg)));
}

/// [`StorageBackend`] connecting `config/storage.yml`, Active Storage tables,
/// routes, background jobs, view helpers, and CLI commands into [`nails::Application`].
pub struct ActiveStorageBackend {
    base_config: StorageConfig,
    resolved: RwLock<StorageConfig>,
}

impl ActiveStorageBackend {
    pub fn new(config: StorageConfig) -> Self {
        Self { base_config: config.clone(), resolved: RwLock::new(config) }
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
        let default_svc = match chosen.as_deref() {
            Some(name) => Some(reg.fetch(name)?),
            None => None,
        };
        install_registry(reg, default_svc);
        set_config(cfg.clone());
        *self.resolved.write().unwrap_or_else(std::sync::PoisonError::into_inner) = cfg;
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

fn run_install_migration(root: &Path) -> Result<()> {
    let migrate_dir = root.join("db/migrate");
    std::fs::create_dir_all(&migrate_dir)?;
    if std::fs::read_dir(&migrate_dir)?.flatten().any(|e| e.file_name().to_string_lossy().contains("create_active_storage_tables")) {
        println!("Active Storage migration already exists in db/migrate/");
        return Ok(());
    }
    let version = nails::now().strftime("%Y%m%d%H%M%S").to_string();
    let stem = format!("m{version}_create_active_storage_tables");
    std::fs::write(migrate_dir.join(format!("{stem}.rs")), schema::INSTALL_MIGRATION_SOURCE)?;
    println!("      create  db/migrate/{stem}.rs");

    let mod_path = migrate_dir.join("mod.rs");
    if mod_path.exists() {
        let mut contents = std::fs::read_to_string(&mod_path)?;
        let mod_decl = format!("mod {stem};");
        if !contents.contains(&mod_decl) {
            contents = format!("{mod_decl}\n{contents}");
        }
        let entry = format!("        Migration::new(\"{version}\", \"create_active_storage_tables\", {stem}::change),");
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
