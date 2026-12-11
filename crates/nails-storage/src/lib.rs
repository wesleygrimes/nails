//! Active Storage for [Nails](https://github.com/wesleygrimes/nails):
//! model attachments (`#[has_one_attached]` and `#[has_many_attached]`),
//! `Disk`, `Mirror`, `S3`, and `GCS` services, pure-Rust `image` / `ImageMagick`
//! / libvips variants, analyzers, previewers, direct uploads, and streaming
//! controllers.
//!
//! Install in `src/lib.rs`:
//! ```ignore
//! Application::new("blog")
//!     .storage(nails_storage::install)
//!     .routes(routes::draw)
//!     .migrations(migrations::all())
//! ```

extern crate self as nails_storage;

pub mod analyzer;
pub mod attached;
pub mod checksum;
pub mod config;
pub mod controllers;
pub mod current;
pub mod filename;
pub mod fixture_set;
pub mod jobs;
pub mod js;
pub mod log;
pub mod mime;
pub mod models;
pub mod previewer;
pub mod routes;
pub mod schema;
pub mod service;
pub mod streaming;
pub mod transformers;
pub mod verifier;

use std::any::Any;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, RwLock};

use nails::controller::Request;
use nails::error::Result;
use nails::jobs::Jobs;
use nails::record::Model;
use nails::routing::Routes;
use nails::storage::backend::StorageBackend;
use nails::storage::{Storage, StorageRouteMode};

pub use analyzer::{Analyzer, AudioAnalyzer, ImageAnalyzer, ImageMagickAnalyzer, NullAnalyzer, VideoAnalyzer, VipsAnalyzer};
pub use attached::{
    Attachable, AttachableInput, AttachedMany, AttachedManyRef, AttachedOne, AttachedOneRef, AttachmentChange, AttachmentChanges, AttachmentDependent,
    AttachmentMacro, AttachmentReflection, HasAttachments, WithAttachedMany, WithAttachedOne, lookup_reflection, register_model_reflections,
    register_named_variant,
};
pub use checksum::DigestType;
pub use config::{AnalyzeMode, RouteResolution, ServiceEntry, StorageConfig, StorageQueues, VariantProcessor, config, configure, set_config};
pub use current::{Current, UrlOptions as CurrentUrlOptions};
pub use filename::Filename;
pub use fixture_set::FixtureSet;
pub use jobs::{AnalyzeJob, CreateVariantsJob, MirrorJob, PreviewImageJob, PurgeJob, SyncMetadataJob, TransformJob};
pub use models::{
    Attachment, Blob, BlobVariant, CreateBlobOptions, DirectUploadBlobOptions, NamedVariant, Preview, ProcessMode, Representation, Transformations, Variant,
    VariantRecord, VariantWithRecord, Variation, VariationInput,
};
pub use previewer::{MuPdfPreviewer, PopplerPdfPreviewer, Previewer, VideoPreviewer};
pub use routes::{
    RouteUrlOptions, rails_blob_path, rails_blob_url, rails_direct_uploads_path, rails_preview_path, rails_representation_path, rails_representation_url,
    rails_storage_proxy_path, rails_storage_proxy_url, rails_storage_redirect_path, rails_storage_redirect_url, rails_variant_path, rails_variant_proxy_path,
    rails_variant_redirect_path,
};
pub use service::{
    DirectUploadOptions, DiskService, MirrorService, OpenOptions, Service, ServiceConfigurator, ServiceMetadata, ServiceRegistry, UploadOptions, UrlOptions,
    default_service, fetch_service, install_registry, registry, set_default_service,
};
#[cfg(feature = "gcs")]
pub use service::{GcsConfig, GcsService};
#[cfg(feature = "s3")]
pub use service::{S3Config, S3Service};
pub use transformers::{ImageMagickTransformer, ImageTransformer, NullTransformer, Transformer, TransformerFactory, VipsTransformer};
pub use verifier::{MessageVerifier, set_verifier, verifier};

/// Common imports for models and controllers (`use nails_storage::prelude::*;`).
pub mod prelude {
    pub use crate::{
        AnalyzeMode, Attachable, AttachableInput, AttachedMany, AttachedManyRef, AttachedOne, AttachedOneRef, Attachment, Blob, BlobVariant, CreateBlobOptions,
        DirectUploadBlobOptions, Filename, FixtureSet, NamedVariant, Preview, ProcessMode, Representation, RouteUrlOptions, Service, StorageConfig,
        Transformations, Variant, VariantProcessor, VariantRecord, Variation, VariationInput, rails_blob_path, rails_blob_url, rails_representation_path,
        rails_representation_url, rails_storage_proxy_path, rails_storage_proxy_url, rails_storage_redirect_path, rails_storage_redirect_url,
        rails_variant_path, rails_variant_proxy_path, rails_variant_redirect_path,
    };
}

/// Installs [`ActiveStorageBackend`] with default [`StorageConfig`] onto `storage`.
///
/// At boot, loads `config/storage/{env}.yml` or `config/storage.yml` when present;
/// otherwise configures a local `DiskService` under `storage/` (or `tmp/storage` in test).
pub fn install(storage: &mut Storage) {
    storage.backend(Arc::new(ActiveStorageBackend::new(StorageConfig::default())));
}

/// Like [`install`], with a closure to customize [`StorageConfig`].
pub fn install_with(storage: &mut Storage, configure_fn: impl FnOnce(&mut StorageConfig)) {
    let mut cfg = StorageConfig::default();
    configure_fn(&mut cfg);
    storage.backend(Arc::new(ActiveStorageBackend::new(cfg)));
}

/// [`StorageBackend`] wiring `config/storage.yml`, Active Storage tables,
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
            let default_dir = if for_test { root.join("tmp/storage") } else { root.join("storage") };
            let name = if for_test { "test" } else { "local" };
            cfg = cfg.add_disk_service(name, default_dir, false);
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
        routes::draw(routes);
    }

    fn run_command(&self, command: &str, _args: &[String], root: &Path, _env: &str) -> Option<Result<()>> {
        match command {
            "storage:status" => Some(run_status()),
            "active_storage:install" => Some(run_install_migration(root)),
            _ => None,
        }
    }

    fn on_request_start(&self, request: &Request) {
        Current::set_url_options(Some(CurrentUrlOptions::from_request(request)));
    }

    fn on_request_end(&self) {
        Current::reset();
    }

    fn direct_uploads_path(&self) -> Option<String> {
        let cfg = config();
        (cfg.draw_routes && cfg.draw_direct_upload_route).then(routes::rails_direct_uploads_path)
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

fn run_status() -> Result<()> {
    let cfg = config();
    let blobs = Blob::count().unwrap_or(0);
    let attachments = Attachment::count().unwrap_or(0);
    let variants = VariantRecord::count().unwrap_or(0);
    let unattached = Blob::unattached().count().unwrap_or(0);
    println!("Active Storage status:");
    println!("  service:           {}", cfg.service.as_deref().unwrap_or("(none)"));
    println!("  services:          {}", registry().names().join(", "));
    println!("  variant_processor: {:?}", cfg.variant_processor);
    println!("  track_variants:    {}", cfg.track_variants);
    println!("  blobs:             {blobs} ({unattached} unattached)");
    println!("  attachments:       {attachments}");
    println!("  variant_records:   {variants}");
    Ok(())
}

fn run_install_migration(root: &Path) -> Result<()> {
    let migrate_dir = root.join("db/migrate");
    std::fs::create_dir_all(&migrate_dir)?;
    let existing = std::fs::read_dir(&migrate_dir)?.flatten().any(|e| e.file_name().to_string_lossy().contains("create_active_storage_tables"));
    if existing {
        println!("Active Storage migration already exists in db/migrate/");
        return Ok(());
    }
    let version = nails::now().strftime("%Y%m%d%H%M%S").to_string();
    let stem = format!("m{version}_create_active_storage_tables");
    let file_path = migrate_dir.join(format!("{stem}.rs"));
    std::fs::write(&file_path, schema::INSTALL_MIGRATION_SOURCE)?;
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

    let storage_yml = root.join("config/storage.yml");
    if !storage_yml.exists() {
        if let Some(parent) = storage_yml.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&storage_yml, "test:\n  service: Disk\n  root: tmp/storage\n\nlocal:\n  service: Disk\n  root: storage\n")?;
        println!("      create  config/storage.yml");
    }
    let _ = BTreeMap::<String, String>::new();
    Ok(())
}
