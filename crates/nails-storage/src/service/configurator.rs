//! `ActiveStorage::Service::Configurator`: builds concrete [`Service`]
//! instances from `config/storage.yml` entries.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use nails::error::{Error, Result};
use nails::storage::StorageError;
use serde_json::Value as Json;

use super::{DiskService, MirrorService, Service};
use crate::config::ServiceEntry;

/// `ActiveStorage::Service::Configurator`
pub struct ServiceConfigurator {
    configurations: BTreeMap<String, ServiceEntry>,
}

impl ServiceConfigurator {
    pub fn new(configurations: BTreeMap<String, ServiceEntry>) -> Self {
        Self { configurations }
    }

    pub fn build(&self, service_name: &str) -> Result<Arc<dyn Service>> {
        let entry = self.configurations.get(service_name).ok_or_else(|| {
            let keys: Vec<&str> = self.configurations.keys().map(String::as_str).collect();
            Error::Storage(StorageError::Configuration(format!(
                "Missing configuration for the {service_name:?} Active Storage service. Configurations available for {keys:?}"
            )))
        })?;

        match entry.service.to_ascii_lowercase().as_str() {
            "disk" => {
                let root = entry
                    .options
                    .get("root")
                    .and_then(Json::as_str)
                    .map(PathBuf::from)
                    .ok_or_else(|| Error::Storage(StorageError::Configuration(format!("Disk service '{service_name}' requires a `root` path"))))?;
                let public = entry.options.get("public").and_then(Json::as_bool).unwrap_or(false);
                Ok(Arc::new(DiskService::new(service_name, root, public)))
            }
            "mirror" => {
                let primary_name =
                    entry.options.get("primary").and_then(Json::as_str).ok_or_else(|| {
                        Error::Storage(StorageError::Configuration(format!("Mirror service '{service_name}' requires a `primary` service name")))
                    })?;
                let mirror_names: Vec<String> = entry
                    .options
                    .get("mirrors")
                    .and_then(Json::as_array)
                    .map_or_default(|arr| arr.iter().filter_map(Json::as_str).map(str::to_string).collect());
                let primary = self.build(primary_name)?;
                let mut mirrors = Vec::with_capacity(mirror_names.len());
                for m in mirror_names {
                    mirrors.push(self.build(&m)?);
                }
                Ok(Arc::new(MirrorService::new(service_name, primary, mirrors)))
            }
            "s3" => {
                #[cfg(feature = "s3")]
                {
                    let cfg = super::s3::S3Config::from_options(&entry.options)?;
                    Ok(Arc::new(super::s3::S3Service::new(service_name, cfg)?))
                }
                #[cfg(not(feature = "s3"))]
                {
                    Err(Error::Storage(StorageError::Configuration(format!(
                        "Service '{service_name}' uses service: S3, but nails-storage was built without it; add `features = [\"s3\"]` to nails-storage in Cargo.toml"
                    ))))
                }
            }
            "gcs" => {
                #[cfg(feature = "gcs")]
                {
                    let cfg = super::gcs::GcsConfig::from_options(&entry.options)?;
                    Ok(Arc::new(super::gcs::GcsService::new(service_name, cfg)?))
                }
                #[cfg(not(feature = "gcs"))]
                {
                    Err(Error::Storage(StorageError::Configuration(format!(
                        "Service '{service_name}' uses service: GCS, but nails-storage was built without it; add `features = [\"gcs\"]` to nails-storage in Cargo.toml"
                    ))))
                }
            }
            other => Err(Error::Storage(StorageError::Configuration(format!("Missing service adapter for {other:?}")))),
        }
    }
}
