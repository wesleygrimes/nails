//! `ActiveStorage::Service::Registry`: lazy cache of configured storage
//! services, plus the global registry and default service (`ActiveStorage::Blob.services`
//! and `ActiveStorage::Blob.service`).

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use nails::error::{Error, Result};
use nails::storage::StorageError;

use super::{Service, ServiceConfigurator};
use crate::config::ServiceEntry;

/// `ActiveStorage::Service::Registry`
pub struct ServiceRegistry {
    configurations: BTreeMap<String, ServiceEntry>,
    services: RwLock<BTreeMap<String, Arc<dyn Service>>>,
}

impl ServiceRegistry {
    pub fn new(configurations: BTreeMap<String, ServiceEntry>) -> Self {
        Self { configurations, services: RwLock::new(BTreeMap::new()) }
    }

    /// Registers a pre-built custom [`Service`] instance directly by name.
    pub fn register(&self, service: Arc<dyn Service>) {
        let name = service.name().to_string();
        self.services.write().unwrap_or_else(std::sync::PoisonError::into_inner).insert(name, service);
    }

    /// Returns `true` if `name` is configured or registered.
    pub fn contains(&self, name: &str) -> bool {
        self.services.read().unwrap_or_else(std::sync::PoisonError::into_inner).contains_key(name) || self.configurations.contains_key(name)
    }

    /// Returns all configured/registered service names.
    pub fn names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.configurations.keys().cloned().collect();
        for k in self.services.read().unwrap_or_else(std::sync::PoisonError::into_inner).keys() {
            if !names.contains(k) {
                names.push(k.clone());
            }
        }
        names.sort();
        names
    }

    /// Fetches a service by name, building and caching it on first access.
    pub fn fetch(&self, name: &str) -> Result<Arc<dyn Service>> {
        if let Some(svc) = self.services.read().unwrap_or_else(std::sync::PoisonError::into_inner).get(name) {
            return Ok(Arc::clone(svc));
        }
        if self.configurations.contains_key(name) {
            let built = ServiceConfigurator::new(self.configurations.clone()).build(name)?;
            self.services.write().unwrap_or_else(std::sync::PoisonError::into_inner).insert(name.to_string(), Arc::clone(&built));
            return Ok(built);
        }
        let available = self.names().join(", ");
        Err(Error::Storage(StorageError::Configuration(format!(
            "Missing configuration for the {name} Active Storage service. Configurations available for the {available} services."
        ))))
    }
}

static GLOBAL_REGISTRY: RwLock<Option<Arc<ServiceRegistry>>> = RwLock::new(None);
static DEFAULT_SERVICE: RwLock<Option<Arc<dyn Service>>> = RwLock::new(None);

/// Installs the global [`ServiceRegistry`] and optional default [`Service`].
pub fn install_registry(registry: Arc<ServiceRegistry>, default: Option<Arc<dyn Service>>) {
    *GLOBAL_REGISTRY.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(registry);
    *DEFAULT_SERVICE.write().unwrap_or_else(std::sync::PoisonError::into_inner) = default;
}

/// Returns the global [`ServiceRegistry`].
pub fn registry() -> Arc<ServiceRegistry> {
    GLOBAL_REGISTRY.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone().unwrap_or_else(|| Arc::new(ServiceRegistry::new(BTreeMap::new())))
}

/// Sets the default [`Service`] (`ActiveStorage::Blob.service = ...`) and ensures
/// it is registered in the global registry.
pub fn set_default_service(service: Arc<dyn Service>) {
    let reg = {
        let mut guard = GLOBAL_REGISTRY.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.get_or_insert_with(|| Arc::new(ServiceRegistry::new(BTreeMap::new()))).clone()
    };
    reg.register(Arc::clone(&service));
    *DEFAULT_SERVICE.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(service);
}

/// Returns the global default [`Service`] (`ActiveStorage::Blob.service`).
pub fn default_service() -> Result<Arc<dyn Service>> {
    DEFAULT_SERVICE.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone().ok_or_else(|| {
        Error::Storage(StorageError::Configuration(
            "Missing Active Storage service. Configure a service in config/storage.yml or nails_storage::set_default_service.".into(),
        ))
    })
}

/// Fetches a named service from the global registry, or falls back to the
/// default service when `name` is `None`.
pub fn fetch_service(name: Option<&str>) -> Result<Arc<dyn Service>> {
    match name {
        Some(n) => registry().fetch(n),
        None => default_service(),
    }
}
