//! `ActiveStorage::Reflection`: metadata about `#[has_one_attached]` and
//! `#[has_many_attached]` declarations on models.

use std::collections::BTreeMap;
use std::sync::RwLock;

use nails::Model;

use crate::config::AnalyzeMode;
use crate::models::named_variant::NamedVariant;

/// Macro kind (`:has_one_attached` vs `:has_many_attached`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttachmentMacro {
    HasOneAttached,
    HasManyAttached,
}

/// Dependent purge policy (`dependent: :purge_later | :purge | false`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AttachmentDependent {
    #[default]
    PurgeLater,
    Purge,
    None,
}

/// Metadata for a single attachment declaration on a model.
#[derive(Clone, Debug)]
pub struct AttachmentReflection {
    pub model_name: String,
    pub table_name: Option<String>,
    pub name: String,
    pub macro_kind: AttachmentMacro,
    pub dependent: AttachmentDependent,
    pub service_name: Option<String>,
    pub analyze: Option<AnalyzeMode>,
    pub strict_loading: bool,
    pub named_variants: BTreeMap<String, NamedVariant>,
}

impl AttachmentReflection {
    pub fn new(
        model_name: impl Into<String>,
        name: impl Into<String>,
        macro_kind: AttachmentMacro,
        dependent: AttachmentDependent,
        service_name: Option<String>,
        analyze: Option<AnalyzeMode>,
        strict_loading: bool,
    ) -> Self {
        Self {
            model_name: model_name.into(),
            table_name: None,
            name: name.into(),
            macro_kind,
            dependent,
            service_name,
            analyze,
            strict_loading,
            named_variants: BTreeMap::new(),
        }
    }

    pub fn set_table(&mut self, table_name: impl Into<String>) -> &mut Self {
        self.table_name = Some(table_name.into());
        self
    }

    pub fn add_variant(&mut self, name: impl Into<String>, variant: NamedVariant) -> &mut Self {
        self.named_variants.insert(name.into(), variant);
        self
    }
}

static REFLECTIONS: RwLock<BTreeMap<(String, String), AttachmentReflection>> = RwLock::new(BTreeMap::new());

/// Registers reflections declared by a model so [`crate::Attachment`] can look
/// up `dependent`, `analyze`, and `named_variants` even when loaded independently.
pub fn register_model_reflections(reflections: &[AttachmentReflection]) {
    let mut guard = REFLECTIONS.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    for r in reflections {
        let key = (r.model_name.clone(), r.name.clone());
        guard
            .entry(key)
            .and_modify(|existing| {
                // Preserve programmatically registered named variants while refreshing macro metadata.
                let mut merged = r.named_variants.clone();
                for (vk, vv) in &existing.named_variants {
                    merged.entry(vk.clone()).or_insert_with(|| vv.clone());
                }
                *existing = r.clone();
                existing.named_variants = merged;
            })
            .or_insert_with(|| r.clone());
    }
}

/// Looks up a previously registered reflection for `(model_name, attachment_name)`.
pub fn lookup_reflection(model_name: &str, name: &str) -> Option<AttachmentReflection> {
    REFLECTIONS.read().unwrap_or_else(std::sync::PoisonError::into_inner).get(&(model_name.to_string(), name.to_string())).cloned()
}

/// Programmatically registers a [`NamedVariant`] on `M`'s attachment `attachment_name`.
pub fn register_named_variant<M: Model + crate::attached::HasAttachments>(attachment_name: &str, variant_name: impl Into<String>, variant: NamedVariant) {
    // Ensure macro reflections are registered first.
    let _ = M::attachment_reflections();
    let mut guard = REFLECTIONS.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    let key = (M::MODEL_NAME.to_string(), attachment_name.to_string());
    if let Some(refl) = guard.get_mut(&key) {
        refl.named_variants.insert(variant_name.into(), variant);
    }
}
