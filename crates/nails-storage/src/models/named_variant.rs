//! `ActiveStorage::NamedVariant`: a pre-declared variant attached to a model's
//! `has_one_attached` / `has_many_attached` declaration.

use super::variation::Transformations;

/// When a named variant should be processed (`process: :lazily | :later | :immediately`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ProcessMode {
    /// Generate on demand when requested (default).
    #[default]
    Lazily,
    /// Enqueue `CreateVariantsJob` / `TransformJob` after upload commit.
    Later,
    /// Generate synchronously during upload (from local IO when available).
    Immediately,
}

/// `ActiveStorage::NamedVariant`
#[derive(Clone, Debug)]
pub struct NamedVariant {
    pub transformations: Transformations,
    pub process: ProcessMode,
}

impl NamedVariant {
    pub fn new(transformations: Transformations, process: ProcessMode) -> Self {
        Self { transformations, process }
    }

    pub fn lazy(transformations: Transformations) -> Self {
        Self::new(transformations, ProcessMode::Lazily)
    }

    pub fn later(transformations: Transformations) -> Self {
        Self::new(transformations, ProcessMode::Later)
    }

    pub fn immediately(transformations: Transformations) -> Self {
        Self::new(transformations, ProcessMode::Immediately)
    }
}
