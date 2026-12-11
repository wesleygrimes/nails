//! `ActiveStorage::Attached`: model attachment proxies (`AttachedOne`,
//! `AttachedMany`), change tracking, reflections, and N+1-free preloading.

pub mod attachable;
pub mod changes;
pub mod many;
pub mod one;
pub mod preload;
pub mod reflection;

pub use attachable::{Attachable, AttachableInput};
pub use changes::{
    AttachmentChange, AttachmentChanges, HasAttachments, analyze_all, assign_from_params, destroy_all_attachments, into_optional_service_name, load_attachment,
    load_attachments, load_blob, load_blobs, save_all, set_many, set_one, take_uploads,
};
pub use many::{AttachedMany, AttachedManyRef};
pub use one::{AttachedOne, AttachedOneRef};
pub use preload::{WithAttachedMany, WithAttachedOne};
pub use reflection::{AttachmentDependent, AttachmentMacro, AttachmentReflection, lookup_reflection, register_model_reflections, register_named_variant};
