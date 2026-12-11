//! Action Mailer: outbound mail rendering, structured [`Mailer`] classes (or
//! `#[nails::mailer]`) with defaults, callbacks (`before_action`, `after_action`,
//! `around_action`, `before_deliver`, `after_deliver`, `around_deliver`),
//! `rescue_from`, parameterized mailers (`with(params)`), lazy [`MessageDelivery`],
//! [`MailerDeliveryJob`], pluggable [`DeliveryMethod`]s, interceptors, observers,
//! [`MailerPreviews`] (`/rails/mailers` & `/nails/mailers`), and the development
//! inbox (`/nails/mails`).
//!
//! Delivery depends on the environment:
//!
//! - development: written to `tmp/mails/` and browsable at `/nails/mails`
//! - test: kept in memory, see [`deliveries`]
//! - production: SMTP via `SMTP_URL` or [`SmtpSettings`]
//!
//! Override with `NAILS_MAIL_DELIVERY=file|test|smtp|sendmail` or [`configure`].

mod base;
mod delivery;
mod helpers;
mod message;
mod previews;
mod rfc5322;
pub mod testing;

use std::fmt;
use std::path::Path;
use std::sync::{Arc, RwLock};

use crate::controller::Response;
use crate::error::Result;
use crate::params::Params;

pub use base::{
    ALREADY_PROCESSED_MESSAGE, IntoMailResult, Mailer, MailerActionNext, MailerCtx, MailerDeliverNext, MailerDeliveryJob, MessageDelivery, ParameterizedMailer,
    deliver_all_later, deliver_all_later_bang, register_mailer,
};
pub use delivery::{
    DeliveryMethod, FileSettings, MailDeliveryJob, MailInterceptor, MailObserver, SendmailSettings, SmtpAuthentication, SmtpSettings, clear_deliveries,
    deliveries,
};
pub use helpers::{block_format, format_paragraph};
pub use message::{Attachment, Collector, CustomPart, DEFAULT_PARTS_ORDER, DeliveryOptions, Mail, MailError, MailerDefaults, Message};
pub use previews::{InlinePreviewInterceptor, MailerPreviews, PreviewInterceptor};
pub use rfc5322::{MailAddress, MailPart, ParsedMail, email_address_with_name, normalize_crlf};

pub(crate) use message::message_id;
pub(crate) use previews::install_previews;

/// Unified Action Mailer configuration (`config.action_mailer.*`), used by
/// `Application::mailer(|m| ...)` and [`configure`].
///
/// Constructing and mutating a `MailerConfig` has no global side effects until
/// installed via `Application::mailer` or [`configure`].
#[derive(Clone)]
pub struct MailerConfig {
    delivery: delivery::DeliveryConfig,
    preview_interceptors: Vec<Arc<dyn PreviewInterceptor>>,
    mailers: Vec<fn()>,
}

impl fmt::Debug for MailerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MailerConfig")
            .field("delivery", &self.delivery)
            .field("preview_interceptors", &self.preview_interceptors.iter().map(|i| i.name()).collect::<Vec<_>>())
            .field("registered_mailers_count", &self.mailers.len())
            .finish()
    }
}

impl Default for MailerConfig {
    fn default() -> Self {
        Self { delivery: delivery::DeliveryConfig::default(), preview_interceptors: vec![Arc::new(InlinePreviewInterceptor)], mailers: Vec::new() }
    }
}

impl MailerConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn delivery_method(&mut self, method: impl Into<String>) -> &mut Self {
        self.delivery.delivery_method = Some(method.into());
        self
    }

    pub fn clear_delivery_method(&mut self) -> &mut Self {
        self.delivery.delivery_method = None;
        self
    }

    pub fn add_delivery_method(&mut self, name: impl Into<String>, method: Arc<dyn DeliveryMethod>) -> &mut Self {
        self.delivery.custom_methods.insert(name.into().to_ascii_lowercase(), method);
        self
    }

    pub fn perform_deliveries(&mut self, perform: bool) -> &mut Self {
        self.delivery.perform_deliveries = perform;
        self
    }

    pub fn raise_delivery_errors(&mut self, raise: bool) -> &mut Self {
        self.delivery.raise_delivery_errors = raise;
        self
    }

    pub fn show_previews(&mut self, show: bool) -> &mut Self {
        self.delivery.show_previews = Some(show);
        self
    }

    pub fn clear_show_previews(&mut self) -> &mut Self {
        self.delivery.show_previews = None;
        self
    }

    pub fn default_options(&mut self, defaults: MailerDefaults) -> &mut Self {
        self.delivery.default_options = defaults;
        self
    }

    pub fn smtp_settings(&mut self, settings: SmtpSettings) -> &mut Self {
        self.delivery.smtp_settings = Some(settings);
        self
    }

    pub fn file_settings(&mut self, settings: FileSettings) -> &mut Self {
        self.delivery.file_settings = Some(settings);
        self
    }

    pub fn sendmail_settings(&mut self, settings: SendmailSettings) -> &mut Self {
        self.delivery.sendmail_settings = settings;
        self
    }

    pub fn register_interceptor(&mut self, interceptor: Arc<dyn MailInterceptor>) -> &mut Self {
        let name = interceptor.name().to_string();
        if !self.delivery.interceptors.iter().any(|i| i.name() == name) {
            self.delivery.interceptors.push(interceptor);
        }
        self
    }

    pub fn unregister_interceptor(&mut self, name: &str) -> &mut Self {
        self.delivery.interceptors.retain(|i| i.name() != name);
        self
    }

    pub fn clear_interceptors(&mut self) -> &mut Self {
        self.delivery.interceptors.clear();
        self
    }

    pub fn register_observer(&mut self, observer: Arc<dyn MailObserver>) -> &mut Self {
        let name = observer.name().to_string();
        if !self.delivery.observers.iter().any(|o| o.name() == name) {
            self.delivery.observers.push(observer);
        }
        self
    }

    pub fn unregister_observer(&mut self, name: &str) -> &mut Self {
        self.delivery.observers.retain(|o| o.name() != name);
        self
    }

    pub fn clear_observers(&mut self) -> &mut Self {
        self.delivery.observers.clear();
        self
    }

    pub fn register_preview_interceptor(&mut self, interceptor: Arc<dyn PreviewInterceptor>) -> &mut Self {
        if !self.preview_interceptors.iter().any(|i| i.name() == interceptor.name()) {
            self.preview_interceptors.push(interceptor);
        }
        self
    }

    pub fn unregister_preview_interceptor(&mut self, name: &str) -> &mut Self {
        self.preview_interceptors.retain(|i| i.name() != name);
        self
    }

    pub fn reset_preview_interceptors(&mut self) -> &mut Self {
        self.preview_interceptors = vec![Arc::new(InlinePreviewInterceptor)];
        self
    }

    pub fn register_mailer<M: Mailer>(&mut self) -> &mut Self {
        self.mailers.push(register_mailer::<M>);
        self
    }

    pub fn resolved_delivery_method(&self) -> String {
        self.delivery.resolved_delivery_method()
    }

    pub fn resolved_show_previews(&self) -> bool {
        self.delivery.resolved_show_previews()
    }

    pub(crate) fn install(self) {
        for reg in &self.mailers {
            reg();
        }
        delivery::install_delivery_config(self.delivery.clone());
        *CONFIG.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(self);
    }
}

static CONFIG: RwLock<Option<MailerConfig>> = RwLock::new(None);

/// Returns a snapshot of the active [`MailerConfig`].
pub fn config() -> MailerConfig {
    CONFIG.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone().unwrap_or_default()
}

/// Mutates the active [`MailerConfig`].
pub fn configure(f: impl FnOnce(&mut MailerConfig)) {
    let mut cfg = config();
    f(&mut cfg);
    let mailers = std::mem::take(&mut cfg.mailers);
    let delivery = cfg.delivery.clone();
    *CONFIG.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(cfg);
    for reg in mailers {
        reg();
    }
    delivery::install_delivery_config(delivery);
}

/// Resets all Action Mailer configuration (delivery settings and preview interceptors) to defaults.
pub fn reset_config() {
    *CONFIG.write().unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    delivery::reset_delivery_config();
}

/// Renders a registered preview without delivering it, running all active preview interceptors.
pub fn preview(name: &str) -> Result<Message> {
    preview_with_params(name, &Params::new())
}

/// Renders a registered preview with query [`Params`], running all active preview interceptors.
pub fn preview_with_params(name: &str, params: &Params) -> Result<Message> {
    let interceptors = config().preview_interceptors;
    previews::preview_with_interceptors(name, params, &interceptors)
}

/// Handles Action Mailer HTTP routes (`/nails/mails`, `/nails/mailers`, `/rails/mailers`).
pub(crate) fn handle_request(env: &str, root: &Path, path: &str, params: &Params) -> Option<Response> {
    if env == "development" && (path == "/nails/mails" || path.starts_with("/nails/mails/")) {
        return previews::inbox(root, path);
    }
    let is_preview_path = path == "/nails/mailers" || path.starts_with("/nails/mailers/") || path == "/rails/mailers" || path.starts_with("/rails/mailers/");
    if !is_preview_path {
        return None;
    }
    let interceptors = config().preview_interceptors;
    previews::previews_page(path, params, &interceptors)
}
