//! Action Mailbox: routes incoming RFC 5322 emails to controller-like [`Mailbox`]
//! handlers, with ingress webhooks for Relay (Exim/Postfix/Qmail), Postmark,
//! `SendGrid`, Mailgun, and Mandrill, asynchronous [`RoutingJob`], automatic
//! [`IncinerationJob`], a development Conductor UI, and [`testing`] helpers.

mod base;
mod conductor;
mod inbound_email;
mod ingresses;
mod relayer;
mod router;
pub mod testing;

use std::fmt;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use crate::controller::{Request, Response};
use crate::error::Result;
use crate::params::Params;

pub use base::{BounceMessage, Mailbox, MailboxCtx, MailboxError, MailboxNext, receive};
pub use conductor::InboundMailBuilder;
pub use inbound_email::{DatabaseRawEmailStore, InboundEmail, InboundEmailStatus, Incineration, IncinerationJob, RawEmailStore, RoutingJob, raw_email_store};
pub use ingresses::Ingress;
pub use relayer::{Relayer, RelayerResult, run_ingress_command};
pub use router::{All, IntoRouteMatcher, Route, RouteMatcher, Router};

/// Default incineration delay: 30 days (`config.action_mailbox.incinerate_after = 30.days`).
pub const DEFAULT_INCINERATE_AFTER: Duration = Duration::from_hours(30 * 24);
pub const DEFAULT_ROUTING_QUEUE: &str = "action_mailbox_routing";
pub const DEFAULT_INCINERATION_QUEUE: &str = "action_mailbox_incineration";

/// Queue names for [`RoutingJob`] and [`IncinerationJob`] (`config.action_mailbox.queues`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MailboxQueues {
    pub routing: String,
    pub incineration: String,
}

impl Default for MailboxQueues {
    fn default() -> Self {
        Self { routing: DEFAULT_ROUTING_QUEUE.into(), incineration: DEFAULT_INCINERATION_QUEUE.into() }
    }
}

/// Snapshot of runtime Action Mailbox configuration.
#[derive(Clone)]
pub struct MailboxConfig {
    pub ingress: Option<Ingress>,
    pub incinerate: bool,
    pub incinerate_after: Duration,
    pub queues: MailboxQueues,
    pub custom_store: Option<Arc<dyn RawEmailStore>>,
    pub ingress_password: Option<String>,
    pub mailgun_signing_key: Option<String>,
    pub mandrill_api_key: Option<String>,
}

impl fmt::Debug for MailboxConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MailboxConfig")
            .field("ingress", &self.ingress)
            .field("incinerate", &self.incinerate)
            .field("incinerate_after", &self.incinerate_after)
            .field("queues", &self.queues)
            .field("has_custom_store", &self.custom_store.is_some())
            .field("ingress_password", &self.ingress_password.as_ref().map(|_| "[REDACTED]"))
            .field("mailgun_signing_key", &self.mailgun_signing_key.as_ref().map(|_| "[REDACTED]"))
            .field("mandrill_api_key", &self.mandrill_api_key.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

impl Default for MailboxConfig {
    fn default() -> Self {
        Self {
            ingress: None,
            incinerate: true,
            incinerate_after: DEFAULT_INCINERATE_AFTER,
            queues: MailboxQueues::default(),
            custom_store: None,
            ingress_password: None,
            mailgun_signing_key: None,
            mandrill_api_key: None,
        }
    }
}

#[derive(Default)]
struct MailboxState {
    config: MailboxConfig,
    router: Router,
    enabled: bool,
}

static STATE: RwLock<Option<MailboxState>> = RwLock::new(None);

/// Returns a snapshot of the active [`MailboxConfig`].
pub fn config() -> MailboxConfig {
    STATE.read().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref().map_or_else(MailboxConfig::default, |s| s.config.clone())
}

/// Mutates the active Action Mailbox configuration and routes.
pub fn configure(f: impl FnOnce(&mut ActionMailbox)) {
    let mut builder = {
        let guard = STATE.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.as_ref().map_or_else(ActionMailbox::default, |s| ActionMailbox { config: s.config.clone(), router: s.router.clone() })
    };
    f(&mut builder);
    let mut guard = STATE.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    let state = guard.get_or_insert_with(MailboxState::default);
    state.config = builder.config;
    state.router = builder.router;
}

/// Resets global Action Mailbox configuration and routes to defaults.
pub fn reset_config() {
    *STATE.write().unwrap_or_else(std::sync::PoisonError::into_inner) = None;
}

/// Returns the active [`Router`].
pub fn router() -> Router {
    STATE.read().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref().map_or_else(Router::new, |s| s.router.clone())
}

/// Routes `inbound_email` using the globally installed `ApplicationMailbox` router.
pub fn route_inbound_email(inbound_email: &mut InboundEmail) -> Result<()> {
    router().route(inbound_email)
}

/// Returns the matching mailbox class name for `inbound_email` without processing it.
pub fn mailbox_for(inbound_email: &InboundEmail) -> Result<Option<&'static str>> {
    router().mailbox_for(inbound_email)
}

/// Configuration and routing builder passed to `Application::mailbox(|m| ...)` and [`configure`].
#[derive(Debug, Default)]
pub struct ActionMailbox {
    config: MailboxConfig,
    router: Router,
}

impl ActionMailbox {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn ingress(&mut self, ingress: Ingress) -> &mut Self {
        self.config.ingress = Some(ingress);
        self
    }

    pub fn clear_ingress(&mut self) -> &mut Self {
        self.config.ingress = None;
        self
    }

    pub fn incinerate(&mut self, incinerate: bool) -> &mut Self {
        self.config.incinerate = incinerate;
        self
    }

    pub fn incinerate_after(&mut self, duration: Duration) -> &mut Self {
        self.config.incinerate_after = duration;
        self
    }

    pub fn routing_queue(&mut self, queue: impl Into<String>) -> &mut Self {
        self.config.queues.routing = queue.into();
        self
    }

    pub fn incineration_queue(&mut self, queue: impl Into<String>) -> &mut Self {
        self.config.queues.incineration = queue.into();
        self
    }

    pub fn raw_email_store(&mut self, store: Option<Arc<dyn RawEmailStore>>) -> &mut Self {
        self.config.custom_store = store;
        self
    }

    pub fn ingress_password(&mut self, password: impl Into<String>) -> &mut Self {
        self.config.ingress_password = Some(password.into());
        self
    }

    pub fn clear_ingress_password(&mut self) -> &mut Self {
        self.config.ingress_password = None;
        self
    }

    pub fn mailgun_signing_key(&mut self, key: impl Into<String>) -> &mut Self {
        self.config.mailgun_signing_key = Some(key.into());
        self
    }

    pub fn mandrill_api_key(&mut self, key: impl Into<String>) -> &mut Self {
        self.config.mandrill_api_key = Some(key.into());
        self
    }

    pub fn router(&mut self, router: Router) -> &mut Self {
        self.router = router;
        self
    }

    pub fn routing<M: Mailbox>(&mut self, matcher: impl IntoRouteMatcher) -> &mut Self {
        self.router.routing::<M>(matcher);
        self
    }

    pub fn try_routing_regex<M: Mailbox>(&mut self, pattern: &str) -> Result<&mut Self> {
        self.router.try_routing_regex::<M>(pattern)?;
        Ok(self)
    }

    pub fn routing_regex<M: Mailbox>(&mut self, pattern: &str) -> &mut Self {
        self.router.routing_regex::<M>(pattern);
        self
    }

    pub fn routing_fn<M: Mailbox>(&mut self, f: impl Fn(&InboundEmail, &crate::mailer::ParsedMail) -> bool + Send + Sync + 'static) -> &mut Self {
        self.router.routing_fn::<M>(f);
        self
    }

    pub fn routing_matcher<M: Mailbox>(&mut self, matcher: impl RouteMatcher + 'static) -> &mut Self {
        self.router.routing_matcher::<M>(matcher);
        self
    }

    pub fn routing_all<M: Mailbox>(&mut self) -> &mut Self {
        self.router.routing_all::<M>();
        self
    }

    pub(crate) fn install(self) {
        *STATE.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(MailboxState { config: self.config, router: self.router, enabled: true });
    }

    pub(crate) fn install_disabled(self) {
        *STATE.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(MailboxState { config: self.config, router: self.router, enabled: false });
    }
}

/// Ensures `action_mailbox_inbound_emails` exists when Action Mailbox is enabled.
pub(crate) fn prepare_schema() -> Result<()> {
    let enabled = STATE.read().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref().is_some_and(|s| s.enabled);
    if enabled {
        InboundEmail::ensure_table()?;
    }
    Ok(())
}

/// Handles Action Mailbox ingress webhooks (`/rails/action_mailbox/*` and `/nails/action_mailbox/*`).
/// Runs before generic JSON parameter parsing so malformed provider payloads receive `422`.
pub(crate) fn handle_ingress_request(request: &Request, body: &[u8]) -> Option<Response> {
    ingresses::handle_ingress(request, body)
}

/// Returns true when `path` targets the development Conductor UI.
pub(crate) fn is_conductor_path(path: &str) -> bool {
    path.starts_with("/rails/conductor/action_mailbox") || path.starts_with("/nails/conductor/action_mailbox")
}

/// Handles the development Conductor UI (`/rails/conductor/action_mailbox/*` and `/nails/conductor/action_mailbox/*`).
pub(crate) fn handle_conductor_request(
    env: &str,
    api_only: bool,
    request: &Request,
    params: &Params,
    body: &[u8],
    session: &mut crate::session::Session,
) -> Option<Response> {
    conductor::handle_conductor(env, api_only, request, params, body, session)
}
