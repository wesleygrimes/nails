//! Action Mailbox: routes incoming RFC 5322 emails to controller-like [`Mailbox`]
//! handlers, with ingress webhooks for Relay (Exim/Postfix/Qmail), Postmark,
//! `SendGrid`, Mailgun, and Mandrill, asynchronous [`RoutingJob`], automatic
//! [`IncinerationJob`], a development Conductor UI, and [`testing`] helpers.

pub mod base;
pub mod conductor;
pub mod inbound_email;
pub mod ingresses;
pub mod jobs;
pub mod relayer;
pub mod router;
pub mod testing;

use std::sync::{Arc, RwLock};
use std::time::Duration;

use crate::error::Result;

pub use base::{BounceMessage, Mailbox, MailboxCtx, MailboxError, MailboxNext, receive};
pub use inbound_email::{DatabaseRawEmailStore, InboundEmail, InboundEmailStatus, Incineration, RawEmailStore, raw_email_store};
pub use ingresses::Ingress;
pub use jobs::{IncinerationJob, RoutingJob};
pub use relayer::{Relayer, RelayerResult, run_ingress_command};
pub use router::{All, ExactAddress, FnMatcher, IntoRouteMatcher, RegexAddress, Route, RouteMatcher, Router};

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
    pub storage_service: Option<String>,
    pub custom_store: Option<Arc<dyn RawEmailStore>>,
    pub ingress_password: Option<String>,
    pub mailgun_signing_key: Option<String>,
    pub mandrill_api_key: Option<String>,
}

impl Default for MailboxConfig {
    fn default() -> Self {
        Self {
            ingress: None,
            incinerate: true,
            incinerate_after: DEFAULT_INCINERATE_AFTER,
            queues: MailboxQueues::default(),
            storage_service: None,
            custom_store: None,
            ingress_password: None,
            mailgun_signing_key: None,
            mandrill_api_key: None,
        }
    }
}

struct MailboxState {
    config: MailboxConfig,
    router: Router,
    enabled: bool,
}

impl Default for MailboxState {
    fn default() -> Self {
        Self { config: MailboxConfig::default(), router: Router::new(), enabled: false }
    }
}

static STATE: RwLock<Option<MailboxState>> = RwLock::new(None);
// Leaked queue name strings so `Job::queue(&self) -> &str` can return configured queue names.
static ROUTING_QUEUE: RwLock<&'static str> = RwLock::new(DEFAULT_ROUTING_QUEUE);
static INCINERATION_QUEUE: RwLock<&'static str> = RwLock::new(DEFAULT_INCINERATION_QUEUE);

fn leak_queue_name(name: &str, default: &'static str) -> &'static str {
    if name == default { default } else { Box::leak(name.to_string().into_boxed_str()) }
}

pub(crate) fn routing_queue_name() -> &'static str {
    *ROUTING_QUEUE.read().unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub(crate) fn incineration_queue_name() -> &'static str {
    *INCINERATION_QUEUE.read().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Returns a snapshot of the active [`MailboxConfig`].
pub fn config_snapshot() -> MailboxConfig {
    STATE.read().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref().map_or_else(MailboxConfig::default, |s| s.config.clone())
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

/// Configures `ActionMailbox.ingress` at runtime (useful in tests or initializers).
pub fn set_ingress(ingress: Option<Ingress>) {
    with_state_mut(|s| s.config.ingress = ingress);
}

/// Configures `ActionMailbox.incinerate` at runtime.
pub fn set_incinerate(incinerate: bool) {
    with_state_mut(|s| s.config.incinerate = incinerate);
}

/// Configures `ActionMailbox.incinerate_after` at runtime.
pub fn set_incinerate_after(duration: Duration) {
    with_state_mut(|s| s.config.incinerate_after = duration);
}

/// Configures the ingress password at runtime (overrides credentials/env).
pub fn set_ingress_password(password: Option<impl Into<String>>) {
    with_state_mut(|s| s.config.ingress_password = password.map(Into::into));
}

/// Configures the Mailgun signing key at runtime (overrides credentials/env).
pub fn set_mailgun_signing_key(key: Option<impl Into<String>>) {
    with_state_mut(|s| s.config.mailgun_signing_key = key.map(Into::into));
}

/// Configures the Mandrill API key at runtime (overrides credentials/env).
pub fn set_mandrill_api_key(key: Option<impl Into<String>>) {
    with_state_mut(|s| s.config.mandrill_api_key = key.map(Into::into));
}

/// Installs a custom [`RawEmailStore`] (or `None` to use the default DB store).
pub fn set_raw_email_store(store: Option<Arc<dyn RawEmailStore>>) {
    with_state_mut(|s| s.config.custom_store = store);
}

/// Replaces the global mailbox router.
pub fn set_router(router: Router) {
    with_state_mut(|s| s.router = router);
}

fn with_state_mut<R>(f: impl FnOnce(&mut MailboxState) -> R) -> R {
    let mut guard = STATE.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    let state = guard.get_or_insert_with(MailboxState::default);
    f(state)
}

/// Configuration and routing builder passed to `Application::mailbox(|m| ...)`.
#[derive(Default)]
pub struct ActionMailbox {
    config: MailboxConfig,
    router: Router,
}

impl ActionMailbox {
    pub fn new() -> Self {
        Self::default()
    }

    /// `config.action_mailbox.ingress = :relay | :postmark | :sendgrid | :mailgun | :mandrill`.
    pub fn ingress(&mut self, ingress: Ingress) -> &mut Self {
        self.config.ingress = Some(ingress);
        self
    }

    /// `config.action_mailbox.incinerate = true|false`.
    pub fn incinerate(&mut self, incinerate: bool) -> &mut Self {
        self.config.incinerate = incinerate;
        self
    }

    /// `config.action_mailbox.incinerate_after = 30.days`.
    pub fn incinerate_after(&mut self, duration: Duration) -> &mut Self {
        self.config.incinerate_after = duration;
        self
    }

    /// `config.action_mailbox.queues.routing = ...`.
    pub fn routing_queue(&mut self, queue: impl Into<String>) -> &mut Self {
        self.config.queues.routing = queue.into();
        self
    }

    /// `config.action_mailbox.queues.incineration = ...`.
    pub fn incineration_queue(&mut self, queue: impl Into<String>) -> &mut Self {
        self.config.queues.incineration = queue.into();
        self
    }

    /// `config.action_mailbox.storage_service = :local`.
    pub fn storage_service(&mut self, service: impl Into<String>) -> &mut Self {
        self.config.storage_service = Some(service.into());
        self
    }

    /// Installs a custom [`RawEmailStore`] backend.
    pub fn raw_email_store(&mut self, store: Arc<dyn RawEmailStore>) -> &mut Self {
        self.config.custom_store = Some(store);
        self
    }

    /// Optional explicit ingress password (otherwise read from credentials or env).
    pub fn ingress_password(&mut self, password: impl Into<String>) -> &mut Self {
        self.config.ingress_password = Some(password.into());
        self
    }

    /// Optional explicit Mailgun signing key (otherwise read from credentials or env).
    pub fn mailgun_signing_key(&mut self, key: impl Into<String>) -> &mut Self {
        self.config.mailgun_signing_key = Some(key.into());
        self
    }

    /// Optional explicit Mandrill API key (otherwise read from credentials or env).
    pub fn mandrill_api_key(&mut self, key: impl Into<String>) -> &mut Self {
        self.config.mandrill_api_key = Some(key.into());
        self
    }

    /// Adds a route (`routing "help@example.com" => :help`, `routing All => :backstop`, etc.).
    pub fn routing<M: Mailbox>(&mut self, matcher: impl IntoRouteMatcher) -> &mut Self {
        self.router.routing::<M>(matcher);
        self
    }

    /// Adds a regex route (`routing /^replies@/i => :replies`).
    pub fn routing_regex<M: Mailbox>(&mut self, pattern: &str) -> &mut Self {
        self.router.routing_regex::<M>(pattern);
        self
    }

    /// Adds a closure route (`routing ->(inbound_email) { ... } => :custom`).
    pub fn routing_fn<M: Mailbox>(&mut self, f: impl Fn(&InboundEmail, &crate::mailer::ParsedMail) -> bool + Send + Sync + 'static) -> &mut Self {
        self.router.routing_fn::<M>(f);
        self
    }

    /// Adds a custom [`RouteMatcher`] route (`routing CustomAddress.new => :custom`).
    pub fn routing_matcher<M: Mailbox>(&mut self, matcher: impl RouteMatcher + 'static) -> &mut Self {
        self.router.routing_matcher::<M>(matcher);
        self
    }

    /// Adds a catch-all `:all` route (`routing :all => :backstop`).
    pub fn routing_all<M: Mailbox>(&mut self) -> &mut Self {
        self.router.routing_all::<M>();
        self
    }

    pub(crate) fn install(self, enabled: bool) {
        {
            let mut rq = ROUTING_QUEUE.write().unwrap_or_else(std::sync::PoisonError::into_inner);
            *rq = leak_queue_name(&self.config.queues.routing, DEFAULT_ROUTING_QUEUE);
        }
        {
            let mut iq = INCINERATION_QUEUE.write().unwrap_or_else(std::sync::PoisonError::into_inner);
            *iq = leak_queue_name(&self.config.queues.incineration, DEFAULT_INCINERATION_QUEUE);
        }
        let mut guard = STATE.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Some(MailboxState { config: self.config, router: self.router, enabled });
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
