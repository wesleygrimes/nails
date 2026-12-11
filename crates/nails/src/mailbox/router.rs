//! `ActionMailbox::Router` and `ActionMailbox::Router::Route`.

use std::fmt;
use std::sync::Arc;

use regex::Regex;

use crate::error::{Error, Result};
use crate::mailbox::base::{Mailbox, MailboxError, receive};
use crate::mailbox::inbound_email::InboundEmail;
use crate::mailer::ParsedMail;

/// Custom route matcher (`object.respond_to?(:match?)` in `ActionMailbox::Router::Route`).
pub trait RouteMatcher: Send + Sync {
    fn matches(&self, inbound_email: &InboundEmail, mail: &ParsedMail) -> bool;
}

/// Catch-all matcher equivalent to Rails' `routing all: :backstop` (`:all`).
#[derive(Clone, Copy, Debug)]
pub struct All;

type MatchFn = Arc<dyn Fn(&InboundEmail, &ParsedMail) -> bool + Send + Sync>;
type ReceiveFn = Arc<dyn Fn(&mut InboundEmail) -> Result<()> + Send + Sync>;

/// Conversion into a route matcher for ergonomic `router.routing::<M>(...)` calls.
pub trait IntoRouteMatcher {
    fn into_match_fn(self) -> MatchFn;
}

impl IntoRouteMatcher for All {
    fn into_match_fn(self) -> MatchFn {
        Arc::new(|_, _| true)
    }
}

impl IntoRouteMatcher for &str {
    fn into_match_fn(self) -> MatchFn {
        let addr = self.to_string();
        Arc::new(move |_, mail| mail.recipients().iter().any(|r| r.eq_ignore_ascii_case(&addr)))
    }
}

impl IntoRouteMatcher for String {
    fn into_match_fn(self) -> MatchFn {
        Arc::new(move |_, mail| mail.recipients().iter().any(|r| r.eq_ignore_ascii_case(&self)))
    }
}

impl IntoRouteMatcher for Regex {
    fn into_match_fn(self) -> MatchFn {
        Arc::new(move |_, mail| mail.recipients().iter().any(|r| self.is_match(r)))
    }
}

impl<M: RouteMatcher + 'static> IntoRouteMatcher for Arc<M> {
    fn into_match_fn(self) -> MatchFn {
        Arc::new(move |email, mail| self.matches(email, mail))
    }
}

impl IntoRouteMatcher for Arc<dyn RouteMatcher> {
    fn into_match_fn(self) -> MatchFn {
        Arc::new(move |email, mail| self.matches(email, mail))
    }
}

/// One route entry in [`Router`].
#[derive(Clone)]
pub struct Route {
    matcher: MatchFn,
    mailbox_name: &'static str,
    receiver: ReceiveFn,
}

impl fmt::Debug for Route {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Route").field("mailbox_name", &self.mailbox_name).finish_non_exhaustive()
    }
}

impl Route {
    pub fn new<M: Mailbox>(matcher: impl IntoRouteMatcher) -> Self {
        Self { matcher: matcher.into_match_fn(), mailbox_name: M::class_name(), receiver: Arc::new(|email| receive::<M>(email)) }
    }

    pub fn matches(&self, inbound_email: &InboundEmail, mail: &ParsedMail) -> bool {
        (self.matcher)(inbound_email, mail)
    }

    pub fn mailbox_name(&self) -> &'static str {
        self.mailbox_name
    }

    pub fn receive(&self, inbound_email: &mut InboundEmail) -> Result<()> {
        (self.receiver)(inbound_email)
    }
}

/// `ActionMailbox::Router`: holds ordered routes and dispatches inbound emails
/// to the first matching [`Mailbox`].
#[derive(Clone, Debug, Default)]
pub struct Router {
    routes: Vec<Route>,
}

impl Router {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn routing<M: Mailbox>(&mut self, matcher: impl IntoRouteMatcher) -> &mut Self {
        self.routes.push(Route::new::<M>(matcher));
        self
    }

    /// Registers a regex route, returning an error if `pattern` is not a valid regex.
    pub fn try_routing_regex<M: Mailbox>(&mut self, pattern: &str) -> Result<&mut Self> {
        let re = Regex::new(pattern).map_err(|e| Error::Mailbox(MailboxError::RoutingError(format!("invalid mailbox route regex {pattern:?}: {e}"))))?;
        Ok(self.routing::<M>(re))
    }

    /// Registers a boot-time regex route. Panics if `pattern` is not a valid regex;
    /// use [`Self::try_routing_regex`] for dynamic patterns.
    pub fn routing_regex<M: Mailbox>(&mut self, pattern: &str) -> &mut Self {
        let re = Regex::new(pattern).unwrap_or_else(|e| panic!("invalid mailbox route regex {pattern:?}: {e}"));
        self.routing::<M>(re)
    }

    pub fn routing_fn<M: Mailbox>(&mut self, f: impl Fn(&InboundEmail, &ParsedMail) -> bool + Send + Sync + 'static) -> &mut Self {
        self.routes.push(Route { matcher: Arc::new(f), mailbox_name: M::class_name(), receiver: Arc::new(|email| receive::<M>(email)) });
        self
    }

    pub fn routing_matcher<M: Mailbox>(&mut self, matcher: impl RouteMatcher + 'static) -> &mut Self {
        self.routing::<M>(Arc::new(matcher))
    }

    pub fn routing_all<M: Mailbox>(&mut self) -> &mut Self {
        self.routing::<M>(All)
    }

    /// Returns the class name of the first matching mailbox, or `None`.
    pub fn mailbox_for(&self, inbound_email: &InboundEmail) -> Result<Option<&'static str>> {
        let mail = inbound_email.mail()?;
        Ok(self.routes.iter().find(|r| r.matches(inbound_email, &mail)).map(Route::mailbox_name))
    }

    /// Dispatches to the first matching mailbox, or bounces and returns [`MailboxError::RoutingError`].
    pub fn route(&self, inbound_email: &mut InboundEmail) -> Result<()> {
        let mail = inbound_email.mail()?;
        if let Some(route) = self.routes.iter().find(|r| r.matches(inbound_email, &mail)) {
            route.receive(inbound_email)
        } else {
            inbound_email.bounced_bang()?;
            Err(Error::Mailbox(MailboxError::RoutingError(format!(
                "No mailbox route matched inbound email {} (recipients: {:?})",
                inbound_email.message_id,
                mail.recipients()
            ))))
        }
    }

    pub fn is_empty(&self) -> bool {
        self.routes.is_empty()
    }
}
