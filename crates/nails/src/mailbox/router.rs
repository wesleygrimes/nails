//! `ActionMailbox::Router` and `ActionMailbox::Router::Route`.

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

impl RouteMatcher for All {
    fn matches(&self, _inbound_email: &InboundEmail, _mail: &ParsedMail) -> bool {
        true
    }
}

/// Case-insensitive exact recipient address matcher (`routing "help@example.com" => :help`).
#[derive(Clone, Debug)]
pub struct ExactAddress(pub String);

impl RouteMatcher for ExactAddress {
    fn matches(&self, _inbound_email: &InboundEmail, mail: &ParsedMail) -> bool {
        mail.recipients().iter().any(|r| r.eq_ignore_ascii_case(&self.0))
    }
}

/// Regex recipient address matcher (`routing /^replies@/i => :replies`).
#[derive(Clone, Debug)]
pub struct RegexAddress(pub Regex);

impl RouteMatcher for RegexAddress {
    fn matches(&self, _inbound_email: &InboundEmail, mail: &ParsedMail) -> bool {
        mail.recipients().iter().any(|r| self.0.is_match(r))
    }
}

/// Closure matcher (`routing ->(inbound_email) { ... } => :custom`).
pub struct FnMatcher<F>(pub F);

impl<F> RouteMatcher for FnMatcher<F>
where
    F: Fn(&InboundEmail, &ParsedMail) -> bool + Send + Sync,
{
    fn matches(&self, inbound_email: &InboundEmail, mail: &ParsedMail) -> bool {
        (self.0)(inbound_email, mail)
    }
}

/// Conversion into a [`RouteMatcher`] for ergonomic `router.routing::<M>(...)` calls.
pub trait IntoRouteMatcher {
    fn into_route_matcher(self) -> Arc<dyn RouteMatcher>;
}

impl IntoRouteMatcher for All {
    fn into_route_matcher(self) -> Arc<dyn RouteMatcher> {
        Arc::new(self)
    }
}

impl IntoRouteMatcher for &str {
    fn into_route_matcher(self) -> Arc<dyn RouteMatcher> {
        Arc::new(ExactAddress(self.to_string()))
    }
}

impl IntoRouteMatcher for String {
    fn into_route_matcher(self) -> Arc<dyn RouteMatcher> {
        Arc::new(ExactAddress(self))
    }
}

impl IntoRouteMatcher for Regex {
    fn into_route_matcher(self) -> Arc<dyn RouteMatcher> {
        Arc::new(RegexAddress(self))
    }
}

impl<M: RouteMatcher + 'static> IntoRouteMatcher for Arc<M> {
    fn into_route_matcher(self) -> Arc<dyn RouteMatcher> {
        self
    }
}

impl IntoRouteMatcher for Arc<dyn RouteMatcher> {
    fn into_route_matcher(self) -> Arc<dyn RouteMatcher> {
        self
    }
}

type ReceiveFn = Arc<dyn Fn(&mut InboundEmail) -> Result<()> + Send + Sync>;

/// One route entry in [`Router`].
#[derive(Clone)]
pub struct Route {
    matcher: Arc<dyn RouteMatcher>,
    mailbox_name: &'static str,
    receiver: ReceiveFn,
}

impl Route {
    pub fn new<M: Mailbox>(matcher: impl IntoRouteMatcher) -> Self {
        Self { matcher: matcher.into_route_matcher(), mailbox_name: M::class_name(), receiver: Arc::new(|email| receive::<M>(email)) }
    }

    pub fn matches(&self, inbound_email: &InboundEmail, mail: &ParsedMail) -> bool {
        self.matcher.matches(inbound_email, mail)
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
#[derive(Clone, Default)]
pub struct Router {
    routes: Vec<Route>,
}

impl Router {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a route matching `matcher` (`All`, `&str`, `String`, `Regex`, or `Arc<dyn RouteMatcher>`)
    /// to mailbox `M`.
    pub fn routing<M: Mailbox>(&mut self, matcher: impl IntoRouteMatcher) -> &mut Self {
        self.routes.push(Route::new::<M>(matcher));
        self
    }

    /// Adds a regex route from a pattern string (`routing /^replies@/i => :replies`).
    /// Panics if `pattern` is not a valid regex (compile-time constant route patterns).
    pub fn routing_regex<M: Mailbox>(&mut self, pattern: &str) -> &mut Self {
        let re = Regex::new(pattern).unwrap_or_else(|e| panic!("invalid mailbox route regex {pattern:?}: {e}"));
        self.routing::<M>(re)
    }

    /// Adds a closure route (`routing ->(inbound_email) { ... } => :custom`).
    pub fn routing_fn<M: Mailbox>(&mut self, f: impl Fn(&InboundEmail, &ParsedMail) -> bool + Send + Sync + 'static) -> &mut Self {
        self.routes.push(Route::new::<M>(Arc::new(FnMatcher(f))));
        self
    }

    /// Adds a custom [`RouteMatcher`] route (`routing CustomAddress.new => :custom`).
    pub fn routing_matcher<M: Mailbox>(&mut self, matcher: impl RouteMatcher + 'static) -> &mut Self {
        self.routes.push(Route::new::<M>(Arc::new(matcher)));
        self
    }

    /// Adds a catch-all `:all` route (`routing :all => :backstop`).
    pub fn routing_all<M: Mailbox>(&mut self) -> &mut Self {
        self.routing::<M>(All)
    }

    /// `ActionMailbox::Router#mailbox_for(inbound_email)`: returns the class name of
    /// the first matching mailbox, or `None`.
    pub fn mailbox_for(&self, inbound_email: &InboundEmail) -> Result<Option<&'static str>> {
        let mail = inbound_email.mail()?;
        Ok(self.routes.iter().find(|r| r.matches(inbound_email, &mail)).map(Route::mailbox_name))
    }

    /// `ActionMailbox::Router#route(inbound_email)`: dispatches to the first matching
    /// mailbox, or bounces the email and returns [`MailboxError::RoutingError`].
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
