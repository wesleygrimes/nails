//! `ActionMailbox::Base` and `ActionMailbox::Callbacks`.

use std::fmt;

use crate::error::{Error, Result};
use crate::jobs::EnqueuedJob;
use crate::mailbox::inbound_email::InboundEmail;
use crate::mailer::{Mail, Message, MessageDelivery, ParsedMail};

/// Errors produced by Action Mailbox (`ActionMailbox::*`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MailboxError {
    /// `ActionMailbox::Router::RoutingError`: no route matched the inbound email.
    RoutingError(String),
    /// Missing required ingress password or provider signing/API key.
    MissingCredentials(String),
    /// Malformed webhook payload (`422 Unprocessable Content`).
    MalformedPayload(String),
    /// Other mailbox processing error.
    Other(String),
}

impl MailboxError {
    pub fn class_name(&self) -> &'static str {
        match self {
            MailboxError::RoutingError(_) => "ActionMailbox::Router::RoutingError",
            MailboxError::MissingCredentials(_) => "ArgumentError",
            MailboxError::MalformedPayload(_) => "ActionMailbox::MalformedPayloadError",
            MailboxError::Other(_) => "ActionMailbox::Error",
        }
    }
}

impl fmt::Display for MailboxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MailboxError::RoutingError(m) | MailboxError::MissingCredentials(m) | MailboxError::MalformedPayload(m) | MailboxError::Other(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for MailboxError {}

/// Any mail object accepted by `MailboxCtx::bounce_with` / `MailboxCtx::bounce_now_with`
/// (both [`Mail`] and [`MessageDelivery`]).
pub trait BounceMessage {
    fn bounce_deliver_later(self) -> Result<EnqueuedJob>;
    fn bounce_deliver_now(self) -> Result<Option<Message>>;
}

impl BounceMessage for Mail {
    fn bounce_deliver_later(self) -> Result<EnqueuedJob> {
        self.deliver_later()
    }

    fn bounce_deliver_now(self) -> Result<Option<Message>> {
        self.deliver_now().map(Some)
    }
}

impl BounceMessage for MessageDelivery {
    fn bounce_deliver_later(self) -> Result<EnqueuedJob> {
        self.deliver_later()
    }

    fn bounce_deliver_now(self) -> Result<Option<Message>> {
        self.deliver_now()
    }
}

/// Processing context passed to [`Mailbox`] callbacks and [`Mailbox::process`].
#[derive(Debug)]
pub struct MailboxCtx<'a> {
    inbound_email: &'a mut InboundEmail,
    mail: ParsedMail,
}

impl<'a> MailboxCtx<'a> {
    fn new(inbound_email: &'a mut InboundEmail) -> Result<Self> {
        let mail = inbound_email.mail()?;
        Ok(Self { inbound_email, mail })
    }

    /// The `ActionMailbox::InboundEmail` record being processed.
    pub fn inbound_email(&self) -> &InboundEmail {
        self.inbound_email
    }

    /// Mutable reference to the `InboundEmail` record.
    pub fn inbound_email_mut(&mut self) -> &mut InboundEmail {
        self.inbound_email
    }

    /// The parsed RFC 5322 email (`inbound_email.mail`).
    pub fn mail(&self) -> &ParsedMail {
        &self.mail
    }

    /// Marks the inbound email as `:delivered` (`delivered!`).
    pub fn delivered_bang(&mut self) -> Result<()> {
        self.inbound_email.delivered_bang()
    }

    /// Marks the inbound email as `:bounced` (`bounced!`), halting any remaining
    /// `before_processing` / `process` / `after_processing` steps.
    pub fn bounced_bang(&mut self) -> Result<()> {
        self.inbound_email.bounced_bang()
    }

    /// `ActionMailbox::Base#finished_processing?`: `delivered? || bounced?`.
    pub fn finished_processing(&self) -> bool {
        self.inbound_email.is_delivered() || self.inbound_email.is_bounced()
    }

    /// `ActionMailbox::Base#bounce_with(message)`: marks the inbound email `:bounced`
    /// and enqueues `message` via `deliver_later`.
    pub fn bounce_with(&mut self, message: impl BounceMessage) -> Result<EnqueuedJob> {
        if self.finished_processing() {
            return Err(Error::Mailbox(MailboxError::Other(format!(
                "Inbound email {} already finished processing ({})",
                self.inbound_email.id, self.inbound_email.status
            ))));
        }
        self.inbound_email.bounced_bang()?;
        message.bounce_deliver_later()
    }

    /// `ActionMailbox::Base#bounce_now_with(message)`: marks the inbound email `:bounced`
    /// and sends `message` immediately via `deliver_now`.
    pub fn bounce_now_with(&mut self, message: impl BounceMessage) -> Result<Option<Message>> {
        if self.finished_processing() {
            return Err(Error::Mailbox(MailboxError::Other(format!(
                "Inbound email {} already finished processing ({})",
                self.inbound_email.id, self.inbound_email.status
            ))));
        }
        self.inbound_email.bounced_bang()?;
        message.bounce_deliver_now()
    }
}

type MailboxNextFn<'a, M> = Box<dyn FnOnce(&mut M, &mut MailboxCtx<'_>) -> Result<()> + 'a>;

/// Continuation passed to [`Mailbox::around_processing`].
pub struct MailboxNext<'a, M>(MailboxNextFn<'a, M>);

impl<M> fmt::Debug for MailboxNext<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MailboxNext").finish_non_exhaustive()
    }
}

impl<M> MailboxNext<'_, M> {
    pub fn call(self, mailbox: &mut M, ctx: &mut MailboxCtx<'_>) -> Result<()> {
        (self.0)(mailbox, ctx)
    }
}

/// `ActionMailbox::Base`: implement on each application mailbox struct.
///
/// Lifecycle matches Rails line-for-line:
/// 1. `inbound_email.processing!()`
/// 2. `around_processing` -> `before_processing`
/// 3. If `finished_processing()` (e.g. `bounced!()` or `delivered!()` in `before_processing`),
///    skip `process` and `after_processing` (matching `Callbacks::TERMINATOR` + `skip_after_callbacks_if_terminated: true`).
/// 4. Otherwise call `process`, then `after_processing` (unless terminated during `process`).
/// 5. On `Ok(())`, call `inbound_email.delivered!()` unless already bounced.
/// 6. On `Err(e)`, call `inbound_email.failed!()`, then invoke `rescue_from(ctx, e)`
///    (which may call `ctx.bounced_bang()` and return `Ok(())`, or return `Err(e)`).
pub trait Mailbox: Default + Send + Sync + 'static {
    /// Mailbox class name (e.g. `"SupportMailbox"`).
    fn class_name() -> &'static str
    where
        Self: Sized,
    {
        std::any::type_name::<Self>().rsplit("::").next().unwrap_or(std::any::type_name::<Self>())
    }

    /// `before_processing` callback. Call `ctx.bounced_bang()` / `ctx.bounce_with(...)` to halt.
    fn before_processing(&mut self, _ctx: &mut MailboxCtx<'_>) -> Result<()> {
        Ok(())
    }

    /// Main inbound email handler (`def process`).
    fn process(&mut self, ctx: &mut MailboxCtx<'_>) -> Result<()>;

    /// `after_processing` callback (skipped if halted in `before_processing` or `process`).
    fn after_processing(&mut self, _ctx: &mut MailboxCtx<'_>) -> Result<()> {
        Ok(())
    }

    /// `around_processing` callback wrapping `before_processing` -> `process` -> `after_processing`.
    fn around_processing(&mut self, ctx: &mut MailboxCtx<'_>, next: MailboxNext<'_, Self>) -> Result<()> {
        next.call(self, ctx)
    }

    /// `rescue_from`: invoked after `inbound_email.failed!()` when processing returns an error.
    /// Return `Ok(())` to swallow the error (e.g. after calling `ctx.bounced_bang()`), or `Err(error)` to re-raise.
    fn rescue_from(&mut self, _ctx: &mut MailboxCtx<'_>, error: Error) -> Result<()> {
        Err(error)
    }

    /// `MyMailbox.receive(inbound_email)`.
    fn receive(inbound_email: &mut InboundEmail) -> Result<()>
    where
        Self: Sized,
    {
        receive::<Self>(inbound_email)
    }
}

/// Executes `M::receive(inbound_email)` with Rails' exact status tracking,
/// callback termination, and `rescue_from` order.
pub fn receive<M: Mailbox>(inbound_email: &mut InboundEmail) -> Result<()> {
    let mut mailbox = M::default();
    let mut ctx = MailboxCtx::new(inbound_email)?;

    let tracked = (|| -> Result<()> {
        ctx.inbound_email.processing_bang()?;
        let res = mailbox.around_processing(
            &mut ctx,
            MailboxNext(Box::new(|mb, c| {
                mb.before_processing(c)?;
                if c.finished_processing() {
                    return Ok(());
                }
                mb.process(c)?;
                if !c.finished_processing() {
                    mb.after_processing(c)?;
                }
                Ok(())
            })),
        );
        match res {
            Ok(()) => {
                if !ctx.inbound_email.is_bounced() && !ctx.inbound_email.is_delivered() {
                    ctx.inbound_email.delivered_bang()?;
                }
                Ok(())
            }
            Err(err) => {
                ctx.inbound_email.failed_bang()?;
                Err(err)
            }
        }
    })();

    match tracked {
        Ok(()) => Ok(()),
        Err(err) => mailbox.rescue_from(&mut ctx, err),
    }
}
