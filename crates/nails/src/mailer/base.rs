//! `ActionMailer::Base`, `Callbacks`, `Rescuable`, `Parameterized`, `MessageDelivery`,
//! `QueuedDelivery`, and deferred `MailerDeliveryJob`.

use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::{Arc, RwLock};
use std::time::Instant;

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::jobs::{EnqueuedJob, Job};
use crate::mailer::delivery::{self, DeliveryMethod, FileSettings, MailInterceptor, MailObserver, SendmailSettings, SmtpSettings, deliver_message};
use crate::mailer::message::{Attachment, DeliveryOptions, Mail, MailError, Message};
use crate::mailer::previews::PreviewInterceptor;

/// Exact Rails `ActionMailer::MessageDelivery::ALREADY_PROCESSED_MESSAGE`.
pub const ALREADY_PROCESSED_MESSAGE: &str = "You've accessed the message before asking to \
deliver it later, so you may have made local changes that would \
be silently lost if we enqueued a job to deliver it. Why? Only \
the mailer method *arguments* are passed with the delivery job! \
Do not access the message in any way if you mean to deliver it \
later. Workarounds: 1. don't touch the message before calling \
#deliver_later, 2. only touch the message *within your mailer \
method*, or 3. use a custom Active Job instead of #deliver_later.";

/// Class-level or global default headers (`default from: ..., reply_to: ...`).
#[derive(Clone, Debug, Default)]
pub struct MailerDefaults {
    pub from: Option<String>,
    pub reply_to: Option<String>,
    pub sender: Option<String>,
    pub return_path: Option<String>,
    pub to: Vec<String>,
    pub cc: Vec<String>,
    pub bcc: Vec<String>,
    pub subject: Option<String>,
    pub charset: Option<String>,
    pub content_type: Option<String>,
    pub mime_version: Option<String>,
    pub parts_order: Option<Vec<String>>,
    pub delivery_method: Option<String>,
    pub headers: Vec<(String, String)>,
}

impl MailerDefaults {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from(mut self, address: impl Into<String>) -> Self {
        self.from = Some(address.into());
        self
    }

    pub fn reply_to(mut self, address: impl Into<String>) -> Self {
        self.reply_to = Some(address.into());
        self
    }

    pub fn sender(mut self, address: impl Into<String>) -> Self {
        self.sender = Some(address.into());
        self
    }

    pub fn return_path(mut self, address: impl Into<String>) -> Self {
        self.return_path = Some(address.into());
        self
    }

    pub fn to(mut self, address: impl Into<String>) -> Self {
        self.to.push(address.into());
        self
    }

    pub fn cc(mut self, address: impl Into<String>) -> Self {
        self.cc.push(address.into());
        self
    }

    pub fn bcc(mut self, address: impl Into<String>) -> Self {
        self.bcc.push(address.into());
        self
    }

    pub fn subject(mut self, subject: impl Into<String>) -> Self {
        self.subject = Some(subject.into());
        self
    }

    pub fn charset(mut self, charset: impl Into<String>) -> Self {
        self.charset = Some(charset.into());
        self
    }

    pub fn content_type(mut self, content_type: impl Into<String>) -> Self {
        self.content_type = Some(content_type.into());
        self
    }

    pub fn mime_version(mut self, mime_version: impl Into<String>) -> Self {
        self.mime_version = Some(mime_version.into());
        self
    }

    pub fn parts_order<I, S>(mut self, order: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.parts_order = Some(order.into_iter().map(Into::into).collect());
        self
    }

    pub fn delivery_method(mut self, method: impl Into<String>) -> Self {
        self.delivery_method = Some(method.into());
        self
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

/// Per-invocation context passed to [`Mailer`] callbacks and actions.
pub struct MailerCtx {
    pub action_name: String,
    pub mailer_name: String,
    pub params: serde_json::Value,
    headers: Vec<(String, String)>,
    attachments: Vec<Attachment>,
    mail_was_called: bool,
    halted: bool,
    layout: Option<String>,
}

impl MailerCtx {
    pub(crate) fn new(mailer_name: String, action_name: String, params: serde_json::Value, layout: Option<String>) -> Self {
        Self { mailer_name, action_name, params, headers: Vec::new(), attachments: Vec::new(), mail_was_called: false, halted: false, layout }
    }

    /// Reads a parameter set via `MyMailer::with(json!({ ... }))`.
    pub fn param(&self, key: &str) -> Option<&serde_json::Value> {
        self.params.get(key)
    }

    /// Reads a string parameter from `params`.
    pub fn param_str(&self, key: &str) -> Option<&str> {
        self.params.get(key).and_then(serde_json::Value::as_str)
    }

    /// Appends a header (`headers["X-Foo"] = "bar"`).
    pub fn add_header(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.headers.push((name.into(), value.into()));
    }

    /// Replaces any existing header matching `name`.
    pub fn set_header(&mut self, name: impl Into<String>, value: impl Into<String>) {
        let name = name.into();
        self.headers.retain(|(k, _)| !k.eq_ignore_ascii_case(&name));
        self.headers.push((name, value.into()));
    }

    /// Adds a regular attachment before `ctx.mail()` is called.
    /// Returns [`MailError::LateAttachment`] if called after `ctx.mail()` (matching `LateAttachmentsProxy`).
    pub fn attach(&mut self, filename: impl Into<String>, body: impl Into<Vec<u8>>) -> Result<()> {
        if self.mail_was_called {
            return Err(Error::Mailer(MailError::LateAttachment(
                "Can't add attachments after `mail` was called.\nMake sure to use `attach` before calling `mail`.".into(),
            )));
        }
        self.attachments.push(Attachment::new(filename, body, false));
        Ok(())
    }

    /// Adds an inline attachment before `ctx.mail()` is called.
    pub fn attach_inline(&mut self, filename: impl Into<String>, body: impl Into<Vec<u8>>) -> Result<()> {
        if self.mail_was_called {
            return Err(Error::Mailer(MailError::LateAttachment(
                "Can't add attachments after `mail` was called.\nMake sure to use `attach_inline` before calling `mail`.".into(),
            )));
        }
        self.attachments.push(Attachment::new(filename, body, true));
        Ok(())
    }

    /// Adds a pre-configured [`Attachment`] before `ctx.mail()`.
    pub fn attach_with(&mut self, attachment: Attachment) -> Result<()> {
        if self.mail_was_called {
            return Err(Error::Mailer(MailError::LateAttachment(
                "Can't add attachments after `mail` was called.\nMake sure to use `attach_with` before calling `mail`.".into(),
            )));
        }
        self.attachments.push(attachment);
        Ok(())
    }

    /// Halts the current callback chain (`throw :abort` in `before_action` or `before_deliver`).
    pub fn halt(&mut self) {
        self.halted = true;
    }

    pub fn is_halted(&self) -> bool {
        self.halted
    }

    pub fn mail_was_called(&self) -> bool {
        self.mail_was_called
    }

    /// Builds a [`Mail`] pre-populated with `<mailer_name>/<action_name>`, layout,
    /// headers, and attachments accumulated in `before_action` / the action method.
    pub fn mail(&mut self) -> Mail {
        self.mail_was_called = true;
        let template = format!("{}/{}", self.mailer_name, self.action_name);
        let mut mail = Mail::new(&template).layout(self.layout.as_deref());
        for (k, v) in self.headers.drain(..) {
            mail = mail.header(k, v);
        }
        for att in self.attachments.drain(..) {
            mail = mail.attach_with(att);
        }
        mail
    }
}

type MailerActionNextFn<'a, M> = Box<dyn FnOnce(&mut M, &mut MailerCtx) -> Result<()> + 'a>;
type MailerDeliverNextFn<'a, M> = Box<dyn FnOnce(&mut M, &mut MailerCtx, &mut Message) -> Result<()> + 'a>;

/// Continuation passed to [`Mailer::around_action`].
pub struct MailerActionNext<'a, M>(MailerActionNextFn<'a, M>);

impl<M> MailerActionNext<'_, M> {
    pub fn call(self, mailer: &mut M, ctx: &mut MailerCtx) -> Result<()> {
        (self.0)(mailer, ctx)
    }
}

/// Continuation passed to [`Mailer::around_deliver`].
pub struct MailerDeliverNext<'a, M>(MailerDeliverNextFn<'a, M>);

impl<M> MailerDeliverNext<'_, M> {
    pub fn call(self, mailer: &mut M, ctx: &mut MailerCtx, message: &mut Message) -> Result<()> {
        (self.0)(mailer, ctx, message)
    }
}

/// `ActionMailer::Base` trait for structured mailers with defaults, callbacks,
/// parameterization (`with(params)`), `rescue_from`, and deferred `MailDeliveryJob`.
pub trait Mailer: Default + Send + Sync + 'static {
    /// Wire class name (e.g. `"UserMailer"`). Defaults to the short Rust type name.
    fn class_name() -> &'static str
    where
        Self: Sized,
    {
        std::any::type_name::<Self>().rsplit("::").next().unwrap_or(std::any::type_name::<Self>())
    }

    /// Underscored mailer view path (`"user_mailer"`).
    fn mailer_name() -> String
    where
        Self: Sized,
    {
        cruet::to_snake_case(Self::class_name())
    }

    /// `default from: ..., reply_to: ...` — evaluated right before rendering so it can
    /// read instance state populated in `before_action` and `ctx.params`.
    fn default_headers(&self, _ctx: &MailerCtx) -> MailerDefaults {
        MailerDefaults::default()
    }

    /// `layout "mailer"`. Return `None` to render without a layout.
    fn layout(&self) -> Option<&str> {
        Some("mailer")
    }

    /// `self.deliver_later_queue_name = :mailers`.
    fn deliver_later_queue_name() -> &'static str
    where
        Self: Sized,
    {
        "mailers"
    }

    /// Per-mailer `delivery_method` override (`None` inherits the global setting).
    fn delivery_method() -> Option<&'static str>
    where
        Self: Sized,
    {
        None
    }

    /// `before_action`: set up instance state, headers, or attachments; call `ctx.halt()` to abort.
    fn before_action(&mut self, _ctx: &mut MailerCtx) -> Result<()> {
        Ok(())
    }

    /// `after_action`: runs after the action unless `before_action` halted.
    fn after_action(&mut self, _ctx: &mut MailerCtx) -> Result<()> {
        Ok(())
    }

    /// `around_action`: wraps `before_action` -> action -> `after_action`.
    fn around_action(&mut self, ctx: &mut MailerCtx, next: MailerActionNext<'_, Self>) -> Result<()> {
        next.call(self, ctx)
    }

    /// `before_deliver`: runs right before the message is delivered; call `ctx.halt()` to skip delivery.
    fn before_deliver(&mut self, _ctx: &mut MailerCtx, _message: &mut Message) -> Result<()> {
        Ok(())
    }

    /// `after_deliver`: runs after delivery unless `before_deliver` halted.
    fn after_deliver(&mut self, _ctx: &mut MailerCtx, _message: &Message) -> Result<()> {
        Ok(())
    }

    /// `around_deliver`: wraps `before_deliver` -> delivery -> `after_deliver`.
    fn around_deliver(&mut self, ctx: &mut MailerCtx, message: &mut Message, next: MailerDeliverNext<'_, Self>) -> Result<()> {
        next.call(self, ctx, message)
    }

    /// `rescue_from`: handles errors raised during action processing, delivery,
    /// or `MailerDeliveryJob` execution. Return `Ok(())` when handled, or `Err(error)` to re-raise.
    fn rescue_from(&mut self, _ctx: &mut MailerCtx, error: Error) -> Result<()> {
        Err(error)
    }

    /// Dispatches an action by name with JSON arguments. Returning `Ok(None)` models
    /// Rails' `NullMail` (action didn't call `mail`, so nothing is delivered and deliver callbacks skip).
    fn dispatch(&mut self, action: &str, args: &[serde_json::Value], ctx: &mut MailerCtx) -> Result<Option<Mail>>;

    /// `MyMailer.with(params)` (`ActionMailer::Parameterized`).
    fn with(params: serde_json::Value) -> ParameterizedMailer<Self>
    where
        Self: Sized,
    {
        ParameterizedMailer { params, _marker: PhantomData }
    }

    /// Creates a lazy [`MessageDelivery`] for `action` with optional JSON `args`.
    fn action(action: impl Into<String>, args: Vec<serde_json::Value>) -> MessageDelivery
    where
        Self: Sized,
    {
        MessageDelivery::for_mailer::<Self>(action.into(), None, args)
    }
}

/// `ActionMailer::Parameterized::Mailer`: returned by `MyMailer::with(params)`.
pub struct ParameterizedMailer<M: Mailer> {
    params: serde_json::Value,
    _marker: PhantomData<M>,
}

impl<M: Mailer> ParameterizedMailer<M> {
    /// Invokes `action` with the bound parameters, returning a lazy [`MessageDelivery`].
    pub fn action(self, action: impl Into<String>, args: Vec<serde_json::Value>) -> MessageDelivery {
        MessageDelivery::for_mailer::<M>(action.into(), Some(self.params), args)
    }
}

trait ErasedMailerRunner: Send + Sync {
    fn class_name(&self) -> &'static str;
    fn queue_name(&self) -> &'static str;
    fn process_only(&self, action: &str, params: Option<&serde_json::Value>, args: &[serde_json::Value]) -> Result<Option<Message>>;
    fn deliver(&self, action: &str, params: Option<&serde_json::Value>, args: &[serde_json::Value], force: bool) -> Result<Option<Message>>;
    fn deliver_rendered(&self, action: &str, params: Option<&serde_json::Value>, message: &mut Message, force: bool) -> Result<()>;
    fn rescue_job_error(&self, action: &str, params: Option<&serde_json::Value>, error: Error) -> Result<()>;
}

struct TypedMailerRunner<M: Mailer>(PhantomData<M>);

impl<M: Mailer> TypedMailerRunner<M> {
    fn run_action(mailer: &mut M, action: &str, args: &[serde_json::Value], ctx: &mut MailerCtx) -> Result<Option<Message>> {
        let started = Instant::now();
        let mut rendered: Option<Message> = None;
        let run_result = mailer.around_action(
            ctx,
            MailerActionNext(Box::new(|m, c| {
                m.before_action(c)?;
                if c.is_halted() {
                    return Ok(());
                }
                let maybe_mail = m.dispatch(action, args, c)?;
                if let Some(mut mail) = maybe_mail {
                    let defaults = m.default_headers(c);
                    mail = mail.apply_defaults(&defaults).mailer_class_name(format!("{}#{action}", M::class_name()));
                    if let Some(dm) = M::delivery_method() {
                        mail = mail.delivery_method(dm);
                    }
                    rendered = Some(mail.render()?);
                }
                if !c.is_halted() {
                    m.after_action(c)?;
                }
                Ok(())
            })),
        );
        if let Err(err) = run_result {
            mailer.rescue_from(ctx, err)?;
            return Ok(None);
        }
        if let Some(ref msg) = rendered {
            crate::log(format!("{}: processed outbound mail in {:.1}ms", msg.mailer, started.elapsed().as_secs_f64() * 1000.0));
        }
        Ok(rendered)
    }

    fn run_deliver(mailer: &mut M, ctx: &mut MailerCtx, message: &mut Message, force: bool) -> Result<()> {
        ctx.halted = false;
        let res = mailer.around_deliver(
            ctx,
            message,
            MailerDeliverNext(Box::new(|m, c, msg| {
                m.before_deliver(c, msg)?;
                if c.is_halted() {
                    return Ok(());
                }
                deliver_message(msg, force)?;
                if !c.is_halted() {
                    m.after_deliver(c, msg)?;
                }
                Ok(())
            })),
        );
        if let Err(err) = res {
            mailer.rescue_from(ctx, err)?;
        }
        Ok(())
    }
}

impl<M: Mailer> ErasedMailerRunner for TypedMailerRunner<M> {
    fn class_name(&self) -> &'static str {
        M::class_name()
    }

    fn queue_name(&self) -> &'static str {
        M::deliver_later_queue_name()
    }

    fn process_only(&self, action: &str, params: Option<&serde_json::Value>, args: &[serde_json::Value]) -> Result<Option<Message>> {
        let mut mailer = M::default();
        let layout = mailer.layout().map(ToString::to_string);
        let mut ctx = MailerCtx::new(M::mailer_name(), action.to_string(), params.cloned().unwrap_or(serde_json::Value::Null), layout);
        Self::run_action(&mut mailer, action, args, &mut ctx)
    }

    fn deliver(&self, action: &str, params: Option<&serde_json::Value>, args: &[serde_json::Value], force: bool) -> Result<Option<Message>> {
        let mut mailer = M::default();
        let layout = mailer.layout().map(ToString::to_string);
        let mut ctx = MailerCtx::new(M::mailer_name(), action.to_string(), params.cloned().unwrap_or(serde_json::Value::Null), layout);
        let Some(mut msg) = Self::run_action(&mut mailer, action, args, &mut ctx)? else {
            return Ok(None);
        };
        Self::run_deliver(&mut mailer, &mut ctx, &mut msg, force)?;
        Ok(Some(msg))
    }

    fn deliver_rendered(&self, action: &str, params: Option<&serde_json::Value>, message: &mut Message, force: bool) -> Result<()> {
        let mut mailer = M::default();
        let layout = mailer.layout().map(ToString::to_string);
        let mut ctx = MailerCtx::new(M::mailer_name(), action.to_string(), params.cloned().unwrap_or(serde_json::Value::Null), layout);
        Self::run_deliver(&mut mailer, &mut ctx, message, force)
    }

    fn rescue_job_error(&self, action: &str, params: Option<&serde_json::Value>, error: Error) -> Result<()> {
        let mut mailer = M::default();
        let layout = mailer.layout().map(ToString::to_string);
        let mut ctx = MailerCtx::new(M::mailer_name(), action.to_string(), params.cloned().unwrap_or(serde_json::Value::Null), layout);
        mailer.rescue_from(&mut ctx, error)
    }
}

/// `ActionMailer::MessageDelivery`: lazy wrapper around a mailer action call.
///
/// Matches Rails' lazy semantics: accessing `.message()` processes the mailer
/// immediately, and calling `.deliver_later()` after `.message()` fails with
/// [`ALREADY_PROCESSED_MESSAGE`].
pub struct MessageDelivery {
    runner: Arc<dyn ErasedMailerRunner>,
    action: String,
    params: Option<serde_json::Value>,
    args: Vec<serde_json::Value>,
    processed: bool,
    rendered: Option<Message>,
}

impl MessageDelivery {
    fn for_mailer<M: Mailer>(action: String, params: Option<serde_json::Value>, args: Vec<serde_json::Value>) -> Self {
        Self { runner: Arc::new(TypedMailerRunner::<M>(PhantomData)), action, params, args, processed: false, rendered: None }
    }

    /// Mailer class name (e.g. `"UserMailer"`).
    pub fn mailer_class(&self) -> &'static str {
        self.runner.class_name()
    }

    /// Mailer action name (e.g. `"welcome"`).
    pub fn action_name(&self) -> &str {
        &self.action
    }

    /// Parameterized mailer params, if created via `MyMailer::with(...)`.
    pub fn params(&self) -> Option<&serde_json::Value> {
        self.params.as_ref()
    }

    /// Action arguments.
    pub fn args(&self) -> &[serde_json::Value] {
        &self.args
    }

    /// `MessageDelivery#processed?`: whether the mailer action has already been executed.
    pub fn is_processed(&self) -> bool {
        self.processed
    }

    /// `MessageDelivery#message`: lazily runs the mailer action and returns the rendered [`Message`]
    /// (`None` if the action returned `NullMail` or halted in `before_action`).
    pub fn message(&mut self) -> Result<Option<&Message>> {
        if !self.processed {
            self.rendered = self.runner.process_only(&self.action, self.params.as_ref(), &self.args)?;
            self.processed = true;
        }
        Ok(self.rendered.as_ref())
    }

    /// `MessageDelivery#deliver_now`: processes (if not already processed) and delivers the email.
    pub fn deliver_now(&mut self) -> Result<Option<Message>> {
        self.deliver_now_inner(false)
    }

    /// `MessageDelivery#deliver_now!`: delivers bypassing `perform_deliveries` and `raise_delivery_errors`.
    pub fn deliver_now_bang(&mut self) -> Result<Option<Message>> {
        self.deliver_now_inner(true)
    }

    fn deliver_now_inner(&mut self, force: bool) -> Result<Option<Message>> {
        if self.processed {
            let Some(msg) = self.rendered.as_mut() else {
                return Ok(None);
            };
            self.runner.deliver_rendered(&self.action, self.params.as_ref(), msg, force)?;
            return Ok(self.rendered.clone());
        }
        self.processed = true;
        let delivered = self.runner.deliver(&self.action, self.params.as_ref(), &self.args, force)?;
        self.rendered.clone_from(&delivered);
        Ok(delivered)
    }

    /// `MessageDelivery#deliver_later`: enqueues [`MailerDeliveryJob`] to run the mailer in Active Job.
    pub fn deliver_later(&self) -> Result<EnqueuedJob> {
        self.enqueue_delivery("deliver_now", &DeliveryOptions::default())
    }

    /// `MessageDelivery#deliver_later(wait:, wait_until:, queue:, priority:)`.
    pub fn deliver_later_with(&self, options: DeliveryOptions) -> Result<EnqueuedJob> {
        self.enqueue_delivery("deliver_now", &options)
    }

    /// `MessageDelivery#deliver_later!`: enqueues a forced delivery.
    pub fn deliver_later_bang(&self) -> Result<EnqueuedJob> {
        self.enqueue_delivery("deliver_now!", &DeliveryOptions::default())
    }

    /// `MessageDelivery#deliver_later!(wait:, wait_until:, queue:, priority:)`.
    pub fn deliver_later_bang_with(&self, options: DeliveryOptions) -> Result<EnqueuedJob> {
        self.enqueue_delivery("deliver_now!", &options)
    }

    fn build_delivery_job(&self, delivery_method: &str) -> Result<MailerDeliveryJob> {
        if self.processed {
            return Err(Error::Mailer(MailError::AlreadyProcessed(ALREADY_PROCESSED_MESSAGE.into())));
        }
        Ok(MailerDeliveryJob {
            mailer: self.runner.class_name().to_string(),
            action: self.action.clone(),
            delivery_method: delivery_method.to_string(),
            params: self.params.clone(),
            args: self.args.clone(),
            queue_name: Some(self.runner.queue_name().to_string()),
        })
    }

    fn enqueue_delivery(&self, delivery_method: &str, options: &DeliveryOptions) -> Result<EnqueuedJob> {
        let job = self.build_delivery_job(delivery_method)?;
        options.apply_to(job).perform_later()
    }
}

/// `ActionMailer.deliver_all_later(*deliveries, **options)`: enqueues many
/// [`MessageDelivery`] jobs in a single batch via `ActiveJob.perform_all_later`.
pub fn deliver_all_later(deliveries: &[MessageDelivery], options: DeliveryOptions) -> Result<Vec<EnqueuedJob>> {
    deliver_all_later_inner("deliver_now", deliveries, &options)
}

/// `ActionMailer.deliver_all_later!(*deliveries, **options)`.
pub fn deliver_all_later_bang(deliveries: &[MessageDelivery], options: DeliveryOptions) -> Result<Vec<EnqueuedJob>> {
    deliver_all_later_inner("deliver_now!", deliveries, &options)
}

fn deliver_all_later_inner(method: &str, deliveries: &[MessageDelivery], options: &DeliveryOptions) -> Result<Vec<EnqueuedJob>> {
    let mut pending = Vec::with_capacity(deliveries.len());
    for d in deliveries {
        let job = d.build_delivery_job(method)?;
        pending.push(options.apply_to(job).into_pending()?);
    }
    crate::jobs::perform_all_later(pending)
}

/// Deferred `ActionMailer::MailDeliveryJob` that invokes a registered [`Mailer`]
/// inside Active Job, routing errors through the mailer's `rescue_from`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MailerDeliveryJob {
    pub mailer: String,
    pub action: String,
    pub delivery_method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_name: Option<String>,
}

impl Job for MailerDeliveryJob {
    fn queue(&self) -> &str {
        self.queue_name.as_deref().unwrap_or("mailers")
    }

    fn perform(&mut self, _ctx: &mut crate::jobs::JobCtx) -> Result<()> {
        let runner = lookup_mailer(&self.mailer).ok_or_else(|| {
            Error::Mailer(MailError::UnknownMailer(format!(
                "Mailer '{}' is not registered; register it with `Application::mailer(|m| m.register::<{}>())`",
                self.mailer, self.mailer
            )))
        })?;
        let force = self.delivery_method == "deliver_now!";
        if let Err(err) = runner.deliver(&self.action, self.params.as_ref(), &self.args, force) {
            runner.rescue_job_error(&self.action, self.params.as_ref(), err)?;
        }
        Ok(())
    }
}

static MAILER_REGISTRY: RwLock<Option<HashMap<String, Arc<dyn ErasedMailerRunner>>>> = RwLock::new(None);

fn lookup_mailer(name: &str) -> Option<Arc<dyn ErasedMailerRunner>> {
    MAILER_REGISTRY.read().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref()?.get(name).cloned()
}

/// Registers a [`Mailer`] type globally so [`MailerDeliveryJob`] can execute it.
pub fn register_mailer<M: Mailer>() {
    let mut guard = MAILER_REGISTRY.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    let map = guard.get_or_insert_with(HashMap::new);
    map.insert(M::class_name().to_string(), Arc::new(TypedMailerRunner::<M>(PhantomData)));
}

/// Configuration builder for `Application::mailer(|m| ...)`.
#[derive(Default)]
pub struct MailerConfig {
    mailers: HashMap<String, Arc<dyn ErasedMailerRunner>>,
    delivery_method: Option<String>,
    perform_deliveries: Option<bool>,
    raise_delivery_errors: Option<bool>,
    show_previews: Option<bool>,
    default_options: Option<MailerDefaults>,
    smtp_settings: Option<SmtpSettings>,
    file_settings: Option<FileSettings>,
    sendmail_settings: Option<SendmailSettings>,
    custom_methods: Vec<(String, Arc<dyn DeliveryMethod>)>,
    interceptors: Vec<Arc<dyn MailInterceptor>>,
    observers: Vec<Arc<dyn MailObserver>>,
    preview_interceptors: Vec<Arc<dyn PreviewInterceptor>>,
}

impl MailerConfig {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a [`Mailer`] class for deferred `deliver_later` via [`MailerDeliveryJob`].
    pub fn register<M: Mailer>(&mut self) -> &mut Self {
        self.mailers.insert(M::class_name().to_string(), Arc::new(TypedMailerRunner::<M>(PhantomData)));
        self
    }

    pub fn delivery_method(&mut self, method: impl Into<String>) -> &mut Self {
        self.delivery_method = Some(method.into());
        self
    }

    pub fn add_delivery_method(&mut self, name: impl Into<String>, method: Arc<dyn DeliveryMethod>) -> &mut Self {
        self.custom_methods.push((name.into(), method));
        self
    }

    pub fn perform_deliveries(&mut self, perform: bool) -> &mut Self {
        self.perform_deliveries = Some(perform);
        self
    }

    pub fn raise_delivery_errors(&mut self, raise: bool) -> &mut Self {
        self.raise_delivery_errors = Some(raise);
        self
    }

    pub fn show_previews(&mut self, show: bool) -> &mut Self {
        self.show_previews = Some(show);
        self
    }

    pub fn default_options(&mut self, defaults: MailerDefaults) -> &mut Self {
        self.default_options = Some(defaults);
        self
    }

    pub fn smtp_settings(&mut self, settings: SmtpSettings) -> &mut Self {
        self.smtp_settings = Some(settings);
        self
    }

    pub fn file_settings(&mut self, settings: FileSettings) -> &mut Self {
        self.file_settings = Some(settings);
        self
    }

    pub fn sendmail_settings(&mut self, settings: SendmailSettings) -> &mut Self {
        self.sendmail_settings = Some(settings);
        self
    }

    pub fn register_interceptor(&mut self, interceptor: Arc<dyn MailInterceptor>) -> &mut Self {
        self.interceptors.push(interceptor);
        self
    }

    pub fn register_observer(&mut self, observer: Arc<dyn MailObserver>) -> &mut Self {
        self.observers.push(observer);
        self
    }

    pub fn register_preview_interceptor(&mut self, interceptor: Arc<dyn PreviewInterceptor>) -> &mut Self {
        self.preview_interceptors.push(interceptor);
        self
    }

    pub(crate) fn install(self) {
        {
            let mut guard = MAILER_REGISTRY.write().unwrap_or_else(std::sync::PoisonError::into_inner);
            *guard = Some(self.mailers);
        }
        if let Some(dm) = self.delivery_method {
            delivery::set_delivery_method(Some(dm));
        }
        if let Some(pd) = self.perform_deliveries {
            delivery::set_perform_deliveries(pd);
        }
        if let Some(rde) = self.raise_delivery_errors {
            delivery::set_raise_delivery_errors(rde);
        }
        if let Some(sp) = self.show_previews {
            delivery::set_show_previews(Some(sp));
        }
        if let Some(defaults) = self.default_options {
            delivery::set_default_options(defaults);
        }
        if let Some(smtp) = self.smtp_settings {
            delivery::set_smtp_settings(Some(smtp));
        }
        if let Some(file) = self.file_settings {
            delivery::set_file_settings(file);
        }
        if let Some(sm) = self.sendmail_settings {
            delivery::set_sendmail_settings(sm);
        }
        for (name, method) in self.custom_methods {
            delivery::add_delivery_method(name, method);
        }
        for interceptor in self.interceptors {
            delivery::register_interceptor(interceptor);
        }
        for observer in self.observers {
            delivery::register_observer(observer);
        }
        for preview_interceptor in self.preview_interceptors {
            super::previews::register_preview_interceptor(preview_interceptor);
        }
    }
}
