//! Structured `ActionMailer::Base` trait, defaults, callbacks, parameterized
//! mailers (`Mailer::with(params)`), lazy [`MessageDelivery`], deferred
//! [`MailerDeliveryJob`], and `deliver_all_later`.

use std::collections::HashMap;
use std::fmt;
use std::marker::PhantomData;
use std::sync::{Arc, Mutex, RwLock};

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::jobs::{EnqueuedJob, Job, JobCtx};
use crate::mailer::delivery::{self, DeliveryMode, deliver_message};
use crate::mailer::message::{Attachment, DeliveryOptions, Mail, MailError, MailerDefaults, Message};

/// Exact Rails error message when `deliver_later` is called after `MessageDelivery#message`.
pub const ALREADY_PROCESSED_MESSAGE: &str = "You've accessed the message before asking to deliver it later, so you may have made local changes that would be silently lost if we enqueued a job to deliver it. Why? Only the mailer method *arguments* are passed with the delivery job! Do not access the message in any way if you mean to deliver it later. Workarounds: 1. don't touch the message before calling #deliver_later, 2. only touch the message *within your mailer method*, or 3. use a custom Active Job instead of #deliver_later.";

/// Normalizes `#[nails::mailer]` action return types (`Mail`, `Option<Mail>`, `Result<Mail>`, `Result<Option<Mail>>`).
pub trait IntoMailResult {
    fn into_mail_result(self) -> Result<Option<Mail>>;
}

impl IntoMailResult for Mail {
    fn into_mail_result(self) -> Result<Option<Mail>> {
        Ok(Some(self))
    }
}

impl IntoMailResult for Option<Mail> {
    fn into_mail_result(self) -> Result<Option<Mail>> {
        Ok(self)
    }
}

impl IntoMailResult for Result<Mail> {
    fn into_mail_result(self) -> Result<Option<Mail>> {
        self.map(Some)
    }
}

impl IntoMailResult for Result<Option<Mail>> {
    fn into_mail_result(self) -> Result<Option<Mail>> {
        self
    }
}

/// Execution context passed to [`Mailer`] callbacks and actions.
#[derive(Clone, Debug)]
pub struct MailerCtx {
    pub mailer_path: String,
    pub action_name: String,
    pub params: serde_json::Value,
    headers: Vec<(String, String)>,
    attachments: Vec<Attachment>,
    mail_called: bool,
    halted: bool,
}

impl MailerCtx {
    pub fn new(mailer_path: impl Into<String>, action_name: impl Into<String>, params: Option<serde_json::Value>) -> Self {
        Self {
            mailer_path: mailer_path.into(),
            action_name: action_name.into(),
            params: params.unwrap_or_else(|| serde_json::Value::Object(serde_json::Map::new())),
            headers: Vec::new(),
            attachments: Vec::new(),
            mail_called: false,
            halted: false,
        }
    }

    pub fn param(&self, key: &str) -> Option<&serde_json::Value> {
        self.params.get(key)
    }

    pub fn param_str(&self, key: &str) -> Option<&str> {
        self.params.get(key).and_then(serde_json::Value::as_str)
    }

    pub fn add_header(&mut self, name: impl Into<String>, value: impl Into<String>) -> &mut Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// `attachments[filename] = body` (errors if called after `ctx.mail()`, matching `LateAttachmentsProxy`).
    pub fn attach(&mut self, filename: impl Into<String>, body: impl Into<Vec<u8>>) -> Result<&Attachment> {
        self.push_attachment(Attachment::new(filename, body))
    }

    /// `attachments.inline[filename] = body` (returns the attachment so templates can use `att.url()`).
    pub fn attach_inline(&mut self, filename: impl Into<String>, body: impl Into<Vec<u8>>) -> Result<&Attachment> {
        self.push_attachment(Attachment::inline(filename, body))
    }

    pub fn attach_with(&mut self, attachment: Attachment) -> Result<&Attachment> {
        self.push_attachment(attachment)
    }

    fn push_attachment(&mut self, attachment: Attachment) -> Result<&Attachment> {
        if self.mail_called {
            return Err(Error::Mailer(MailError::LateAttachment(
                "Can't add attachments after `mail` was called.\nMake sure to use `ctx.attach(...)` before calling `ctx.mail()`.".into(),
            )));
        }
        self.attachments.push(attachment);
        self.attachments.last().ok_or_else(|| Error::Other("unreachable: empty attachments after push".into()))
    }

    /// Halts the current callback chain (`throw :abort`).
    pub fn halt(&mut self) {
        self.halted = true;
    }

    pub fn is_halted(&self) -> bool {
        self.halted
    }

    /// Builds a [`Mail`] pre-populated with `<mailer_path>/<action_name>`, staged
    /// headers, and staged attachments. Subsequent `ctx.attach*` calls return [`MailError::LateAttachment`].
    pub fn mail(&mut self) -> Mail {
        self.mail_called = true;
        let mut m = Mail::new(&format!("{}/{}", self.mailer_path, self.action_name));
        for (k, v) in self.headers.drain(..) {
            m = m.header(k, v);
        }
        for att in self.attachments.drain(..) {
            m = m.attach_with(att);
        }
        m
    }
}

type MailerActionNextFn<'a, M> = Box<dyn FnOnce(&mut M, &mut MailerCtx) -> Result<Option<Mail>> + 'a>;
type MailerDeliverNextFn<'a, M> = Box<dyn FnOnce(&mut M, &mut MailerCtx, &mut Message) -> Result<()> + 'a>;

/// Continuation passed to [`Mailer::around_action`].
pub struct MailerActionNext<'a, M>(MailerActionNextFn<'a, M>);

impl<M> fmt::Debug for MailerActionNext<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MailerActionNext").finish_non_exhaustive()
    }
}

impl<M> MailerActionNext<'_, M> {
    pub fn call(self, mailer: &mut M, ctx: &mut MailerCtx) -> Result<Option<Mail>> {
        (self.0)(mailer, ctx)
    }
}

/// Continuation passed to [`Mailer::around_deliver`].
pub struct MailerDeliverNext<'a, M>(MailerDeliverNextFn<'a, M>);

impl<M> fmt::Debug for MailerDeliverNext<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MailerDeliverNext").finish_non_exhaustive()
    }
}

impl<M> MailerDeliverNext<'_, M> {
    pub fn call(self, mailer: &mut M, ctx: &mut MailerCtx, message: &mut Message) -> Result<()> {
        (self.0)(mailer, ctx, message)
    }
}

/// Structured Action Mailer (`class UserMailer < ApplicationMailer`).
pub trait Mailer: Default + Send + Sync + 'static {
    fn class_name() -> &'static str {
        let full = std::any::type_name::<Self>();
        full.rsplit("::").next().unwrap_or(full)
    }

    fn mailer_path() -> String {
        cruet::to_snake_case(Self::class_name())
    }

    fn default_headers(&self, _ctx: &MailerCtx) -> MailerDefaults {
        MailerDefaults::default()
    }

    fn layout(&self) -> Option<&str> {
        Some("mailer")
    }

    fn deliver_later_queue_name() -> &'static str {
        "default"
    }

    fn delivery_method(&self) -> Option<&str> {
        None
    }

    fn before_action(&mut self, _ctx: &mut MailerCtx) -> Result<()> {
        Ok(())
    }

    fn around_action(&mut self, ctx: &mut MailerCtx, next: MailerActionNext<'_, Self>) -> Result<Option<Mail>> {
        next.call(self, ctx)
    }

    fn after_action(&mut self, _ctx: &mut MailerCtx) -> Result<()> {
        Ok(())
    }

    fn before_deliver(&mut self, _ctx: &mut MailerCtx, _message: &mut Message) -> Result<()> {
        Ok(())
    }

    fn around_deliver(&mut self, ctx: &mut MailerCtx, message: &mut Message, next: MailerDeliverNext<'_, Self>) -> Result<()> {
        next.call(self, ctx, message)
    }

    fn after_deliver(&mut self, _ctx: &mut MailerCtx, _message: &Message) -> Result<()> {
        Ok(())
    }

    fn rescue_from(&mut self, _ctx: &mut MailerCtx, err: Error) -> Result<()> {
        Err(err)
    }

    /// Dispatches `action` on this mailer instance. Return `Ok(Some(ctx.mail()...))` to send an email.
    fn dispatch(&mut self, action: &str, args: &[serde_json::Value], ctx: &mut MailerCtx) -> Result<Option<Mail>>;

    /// `UserMailer.with(json!({ "user_id": 1 }))`.
    fn with(params: serde_json::Value) -> ParameterizedMailer<Self> {
        register_mailer::<Self>();
        ParameterizedMailer { params, _marker: PhantomData }
    }

    /// Builds a lazy [`MessageDelivery`] for `action` with optional serialized arguments.
    fn action(action: impl Into<String>, args: Vec<serde_json::Value>) -> MessageDelivery {
        register_mailer::<Self>();
        MessageDelivery::new::<Self>(action, None, args)
    }
}

/// `UserMailer.with(user: @user)`: holds params to pass into the mailer action.
#[derive(Clone, Debug)]
pub struct ParameterizedMailer<M: Mailer> {
    params: serde_json::Value,
    _marker: PhantomData<M>,
}

impl<M: Mailer> ParameterizedMailer<M> {
    pub fn action(&self, action: impl Into<String>, args: Vec<serde_json::Value>) -> MessageDelivery {
        MessageDelivery::new::<M>(action, Some(self.params.clone()), args)
    }
}

trait ErasedProcessedMailer: Send {
    fn deliver(&mut self, message: &mut Message, mode: DeliveryMode) -> Result<()>;
}

struct ProcessedMailer<M: Mailer> {
    mailer: M,
    ctx: MailerCtx,
}

impl<M: Mailer> ErasedProcessedMailer for ProcessedMailer<M> {
    fn deliver(&mut self, message: &mut Message, mode: DeliveryMode) -> Result<()> {
        let next = MailerDeliverNext(Box::new(move |m: &mut M, c: &mut MailerCtx, msg: &mut Message| {
            m.before_deliver(c, msg)?;
            if c.is_halted() {
                return Ok(());
            }
            deliver_message(msg, mode)?;
            if !c.is_halted() {
                m.after_deliver(c, msg)?;
            }
            Ok(())
        }));
        match self.mailer.around_deliver(&mut self.ctx, message, next) {
            Ok(()) => Ok(()),
            Err(err) => self.mailer.rescue_from(&mut self.ctx, err),
        }
    }
}

trait ErasedMailerRunner: Send + Sync {
    fn process(
        &self,
        action: &str,
        params: Option<&serde_json::Value>,
        args: &[serde_json::Value],
    ) -> Result<Option<(Message, Box<dyn ErasedProcessedMailer>)>>;
    fn default_queue(&self) -> &'static str;
}

struct TypedMailerRunner<M: Mailer>(PhantomData<M>);

impl<M: Mailer> ErasedMailerRunner for TypedMailerRunner<M> {
    fn process(
        &self,
        action: &str,
        params: Option<&serde_json::Value>,
        args: &[serde_json::Value],
    ) -> Result<Option<(Message, Box<dyn ErasedProcessedMailer>)>> {
        let mut mailer = M::default();
        let mut ctx = MailerCtx::new(M::mailer_path(), action, params.cloned());
        let outcome: Result<Option<Message>> = (|| {
            let action_owned = action.to_string();
            let args_owned = args.to_vec();
            let next = MailerActionNext(Box::new(move |m: &mut M, c: &mut MailerCtx| {
                m.before_action(c)?;
                if c.is_halted() {
                    return Ok(None);
                }
                let mail = m.dispatch(&action_owned, &args_owned, c)?;
                if !c.is_halted() {
                    m.after_action(c)?;
                }
                Ok(mail)
            }));
            let mail_opt = mailer.around_action(&mut ctx, next)?;
            if ctx.is_halted() {
                return Ok(None);
            }
            let Some(mut mail) = mail_opt else {
                return Ok(None);
            };
            if mail.template_is_empty() {
                mail = mail.template_path(M::mailer_path()).template_name(action);
            }
            if !mail.has_explicit_layout() {
                mail = mail.layout(mailer.layout());
            }
            if !mail.has_delivery_method()
                && let Some(dm) = mailer.delivery_method()
            {
                mail = mail.delivery_method(dm);
            }
            mail = mail
                .apply_defaults(&mailer.default_headers(&ctx))
                .apply_defaults(&delivery::delivery_config().default_options)
                .mailer_class_name(M::class_name());
            mail.render().map(Some)
        })();

        match outcome {
            Ok(Some(msg)) => Ok(Some((msg, Box::new(ProcessedMailer { mailer, ctx })))),
            Ok(None) => Ok(None),
            Err(err) => {
                mailer.rescue_from(&mut ctx, err)?;
                Ok(None)
            }
        }
    }

    fn default_queue(&self) -> &'static str {
        M::deliver_later_queue_name()
    }
}

type ProcessedMailerHandle = Arc<Mutex<Box<dyn ErasedProcessedMailer>>>;

struct ProcessedDelivery {
    message: Box<Message>,
    mailer: ProcessedMailerHandle,
}

enum ProcessedMessage {
    Pending,
    Done(Option<ProcessedDelivery>),
}

/// `ActionMailer::MessageDelivery`: lazily processes a [`Mailer`] action on first
/// access (`message()`, `deliver_now()`, `deliver_now_bang()`) or defers execution
/// to [`MailerDeliveryJob`] via `deliver_later*()`.
#[derive(Clone)]
pub struct MessageDelivery {
    mailer_class: String,
    action: String,
    params: Option<serde_json::Value>,
    args: std::result::Result<Vec<serde_json::Value>, String>,
    runner: Arc<dyn ErasedMailerRunner>,
    processed: Arc<Mutex<ProcessedMessage>>,
}

impl fmt::Debug for MessageDelivery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MessageDelivery")
            .field("mailer_class", &self.mailer_class)
            .field("action", &self.action)
            .field("params", &self.params)
            .field("args", &self.args)
            .field("processed", &self.is_processed())
            .finish_non_exhaustive()
    }
}

impl MessageDelivery {
    pub(crate) fn new<M: Mailer>(action: impl Into<String>, params: Option<serde_json::Value>, args: Vec<serde_json::Value>) -> Self {
        Self::try_new::<M>(action, params, Ok(args))
    }

    #[doc(hidden)]
    pub fn try_new<M: Mailer>(action: impl Into<String>, params: Option<serde_json::Value>, args: std::result::Result<Vec<serde_json::Value>, String>) -> Self {
        register_mailer::<M>();
        Self {
            mailer_class: M::class_name().to_string(),
            action: action.into(),
            params,
            args,
            runner: Arc::new(TypedMailerRunner::<M>(PhantomData)),
            processed: Arc::new(Mutex::new(ProcessedMessage::Pending)),
        }
    }

    pub fn mailer_class(&self) -> &str {
        &self.mailer_class
    }

    pub fn action_name(&self) -> &str {
        &self.action
    }

    pub fn is_processed(&self) -> bool {
        matches!(*self.processed.lock().unwrap_or_else(std::sync::PoisonError::into_inner), ProcessedMessage::Done(_))
    }

    fn validated_args(&self) -> Result<&[serde_json::Value]> {
        self.args.as_deref().map_err(|err| Error::Mailer(MailError::InvalidMessage(err.clone())))
    }

    fn ensure_processed(&self) -> Result<Option<(Message, ProcessedMailerHandle)>> {
        {
            let slot = self.processed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if let ProcessedMessage::Done(existing) = &*slot {
                return Ok(existing.as_ref().map(|d| ((*d.message).clone(), d.mailer.clone())));
            }
        }
        let args = self.validated_args()?;
        let produced = self.runner.process(&self.action, self.params.as_ref(), args)?;
        let mut slot = self.processed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let ProcessedMessage::Done(existing) = &*slot {
            return Ok(existing.as_ref().map(|d| ((*d.message).clone(), d.mailer.clone())));
        }
        if let Some((msg, mailer)) = produced {
            let handle = Arc::new(Mutex::new(mailer));
            *slot = ProcessedMessage::Done(Some(ProcessedDelivery { message: Box::new(msg.clone()), mailer: handle.clone() }));
            Ok(Some((msg, handle)))
        } else {
            *slot = ProcessedMessage::Done(None);
            Ok(None)
        }
    }

    /// Processes the mailer action once and returns the rendered [`Message`] (or `None` if halted).
    pub fn message(&self) -> Result<Option<Message>> {
        Ok(self.ensure_processed()?.map(|(msg, _)| msg))
    }

    pub fn deliver_now(&self) -> Result<Option<Message>> {
        self.deliver_now_inner(DeliveryMode::Standard)
    }

    pub fn deliver_now_bang(&self) -> Result<Option<Message>> {
        self.deliver_now_inner(DeliveryMode::Force)
    }

    fn deliver_now_inner(&self, mode: DeliveryMode) -> Result<Option<Message>> {
        let Some((mut msg, mailer)) = self.ensure_processed()? else {
            return Ok(None);
        };
        mailer.lock().unwrap_or_else(std::sync::PoisonError::into_inner).deliver(&mut msg, mode)?;
        Ok(Some(msg))
    }

    pub fn deliver_later(&self) -> Result<EnqueuedJob> {
        self.deliver_later_inner("deliver_now", &DeliveryOptions::new())
    }

    pub fn deliver_later_with(&self, options: DeliveryOptions) -> Result<EnqueuedJob> {
        self.deliver_later_inner("deliver_now", &options)
    }

    pub fn deliver_later_bang(&self) -> Result<EnqueuedJob> {
        self.deliver_later_inner("deliver_now!", &DeliveryOptions::new())
    }

    pub fn deliver_later_bang_with(&self, options: DeliveryOptions) -> Result<EnqueuedJob> {
        self.deliver_later_inner("deliver_now!", &options)
    }

    fn enqueue_job(&self, delivery_method: &str, options: &DeliveryOptions) -> Result<crate::jobs::JobBuilder<MailerDeliveryJob>> {
        if self.is_processed() {
            return Err(Error::Mailer(MailError::AlreadyProcessed(ALREADY_PROCESSED_MESSAGE.into())));
        }
        let args = self.validated_args()?.to_vec();
        let mut opts = options.clone();
        if opts.queue.is_none() {
            let q = self.runner.default_queue();
            if q != "default" {
                opts.queue = Some(q.to_string());
            }
        }
        Ok(opts.apply_to(MailerDeliveryJob {
            mailer: self.mailer_class.clone(),
            action: self.action.clone(),
            delivery_method: delivery_method.to_string(),
            params: self.params.clone(),
            args,
        }))
    }

    fn deliver_later_inner(&self, delivery_method: &str, options: &DeliveryOptions) -> Result<EnqueuedJob> {
        self.enqueue_job(delivery_method, options)?.perform_later()
    }
}

/// `ActionMailer.deliver_all_later(*deliveries, **options)`.
pub fn deliver_all_later(deliveries: &[MessageDelivery], options: DeliveryOptions) -> Result<Vec<EnqueuedJob>> {
    deliver_all_later_inner("deliver_now", deliveries, &options)
}

/// `ActionMailer.deliver_all_later!(*deliveries, **options)`.
pub fn deliver_all_later_bang(deliveries: &[MessageDelivery], options: DeliveryOptions) -> Result<Vec<EnqueuedJob>> {
    deliver_all_later_inner("deliver_now!", deliveries, &options)
}

fn deliver_all_later_inner(method: &str, deliveries: &[MessageDelivery], options: &DeliveryOptions) -> Result<Vec<EnqueuedJob>> {
    let mut builders = Vec::with_capacity(deliveries.len());
    for d in deliveries {
        builders.push(d.enqueue_job(method, options)?);
    }
    let mut out = Vec::with_capacity(builders.len());
    for b in builders {
        out.push(b.perform_later()?);
    }
    Ok(out)
}

/// Deferred `ActionMailer::MailDeliveryJob`: runs a [`Mailer`] action inside the
/// background worker instead of rendering at enqueue time.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MailerDeliveryJob {
    pub mailer: String,
    pub action: String,
    pub delivery_method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<serde_json::Value>,
    #[serde(default)]
    pub args: Vec<serde_json::Value>,
}

impl Job for MailerDeliveryJob {
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        let runner = lookup_mailer(&self.mailer)
            .ok_or_else(|| Error::Mailer(MailError::UnknownMailer(format!("mailer {:?} is not registered (call register_mailer::<M>())", self.mailer))))?;
        let Some((mut message, mut processed)) = runner.process(&self.action, self.params.as_ref(), &self.args)? else {
            return Ok(());
        };
        let mode = if self.delivery_method == "deliver_now!" { DeliveryMode::Force } else { DeliveryMode::Standard };
        processed.deliver(&mut message, mode)
    }
}

static MAILER_REGISTRY: RwLock<Option<HashMap<String, Arc<dyn ErasedMailerRunner>>>> = RwLock::new(None);

fn lookup_mailer(name: &str) -> Option<Arc<dyn ErasedMailerRunner>> {
    MAILER_REGISTRY.read().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref()?.get(name).cloned()
}

/// Registers a [`Mailer`] type so [`MailerDeliveryJob`] can reconstruct and run it.
pub fn register_mailer<M: Mailer>() {
    let mut guard = MAILER_REGISTRY.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.get_or_insert_with(HashMap::new).insert(M::class_name().to_string(), Arc::new(TypedMailerRunner::<M>(PhantomData)));
}
