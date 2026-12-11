//! `ActionMailer::DeliveryMethods`, Interceptors, and Observers.

use std::collections::HashMap;
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use lettre::transport::smtp::authentication::{Credentials, Mechanism};
use lettre::transport::smtp::client::{Tls, TlsParameters};

use crate::error::{Error, Result};
use crate::mailer::base::MailerDefaults;
use crate::mailer::message::{MailError, Message};

/// Custom delivery backend (`ActionMailer::DeliveryMethods#add_delivery_method`).
pub trait DeliveryMethod: Send + Sync {
    fn deliver(&self, message: &Message) -> Result<()>;
}

/// Interceptor invoked before mail delivery (`ActionMailer::Base.register_interceptor`).
///
/// Mutate `message` in place (e.g. rewrite recipients, add headers) or set
/// `message.perform_deliveries = false` to cancel delivery cleanly.
pub trait MailInterceptor: Send + Sync {
    /// Stable name used for unregistering (`unregister_interceptor(name)`).
    fn name(&self) -> &str;
    fn delivering_email(&self, message: &mut Message) -> Result<()>;
}

/// Observer notified after an email is delivered (`ActionMailer::Base.register_observer`).
pub trait MailObserver: Send + Sync {
    /// Stable name used for unregistering (`unregister_observer(name)`).
    fn name(&self) -> &str;
    fn delivered_email(&self, message: &Message);
}

/// SMTP authentication mechanism (`smtp_settings[:authentication]`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SmtpAuthentication {
    Plain,
    Login,
}

/// `ActionMailer::Base.smtp_settings`.
#[derive(Clone, Debug)]
pub struct SmtpSettings {
    pub address: String,
    pub port: u16,
    pub domain: Option<String>,
    pub user_name: Option<String>,
    pub password: Option<String>,
    pub authentication: Option<SmtpAuthentication>,
    pub enable_starttls: bool,
    pub enable_starttls_auto: bool,
    pub tls: bool,
    pub open_timeout: Option<Duration>,
    pub read_timeout: Option<Duration>,
}

impl Default for SmtpSettings {
    fn default() -> Self {
        Self {
            address: "localhost".into(),
            port: 25,
            domain: Some("localhost.localdomain".into()),
            user_name: None,
            password: None,
            authentication: None,
            enable_starttls: false,
            enable_starttls_auto: true,
            tls: false,
            open_timeout: None,
            read_timeout: None,
        }
    }
}

/// `ActionMailer::Base.file_settings`.
#[derive(Clone, Debug, Default)]
pub struct FileSettings {
    /// Directory where delivered `.json` / `.eml` files are saved. Defaults to `<app_root>/tmp/mails`.
    pub location: Option<PathBuf>,
}

/// `ActionMailer::Base.sendmail_settings`.
#[derive(Clone, Debug)]
pub struct SendmailSettings {
    pub location: String,
    pub arguments: Vec<String>,
}

impl Default for SendmailSettings {
    fn default() -> Self {
        Self { location: "/usr/sbin/sendmail".into(), arguments: vec!["-i".into()] }
    }
}

struct DeliveryState {
    delivery_method: Option<String>,
    perform_deliveries: bool,
    raise_delivery_errors: bool,
    show_previews: Option<bool>,
    default_options: MailerDefaults,
    smtp_settings: Option<SmtpSettings>,
    file_settings: FileSettings,
    sendmail_settings: SendmailSettings,
    custom_methods: HashMap<String, Arc<dyn DeliveryMethod>>,
    interceptors: Vec<Arc<dyn MailInterceptor>>,
    observers: Vec<Arc<dyn MailObserver>>,
}

impl Default for DeliveryState {
    fn default() -> Self {
        Self {
            delivery_method: None,
            perform_deliveries: true,
            raise_delivery_errors: true,
            show_previews: None,
            default_options: MailerDefaults::default(),
            smtp_settings: None,
            file_settings: FileSettings::default(),
            sendmail_settings: SendmailSettings::default(),
            custom_methods: HashMap::new(),
            interceptors: Vec::new(),
            observers: Vec::new(),
        }
    }
}

static STATE: RwLock<Option<DeliveryState>> = RwLock::new(None);

fn with_state<R>(f: impl FnOnce(&DeliveryState) -> R) -> R {
    if let Some(s) = STATE.read().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref() {
        return f(s);
    }
    let mut guard = STATE.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    let s = guard.get_or_insert_with(DeliveryState::default);
    f(s)
}

fn with_state_mut<R>(f: impl FnOnce(&mut DeliveryState) -> R) -> R {
    let mut guard = STATE.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    let s = guard.get_or_insert_with(DeliveryState::default);
    f(s)
}

/// Resets delivery configuration to defaults (used during app boot or test teardown).
pub fn reset_config() {
    let mut guard = STATE.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    *guard = Some(DeliveryState::default());
}

/// `ActionMailer::Base.delivery_method = :smtp | :file | :sendmail | :test | :custom`.
pub fn set_delivery_method(method: Option<impl Into<String>>) {
    with_state_mut(|s| s.delivery_method = method.map(Into::into));
}

/// Resolves the active delivery method: explicit config -> `NAILS_MAIL_DELIVERY` -> env default.
pub fn delivery_method() -> String {
    if let Some(configured) = with_state(|s| s.delivery_method.clone()) {
        return configured;
    }
    if let Ok(m) = std::env::var("NAILS_MAIL_DELIVERY")
        && !m.is_empty()
    {
        return m;
    }
    if crate::app::current().is_some_and(|a| a.env == "test") {
        return "test".into();
    }
    match std::env::var("NAILS_ENV").as_deref() {
        Ok("test") => "test".into(),
        Ok("production") => "smtp".into(),
        _ => "file".into(),
    }
}

/// `ActionMailer::Base.add_delivery_method(:my_delivery, MyDelivery)`.
pub fn add_delivery_method(name: impl Into<String>, method: Arc<dyn DeliveryMethod>) {
    with_state_mut(|s| {
        s.custom_methods.insert(name.into(), method);
    });
}

/// `ActionMailer::Base.perform_deliveries = bool`.
pub fn set_perform_deliveries(perform: bool) {
    with_state_mut(|s| s.perform_deliveries = perform);
}

/// `ActionMailer::Base.perform_deliveries`.
pub fn perform_deliveries() -> bool {
    with_state(|s| s.perform_deliveries)
}

/// `ActionMailer::Base.raise_delivery_errors = bool`.
pub fn set_raise_delivery_errors(raise: bool) {
    with_state_mut(|s| s.raise_delivery_errors = raise);
}

/// `ActionMailer::Base.raise_delivery_errors`.
pub fn raise_delivery_errors() -> bool {
    with_state(|s| s.raise_delivery_errors)
}

/// `config.action_mailer.show_previews`. Defaults to `true` in development.
pub fn set_show_previews(show: Option<bool>) {
    with_state_mut(|s| s.show_previews = show);
}

pub fn show_previews() -> bool {
    with_state(|s| s.show_previews).unwrap_or_else(|| crate::app::current().is_some_and(|a| a.env == "development"))
}

/// `config.action_mailer.default_options = { ... }`.
pub fn set_default_options(defaults: MailerDefaults) {
    with_state_mut(|s| s.default_options = defaults);
}

pub fn default_options() -> MailerDefaults {
    with_state(|s| s.default_options.clone())
}

pub(crate) fn resolve_default_options() -> MailerDefaults {
    default_options()
}

/// `config.action_mailer.smtp_settings = ...`.
pub fn set_smtp_settings(settings: Option<SmtpSettings>) {
    with_state_mut(|s| s.smtp_settings = settings);
}

/// `config.action_mailer.file_settings = ...`.
pub fn set_file_settings(settings: FileSettings) {
    with_state_mut(|s| s.file_settings = settings);
}

/// `config.action_mailer.sendmail_settings = ...`.
pub fn set_sendmail_settings(settings: SendmailSettings) {
    with_state_mut(|s| s.sendmail_settings = settings);
}

/// `ActionMailer::Base.register_interceptor`.
pub fn register_interceptor(interceptor: Arc<dyn MailInterceptor>) {
    with_state_mut(|s| {
        if !s.interceptors.iter().any(|i| i.name() == interceptor.name()) {
            s.interceptors.push(interceptor);
        }
    });
}

/// `ActionMailer::Base.register_interceptors`.
pub fn register_interceptors(interceptors: impl IntoIterator<Item = Arc<dyn MailInterceptor>>) {
    for i in interceptors {
        register_interceptor(i);
    }
}

/// `ActionMailer::Base.unregister_interceptor`.
pub fn unregister_interceptor(name: &str) {
    with_state_mut(|s| s.interceptors.retain(|i| i.name() != name));
}

/// `ActionMailer::Base.unregister_interceptors`.
pub fn unregister_interceptors<'a>(names: impl IntoIterator<Item = &'a str>) {
    for name in names {
        unregister_interceptor(name);
    }
}

pub fn clear_interceptors() {
    with_state_mut(|s| s.interceptors.clear());
}

/// `ActionMailer::Base.register_observer`.
pub fn register_observer(observer: Arc<dyn MailObserver>) {
    with_state_mut(|s| {
        if !s.observers.iter().any(|o| o.name() == observer.name()) {
            s.observers.push(observer);
        }
    });
}

/// `ActionMailer::Base.register_observers`.
pub fn register_observers(observers: impl IntoIterator<Item = Arc<dyn MailObserver>>) {
    for o in observers {
        register_observer(o);
    }
}

/// `ActionMailer::Base.unregister_observer`.
pub fn unregister_observer(name: &str) {
    with_state_mut(|s| s.observers.retain(|o| o.name() != name));
}

/// `ActionMailer::Base.unregister_observers`.
pub fn unregister_observers<'a>(names: impl IntoIterator<Item = &'a str>) {
    for name in names {
        unregister_observer(name);
    }
}

pub fn clear_observers() {
    with_state_mut(|s| s.observers.clear());
}

thread_local! {
    // Per thread, so parallel tests each see only their own mail.
    static DELIVERIES: std::cell::RefCell<Vec<Message>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// `ActionMailer::Base.deliveries` in the test environment.
pub fn deliveries() -> Vec<Message> {
    DELIVERIES.with(|d| d.borrow().clone())
}

pub fn clear_deliveries() {
    DELIVERIES.with(|d| d.borrow_mut().clear());
}

/// Executes the full Rails delivery lifecycle for a rendered [`Message`]:
/// 1. Inform interceptors (`delivering_email`)
/// 2. Check `perform_deliveries` (unless `force` / `deliver_now!`)
/// 3. Send via the selected delivery method (swallowing errors if `!raise_delivery_errors` and `!force`)
/// 4. Inform observers (`delivered_email`)
pub(crate) fn deliver_message(message: &mut Message, force: bool) -> Result<()> {
    let started = Instant::now();
    let (interceptors, observers) = with_state(|s| (s.interceptors.clone(), s.observers.clone()));

    for interceptor in &interceptors {
        interceptor.delivering_email(message)?;
    }

    if !force && !message.perform_deliveries {
        crate::log(format!("Skipped delivery of mail {} (perform_deliveries is false)", message.id));
        return Ok(());
    }

    let method = message.delivery_method.clone().unwrap_or_else(delivery_method);
    let send_result = dispatch_transport(&method, message);

    if let Err(err) = send_result {
        if force || message.raise_delivery_errors {
            return Err(err);
        }
        crate::log(format!("Suppressed mail delivery error for {}: {err}", message.id));
        return Ok(());
    }

    for observer in &observers {
        observer.delivered_email(message);
    }

    crate::log(format!(
        "Delivered mail {} ({:.1}ms)\nDate: {}\nFrom: {}\nTo: {}\nSubject: {}",
        message.id,
        started.elapsed().as_secs_f64() * 1000.0,
        message.date,
        message.from,
        message.to.join(", "),
        message.subject
    ));
    Ok(())
}

fn dispatch_transport(method: &str, message: &Message) -> Result<()> {
    if let Some(custom) = with_state(|s| s.custom_methods.get(method).cloned()) {
        return custom.deliver(message);
    }
    match method {
        "test" => {
            DELIVERIES.with(|d| d.borrow_mut().push(message.clone()));
            Ok(())
        }
        "smtp" => {
            use lettre::Transport;
            let transport = smtp_transport()?;
            let email = message.to_lettre()?;
            transport.send(&email).map_err(|e| Error::Mailer(MailError::DeliveryFailed(format!("SMTP delivery failed: {e}"))))?;
            Ok(())
        }
        "sendmail" => deliver_via_sendmail(message),
        "file" => deliver_via_file(message),
        other => Err(Error::Mailer(MailError::InvalidDeliveryMethod(format!("Invalid delivery method {other:?}")))),
    }
}

fn deliver_via_file(message: &Message) -> Result<()> {
    let custom_dir = with_state(|s| s.file_settings.location.clone());
    let dir =
        custom_dir.unwrap_or_else(|| crate::app::current().map_or_else(|| std::env::current_dir().unwrap_or_default(), |a| a.root.clone()).join("tmp/mails"));
    std::fs::create_dir_all(&dir)?;
    let file = dir.join(format!("{}.json", message.file_id()));
    std::fs::write(file, serde_json::to_vec_pretty(message).map_err(|e| Error::Other(e.to_string()))?)?;
    Ok(())
}

fn deliver_via_sendmail(message: &Message) -> Result<()> {
    let settings = with_state(|s| s.sendmail_settings.clone());
    let raw = message.to_rfc822(false)?;
    let mut cmd = Command::new(&settings.location);
    cmd.args(&settings.arguments).arg("-f").arg(message.envelope_from());
    for recipient in message.to.iter().chain(&message.cc).chain(&message.bcc) {
        cmd.arg(recipient);
    }
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| Error::Mailer(MailError::DeliveryFailed(format!("sendmail spawn failed ({}): {e}", settings.location))))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(&raw).map_err(|e| Error::Mailer(MailError::DeliveryFailed(format!("sendmail write failed: {e}"))))?;
    }
    let output = child.wait_with_output().map_err(|e| Error::Mailer(MailError::DeliveryFailed(format!("sendmail wait failed: {e}"))))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(Error::Mailer(MailError::DeliveryFailed(format!("sendmail exited with {}: {}", output.status, stderr.trim()))));
    }
    Ok(())
}

/// One pooled transport per process, rebuilt if `SMTP_URL` changes. Falls back to
/// explicit `SmtpSettings` when configured via `set_smtp_settings`.
fn smtp_transport() -> Result<lettre::SmtpTransport> {
    if let Some(settings) = with_state(|s| s.smtp_settings.clone()) {
        return build_smtp_from_settings(&settings);
    }
    static TRANSPORT: Mutex<Option<(String, lettre::SmtpTransport)>> = Mutex::new(None);
    let url = std::env::var("SMTP_URL").map_err(|_| Error::Mailer(MailError::DeliveryFailed("SMTP_URL is not set".into())))?;
    let mut cached = TRANSPORT.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some((cached_url, transport)) = cached.as_ref()
        && *cached_url == url
    {
        return Ok(transport.clone());
    }
    let transport = lettre::SmtpTransport::from_url(&url).map_err(|e| Error::Mailer(MailError::DeliveryFailed(format!("SMTP_URL: {e}"))))?.build();
    *cached = Some((url, transport.clone()));
    Ok(transport)
}

fn build_smtp_from_settings(settings: &SmtpSettings) -> Result<lettre::SmtpTransport> {
    let mut builder = lettre::SmtpTransport::builder_dangerous(&settings.address).port(settings.port);
    if settings.tls {
        let tls_params =
            TlsParameters::new(settings.address.clone()).map_err(|e| Error::Mailer(MailError::DeliveryFailed(format!("SMTP TLS parameters: {e}"))))?;
        builder = builder.tls(Tls::Wrapper(tls_params));
    } else if settings.enable_starttls {
        let tls_params =
            TlsParameters::new(settings.address.clone()).map_err(|e| Error::Mailer(MailError::DeliveryFailed(format!("SMTP STARTTLS parameters: {e}"))))?;
        builder = builder.tls(Tls::Required(tls_params));
    } else if settings.enable_starttls_auto {
        let tls_params =
            TlsParameters::new(settings.address.clone()).map_err(|e| Error::Mailer(MailError::DeliveryFailed(format!("SMTP STARTTLS parameters: {e}"))))?;
        builder = builder.tls(Tls::Opportunistic(tls_params));
    }
    if let (Some(user), Some(pass)) = (&settings.user_name, &settings.password) {
        builder = builder.credentials(Credentials::new(user.clone(), pass.clone()));
        if let Some(auth) = settings.authentication {
            let mech = match auth {
                SmtpAuthentication::Plain => Mechanism::Plain,
                SmtpAuthentication::Login => Mechanism::Login,
            };
            builder = builder.authentication(vec![mech]);
        }
    }
    if let Some(timeout) = settings.open_timeout.or(settings.read_timeout) {
        builder = builder.timeout(Some(timeout));
    }
    Ok(builder.build())
}
