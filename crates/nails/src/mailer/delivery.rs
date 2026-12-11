//! Action Mailer delivery pipeline, transports, interceptors, observers, and
//! [`MailDeliveryJob`] (`test`, `file`, `smtp`, `sendmail`, and custom [`DeliveryMethod`]).

use std::collections::HashMap;
use std::fmt;
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;

use lettre::Transport;
use lettre::transport::smtp::authentication::{Credentials as SmtpCredentials, Mechanism as SmtpMechanism};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::jobs::{EnqueuedJob, Job};
use crate::mailer::message::{DeliveryOptions, Mail, MailError, MailerDefaults, Message, RenderOptions};

/// Pluggable mail delivery backend (`ActionMailer::Base.add_delivery_method`).
pub trait DeliveryMethod: Send + Sync {
    fn deliver(&self, message: &Message) -> Result<()>;
}

/// Interceptor invoked before mail delivery (`ActionMailer::Base.register_interceptor`).
/// Setting `message.perform_deliveries = false` aborts delivery.
pub trait MailInterceptor: Send + Sync {
    fn name(&self) -> &str;
    fn delivering_email(&self, message: &mut Message) -> Result<()>;
}

/// Observer notified after an email is delivered (`ActionMailer::Base.register_observer`).
pub trait MailObserver: Send + Sync {
    fn name(&self) -> &str;
    fn delivered_email(&self, message: &Message);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SmtpAuthentication {
    Plain,
    Login,
}

/// `config.action_mailer.smtp_settings`.
#[derive(Clone)]
pub struct SmtpSettings {
    pub address: String,
    pub port: u16,
    pub domain: Option<String>,
    pub user_name: Option<String>,
    pub password: Option<String>,
    pub authentication: Option<SmtpAuthentication>,
    pub enable_starttls_auto: bool,
    pub tls: bool,
    pub open_timeout_secs: Option<u64>,
    pub read_timeout_secs: Option<u64>,
}

impl fmt::Debug for SmtpSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SmtpSettings")
            .field("address", &self.address)
            .field("port", &self.port)
            .field("domain", &self.domain)
            .field("user_name", &self.user_name)
            .field("password", &self.password.as_ref().map(|_| "[REDACTED]"))
            .field("authentication", &self.authentication)
            .field("enable_starttls_auto", &self.enable_starttls_auto)
            .field("tls", &self.tls)
            .field("open_timeout_secs", &self.open_timeout_secs)
            .field("read_timeout_secs", &self.read_timeout_secs)
            .finish()
    }
}

impl Default for SmtpSettings {
    fn default() -> Self {
        Self {
            address: "localhost".into(),
            port: 25,
            domain: None,
            user_name: None,
            password: None,
            authentication: None,
            enable_starttls_auto: true,
            tls: false,
            open_timeout_secs: None,
            read_timeout_secs: None,
        }
    }
}

/// `config.action_mailer.file_settings`.
#[derive(Clone, Debug)]
pub struct FileSettings {
    pub location: PathBuf,
    pub extension: Option<String>,
}

/// `config.action_mailer.sendmail_settings`.
#[derive(Clone, Debug)]
pub struct SendmailSettings {
    pub location: PathBuf,
    pub arguments: Vec<String>,
}

impl Default for SendmailSettings {
    fn default() -> Self {
        Self { location: PathBuf::from("/usr/sbin/sendmail"), arguments: vec!["-i".into()] }
    }
}

/// Runtime delivery settings owned by [`crate::mailer::MailerConfig`].
#[derive(Clone)]
pub(crate) struct DeliveryConfig {
    pub delivery_method: Option<String>,
    pub perform_deliveries: bool,
    pub raise_delivery_errors: bool,
    pub show_previews: Option<bool>,
    pub default_options: MailerDefaults,
    pub smtp_settings: Option<SmtpSettings>,
    pub file_settings: Option<FileSettings>,
    pub sendmail_settings: SendmailSettings,
    pub custom_methods: HashMap<String, Arc<dyn DeliveryMethod>>,
    pub interceptors: Vec<Arc<dyn MailInterceptor>>,
    pub observers: Vec<Arc<dyn MailObserver>>,
}

impl Default for DeliveryConfig {
    fn default() -> Self {
        Self {
            delivery_method: None,
            perform_deliveries: true,
            raise_delivery_errors: true,
            show_previews: None,
            default_options: MailerDefaults::default(),
            smtp_settings: None,
            file_settings: None,
            sendmail_settings: SendmailSettings::default(),
            custom_methods: HashMap::new(),
            interceptors: Vec::new(),
            observers: Vec::new(),
        }
    }
}

impl fmt::Debug for DeliveryConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeliveryConfig")
            .field("delivery_method", &self.delivery_method)
            .field("perform_deliveries", &self.perform_deliveries)
            .field("raise_delivery_errors", &self.raise_delivery_errors)
            .field("show_previews", &self.show_previews)
            .field("default_options", &self.default_options)
            .field("smtp_settings", &self.smtp_settings)
            .field("file_settings", &self.file_settings)
            .field("sendmail_settings", &self.sendmail_settings)
            .field("custom_methods", &self.custom_methods.keys().collect::<Vec<_>>())
            .field("interceptors", &self.interceptors.iter().map(|i| i.name()).collect::<Vec<_>>())
            .field("observers", &self.observers.iter().map(|o| o.name()).collect::<Vec<_>>())
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeliveryMode {
    Standard,
    Force,
}

impl DeliveryConfig {
    pub fn resolved_delivery_method(&self) -> String {
        if let Some(m) = &self.delivery_method {
            return m.clone();
        }
        if let Ok(v) = std::env::var("NAILS_MAIL_DELIVERY")
            && !v.trim().is_empty()
        {
            return v.trim().to_ascii_lowercase();
        }
        match crate::app::current().map_or("development", |a| a.env.as_str()) {
            "test" => "test".into(),
            "production" => "smtp".into(),
            _ => "file".into(),
        }
    }

    pub fn resolved_show_previews(&self) -> bool {
        self.show_previews.unwrap_or_else(|| crate::app::current().map_or("development", |a| a.env.as_str()) == "development")
    }
}

static DELIVERY_CONFIG: RwLock<Option<DeliveryConfig>> = RwLock::new(None);
static DELIVERIES: Mutex<Vec<Message>> = Mutex::new(Vec::new());

pub(crate) fn delivery_config() -> DeliveryConfig {
    DELIVERY_CONFIG.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone().unwrap_or_default()
}

pub(crate) fn install_delivery_config(cfg: DeliveryConfig) {
    *DELIVERY_CONFIG.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(cfg);
}

pub(crate) fn reset_delivery_config() {
    *DELIVERY_CONFIG.write().unwrap_or_else(std::sync::PoisonError::into_inner) = None;
}

/// Messages captured in test mode (`ActionMailer::Base.deliveries`).
pub fn deliveries() -> Vec<Message> {
    DELIVERIES.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
}

/// Clears captured test deliveries (`ActionMailer::Base.deliveries.clear`).
pub fn clear_deliveries() {
    DELIVERIES.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clear();
}

impl Mail {
    /// Renders the HTML, text, and custom parts into a [`Message`] using active global defaults.
    pub fn render(&self) -> Result<Message> {
        let cfg = delivery_config();
        self.render_with(&cfg.default_options, RenderOptions { perform_deliveries: cfg.perform_deliveries, raise_delivery_errors: cfg.raise_delivery_errors })
    }

    pub fn deliver_now(self) -> Result<Message> {
        self.deliver_now_inner(DeliveryMode::Standard)
    }

    pub fn deliver_now_bang(self) -> Result<Message> {
        self.deliver_now_inner(DeliveryMode::Force)
    }

    fn deliver_now_inner(self, mode: DeliveryMode) -> Result<Message> {
        let started = Instant::now();
        let mut message = self.render()?;
        crate::log(format!("{}: processed outbound mail in {:.1}ms", message.mailer, started.elapsed().as_secs_f64() * 1000.0));
        deliver_message(&mut message, mode)?;
        Ok(message)
    }

    pub fn deliver_later(self) -> Result<EnqueuedJob> {
        self.deliver_later_with(DeliveryOptions::new())
    }

    pub fn deliver_later_with(self, options: DeliveryOptions) -> Result<EnqueuedJob> {
        options.apply_to(MailDeliveryJob { message: self.render()? }).perform_later()
    }

    pub fn deliver_later_bang(self) -> Result<EnqueuedJob> {
        self.deliver_later_bang_with(DeliveryOptions::new())
    }

    pub fn deliver_later_bang_with(self, options: DeliveryOptions) -> Result<EnqueuedJob> {
        let mut message = self.render()?;
        message.force_delivery = true;
        options.apply_to(MailDeliveryJob { message }).perform_later()
    }
}

impl Message {
    pub fn deliver(&self) -> Result<()> {
        deliver_message(&mut self.clone(), DeliveryMode::Standard)
    }

    pub fn deliver_bang(&self) -> Result<()> {
        deliver_message(&mut self.clone(), DeliveryMode::Force)
    }
}

/// Background job that delivers a pre-rendered [`Message`] (`Mail::deliver_later`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MailDeliveryJob {
    pub message: Message,
}

impl Job for MailDeliveryJob {
    fn perform(&mut self, _ctx: &mut crate::jobs::JobCtx) -> Result<()> {
        let mode = if self.message.force_delivery { DeliveryMode::Force } else { DeliveryMode::Standard };
        deliver_message(&mut self.message, mode)
    }
}

/// Full Rails delivery pipeline: interceptors -> `perform_deliveries` -> transport ->
/// `raise_delivery_errors` -> observers.
pub(crate) fn deliver_message(message: &mut Message, mode: DeliveryMode) -> Result<()> {
    let force = matches!(mode, DeliveryMode::Force);
    let cfg = delivery_config();

    for interceptor in &cfg.interceptors {
        interceptor.delivering_email(message)?;
    }

    if !force && (!cfg.perform_deliveries || !message.perform_deliveries) {
        crate::log(format!("Skipped delivery of {} to {} (perform_deliveries is false)", message.mailer, message.to.join(", ")));
        return Ok(());
    }

    let method = message.delivery_method.clone().unwrap_or_else(|| cfg.resolved_delivery_method());
    let started = Instant::now();
    let result = dispatch_transport(&cfg, &method, message);
    let ms = started.elapsed().as_secs_f64() * 1000.0;

    match result {
        Ok(()) => {
            crate::log(format!(
                "{}: processed outbound mail in {ms:.1}ms\nDelivered mail {} ({method}) to {}: {:?}",
                message.mailer,
                message.id,
                message.to.join(", "),
                message.subject
            ));
            for observer in &cfg.observers {
                observer.delivered_email(message);
            }
            Ok(())
        }
        Err(err) => {
            if force || (cfg.raise_delivery_errors && message.raise_delivery_errors) {
                Err(err)
            } else {
                crate::log(format!("Suppressed delivery error for {} ({method}): {err}", message.mailer));
                Ok(())
            }
        }
    }
}

fn dispatch_transport(cfg: &DeliveryConfig, method: &str, message: &Message) -> Result<()> {
    let key = method.to_ascii_lowercase();
    if let Some(custom) = cfg.custom_methods.get(&key) {
        return custom.deliver(message);
    }
    match key.as_str() {
        "test" => {
            DELIVERIES.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(message.clone());
            Ok(())
        }
        "file" => deliver_via_file(cfg, message),
        "sendmail" => deliver_via_sendmail(cfg, message),
        "smtp" => {
            let email = message.to_lettre()?;
            smtp_transport(cfg)?.send(&email).map_err(|e| Error::Mailer(MailError::Delivery(format!("SMTP delivery failed: {e}"))))?;
            Ok(())
        }
        other => {
            Err(Error::Mailer(MailError::Delivery(format!("unknown delivery_method {other:?} (expected test, file, smtp, sendmail, or a registered method)"))))
        }
    }
}

fn deliver_via_file(cfg: &DeliveryConfig, message: &Message) -> Result<()> {
    let (dir, ext) = match &cfg.file_settings {
        Some(fs) => (fs.location.clone(), fs.extension.clone().unwrap_or_else(|| ".json".into())),
        None => (crate::app::current().map_or_else(|| PathBuf::from("."), |a| a.root.clone()).join("tmp/mails"), ".json".into()),
    };
    std::fs::create_dir_all(&dir)?;
    let path = dir.join(format!("{}{ext}", message.file_id()));
    let bytes = if ext.eq_ignore_ascii_case(".json") {
        serde_json::to_vec_pretty(message).map_err(|e| Error::Other(format!("failed to serialize mail: {e}")))?
    } else {
        message.to_rfc822()?
    };
    std::fs::write(&path, bytes)?;
    Ok(())
}

fn deliver_via_sendmail(cfg: &DeliveryConfig, message: &Message) -> Result<()> {
    let settings = &cfg.sendmail_settings;
    let rfc822 = message.to_rfc822()?;
    let mut cmd = Command::new(&settings.location);
    cmd.args(&settings.arguments);
    let envelope_from = message.envelope_from();
    if !envelope_from.is_empty() {
        cmd.arg("-f").arg(envelope_from);
    }
    cmd.arg("--");
    for rcpt in message.to.iter().chain(&message.cc).chain(&message.bcc) {
        cmd.arg(rcpt);
    }
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| Error::Mailer(MailError::Delivery(format!("failed to spawn sendmail {}: {e}", settings.location.display()))))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(&rfc822)?;
    }
    let output = child.wait_with_output()?;
    if output.status.success() {
        Ok(())
    } else {
        Err(Error::Mailer(MailError::Delivery(format!("sendmail exited with {}: {}", output.status, String::from_utf8_lossy(&output.stderr).trim()))))
    }
}

fn smtp_transport(cfg: &DeliveryConfig) -> Result<lettre::SmtpTransport> {
    if let Some(settings) = &cfg.smtp_settings {
        let mut builder = if settings.tls {
            lettre::SmtpTransport::relay(&settings.address)
                .map_err(|e| Error::Mailer(MailError::Delivery(format!("invalid SMTP relay {:?}: {e}", settings.address))))?
        } else if settings.enable_starttls_auto {
            lettre::SmtpTransport::starttls_relay(&settings.address)
                .map_err(|e| Error::Mailer(MailError::Delivery(format!("invalid SMTP starttls relay {:?}: {e}", settings.address))))?
        } else {
            lettre::SmtpTransport::builder_dangerous(&settings.address)
        };
        builder = builder.port(settings.port);
        if let Some(domain) = &settings.domain {
            builder = builder.hello_name(lettre::transport::smtp::extension::ClientId::Domain(domain.clone()));
        }
        if let (Some(u), Some(p)) = (&settings.user_name, &settings.password) {
            builder = builder.credentials(SmtpCredentials::new(u.clone(), p.clone()));
        }
        if let Some(auth) = settings.authentication {
            builder = builder.authentication(vec![match auth {
                SmtpAuthentication::Plain => SmtpMechanism::Plain,
                SmtpAuthentication::Login => SmtpMechanism::Login,
            }]);
        }
        if let Some(timeout) = settings.read_timeout_secs.or(settings.open_timeout_secs) {
            builder = builder.timeout(Some(std::time::Duration::from_secs(timeout)));
        }
        return Ok(builder.build());
    }
    let url = std::env::var("SMTP_URL").map_err(|_| Error::Mailer(MailError::Delivery("SMTP_URL is not set and smtp_settings is not configured".into())))?;
    lettre::SmtpTransport::from_url(&url)
        .map_err(|e| Error::Mailer(MailError::Delivery(format!("invalid SMTP_URL: {e}"))))
        .map(lettre::transport::smtp::SmtpTransportBuilder::build)
}
