//! Action Mailer delivery pipeline, configuration, transports, interceptors,
//! and observers (`test`, `file`, `smtp`, `sendmail`, and custom [`DeliveryMethod`]).

use std::collections::HashMap;
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;

use lettre::Transport;
use lettre::transport::smtp::authentication::{Credentials as SmtpCredentials, Mechanism as SmtpMechanism};

use crate::error::{Error, Result};
use crate::mailer::base::{Mailer, MailerDefaults, register_mailer};
use crate::mailer::message::{MailError, Message};
use crate::mailer::previews::{PreviewInterceptor, register_preview_interceptor, unregister_preview_interceptor};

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
#[derive(Clone, Debug)]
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

/// Unified Action Mailer configuration (`config.action_mailer.*`), used by
/// `Application::mailer(|m| ...)` and [`configure`].
#[derive(Clone)]
pub struct MailerConfig {
    pub delivery_method: Option<String>,
    pub perform_deliveries: bool,
    pub raise_delivery_errors: bool,
    pub show_previews: Option<bool>,
    pub default_options: MailerDefaults,
    pub smtp_settings: Option<SmtpSettings>,
    pub file_settings: Option<FileSettings>,
    pub sendmail_settings: SendmailSettings,
    custom_methods: HashMap<String, Arc<dyn DeliveryMethod>>,
    interceptors: Vec<Arc<dyn MailInterceptor>>,
    observers: Vec<Arc<dyn MailObserver>>,
}

impl Default for MailerConfig {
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

impl MailerConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn delivery_method(&mut self, method: impl Into<String>) -> &mut Self {
        self.delivery_method = Some(method.into());
        self
    }

    pub fn clear_delivery_method(&mut self) -> &mut Self {
        self.delivery_method = None;
        self
    }

    pub fn add_delivery_method(&mut self, name: impl Into<String>, method: Arc<dyn DeliveryMethod>) -> &mut Self {
        self.custom_methods.insert(name.into().to_ascii_lowercase(), method);
        self
    }

    pub fn perform_deliveries(&mut self, perform: bool) -> &mut Self {
        self.perform_deliveries = perform;
        self
    }

    pub fn raise_delivery_errors(&mut self, raise: bool) -> &mut Self {
        self.raise_delivery_errors = raise;
        self
    }

    pub fn show_previews(&mut self, show: bool) -> &mut Self {
        self.show_previews = Some(show);
        self
    }

    pub fn default_options(&mut self, defaults: MailerDefaults) -> &mut Self {
        self.default_options = defaults;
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
        self.sendmail_settings = settings;
        self
    }

    pub fn register_interceptor(&mut self, interceptor: Arc<dyn MailInterceptor>) -> &mut Self {
        let name = interceptor.name().to_string();
        if !self.interceptors.iter().any(|i| i.name() == name) {
            self.interceptors.push(interceptor);
        }
        self
    }

    pub fn unregister_interceptor(&mut self, name: &str) -> &mut Self {
        self.interceptors.retain(|i| i.name() != name);
        self
    }

    pub fn clear_interceptors(&mut self) -> &mut Self {
        self.interceptors.clear();
        self
    }

    pub fn register_observer(&mut self, observer: Arc<dyn MailObserver>) -> &mut Self {
        let name = observer.name().to_string();
        if !self.observers.iter().any(|o| o.name() == name) {
            self.observers.push(observer);
        }
        self
    }

    pub fn unregister_observer(&mut self, name: &str) -> &mut Self {
        self.observers.retain(|o| o.name() != name);
        self
    }

    pub fn clear_observers(&mut self) -> &mut Self {
        self.observers.clear();
        self
    }

    pub fn register_preview_interceptor(&mut self, interceptor: Arc<dyn PreviewInterceptor>) -> &mut Self {
        register_preview_interceptor(interceptor);
        self
    }

    pub fn unregister_preview_interceptor(&mut self, name: &str) -> &mut Self {
        unregister_preview_interceptor(name);
        self
    }

    pub fn register_mailer<M: Mailer>(&mut self) -> &mut Self {
        register_mailer::<M>();
        self
    }

    /// Resolves the active delivery method (`delivery_method` -> `NAILS_MAIL_DELIVERY` -> env default).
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

    /// Whether mailer previews are enabled (defaults to `env == "development"`).
    pub fn resolved_show_previews(&self) -> bool {
        self.show_previews.unwrap_or_else(|| crate::app::current().map_or("development", |a| a.env.as_str()) == "development")
    }

    pub(crate) fn install(self) {
        *CONFIG.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(self);
    }
}

static CONFIG: RwLock<Option<MailerConfig>> = RwLock::new(None);
static DELIVERIES: Mutex<Vec<Message>> = Mutex::new(Vec::new());

/// Returns a snapshot of the active [`MailerConfig`].
pub fn config() -> MailerConfig {
    CONFIG.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone().unwrap_or_default()
}

/// Mutates the active [`MailerConfig`] in place.
pub fn configure(f: impl FnOnce(&mut MailerConfig)) {
    let mut guard = CONFIG.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    f(guard.get_or_insert_with(MailerConfig::default));
}

/// Resets global mailer configuration to defaults.
pub fn reset_config() {
    *CONFIG.write().unwrap_or_else(std::sync::PoisonError::into_inner) = None;
}

/// Messages captured in test mode (`ActionMailer::Base.deliveries`).
pub fn deliveries() -> Vec<Message> {
    DELIVERIES.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
}

/// Clears captured test deliveries (`ActionMailer::Base.deliveries.clear`).
pub fn clear_deliveries() {
    DELIVERIES.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clear();
}

/// Full Rails delivery pipeline: interceptors -> `perform_deliveries` -> transport ->
/// `raise_delivery_errors` -> observers.
pub(crate) fn deliver_message(message: &mut Message, force: bool) -> Result<()> {
    let cfg = config();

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
            if force || cfg.raise_delivery_errors {
                Err(err)
            } else {
                crate::log(format!("Suppressed delivery error for {} ({method}): {err}", message.mailer));
                Ok(())
            }
        }
    }
}

fn dispatch_transport(cfg: &MailerConfig, method: &str, message: &Message) -> Result<()> {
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

fn deliver_via_file(cfg: &MailerConfig, message: &Message) -> Result<()> {
    let (dir, ext) = match &cfg.file_settings {
        Some(fs) => (fs.location.clone(), fs.extension.clone().unwrap_or_else(|| ".json".into())),
        None => (crate::app::current().map_or_else(|| PathBuf::from("."), |a| a.root.clone()).join("tmp/mails"), ".json".into()),
    };
    std::fs::create_dir_all(&dir)?;
    let path = dir.join(format!("{}{ext}", message.file_id()));
    let bytes = if ext.eq_ignore_ascii_case(".json") {
        serde_json::to_vec_pretty(message).map_err(|e| Error::Other(format!("failed to serialize mail: {e}")))?
    } else {
        message.to_rfc822(false)?
    };
    std::fs::write(&path, bytes)?;
    Ok(())
}

fn deliver_via_sendmail(cfg: &MailerConfig, message: &Message) -> Result<()> {
    let settings = &cfg.sendmail_settings;
    let rfc822 = message.to_rfc822(false)?;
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

fn smtp_transport(cfg: &MailerConfig) -> Result<lettre::SmtpTransport> {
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
