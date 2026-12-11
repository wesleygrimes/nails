//! End-to-end Action Mailer Rails 8.1 parity suite:
//! Structured `Mailer` trait, dynamic defaults, before/after/around action & deliver
//! callbacks, `LateAttachmentsProxy`, parameterized mailers, lazy `MessageDelivery`,
//! deferred `MailerDeliveryJob`, `deliver_all_later`, `rescue_from`, interceptors,
//! observers, `perform_deliveries`/`raise_delivery_errors`, `deliver_now!`/`deliver_later!`,
//! custom `DeliveryMethod`, `FileSettings`, `PreviewInterceptor` & `InlinePreviewInterceptor`,
//! `/rails/mailers` & `/nails/mailers` + download, `MailHelper` template functions, and
//! `ActionMailer::TestHelper` / `TestCase` assertions.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use nails::mailer::{
    DeliveryMethod, DeliveryOptions, FileSettings, Mail, MailError, MailInterceptor, MailObserver, MailerConfig, MailerCtx, MailerDefaults, MailerPreviews,
    Message, PreviewInterceptor, SmtpSettings, configure, deliver_all_later, preview_with_params,
};
use nails::prelude::*;
use nails::testing::{
    IntegrationTest, assert_emails, assert_emails_count, assert_enqueued_email_with, assert_enqueued_emails, assert_no_emails, assert_no_part,
    assert_no_part_last, assert_part, assert_part_last, capture_emails, deliver_enqueued_emails, deliver_enqueued_emails_with, deliveries,
    perform_enqueued_jobs, read_fixture, setup, travel,
};

static LOG: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn push_log(entry: impl Into<String>) {
    LOG.lock().unwrap().push(entry.into());
}

fn take_log() -> Vec<String> {
    std::mem::take(&mut *LOG.lock().unwrap())
}

#[derive(Default)]
struct InvitationsMailer {
    inviter_email: Option<String>,
    invitee_email: Option<String>,
    action_tag: Option<String>,
}

#[nails::mailer]
impl InvitationsMailer {
    fn default_headers(&self, _ctx: &MailerCtx) -> MailerDefaults {
        let mut d = MailerDefaults::new().from("invites@example.com").header("X-Mailer-App", "Nails");
        if let Some(to) = &self.invitee_email {
            d = d.to(to.clone());
        }
        if let Some(reply) = &self.inviter_email {
            d = d.reply_to(reply.clone());
        }
        d
    }

    fn deliver_later_queue_name() -> &'static str {
        "custom_mailers"
    }

    fn around_action(&mut self, ctx: &mut MailerCtx, next: nails::mailer::MailerActionNext<'_, Self>) -> Result<Option<Mail>> {
        push_log("around_action:before");
        let r = next.call(self, ctx);
        push_log("around_action:after");
        r
    }

    fn before_action(&mut self, ctx: &mut MailerCtx) -> Result<()> {
        push_log(format!("before_action:{}", ctx.action_name));
        self.inviter_email = ctx.param_str("inviter").map(ToString::to_string);
        self.invitee_email = ctx.param_str("invitee").map(ToString::to_string);
        if ctx.param_str("halt_action") == Some("yes") {
            ctx.halt();
        }
        Ok(())
    }

    fn after_action(&mut self, _ctx: &mut MailerCtx) -> Result<()> {
        push_log("after_action");
        Ok(())
    }

    fn around_deliver(&mut self, ctx: &mut MailerCtx, message: &mut Message, next: nails::mailer::MailerDeliverNext<'_, Self>) -> Result<()> {
        push_log("around_deliver:before");
        let r = next.call(self, ctx, message);
        push_log("around_deliver:after");
        r
    }

    fn before_deliver(&mut self, ctx: &mut MailerCtx, message: &mut Message) -> Result<()> {
        push_log(format!("before_deliver:{}", message.subject));
        if ctx.param_str("halt_deliver") == Some("yes") {
            ctx.halt();
        }
        Ok(())
    }

    fn after_deliver(&mut self, _ctx: &mut MailerCtx, message: &Message) -> Result<()> {
        let tag = self.action_tag.as_deref().unwrap_or("none");
        push_log(format!("after_deliver:{}:{tag}", message.subject));
        Ok(())
    }

    fn rescue_from(&mut self, _ctx: &mut MailerCtx, error: Error) -> Result<()> {
        push_log(format!("rescue_from:{error}"));
        if error.to_string().contains("recoverable") {
            return Ok(());
        }
        Err(error)
    }

    pub fn invite(&mut self, project: Option<String>, ctx: &mut MailerCtx) -> Result<Mail> {
        let project = project.unwrap_or_else(|| "Basecamp".to_string());
        self.action_tag = Some(format!("tag:{project}"));
        ctx.attach_inline("logo.png", b"PNGDATA".to_vec())?;
        ctx.add_header("X-Project", &project);
        let mail = ctx.mail().subject(format!("Invited to {project}")).with(context! { project, inviter => self.inviter_email.clone().unwrap_or_default() });
        // Verify LateAttachmentsProxy guard when attaching after `ctx.mail()`.
        if ctx.param_str("late_attach") == Some("yes") {
            ctx.attach("too_late.txt", b"nope".to_vec())?;
        }
        Ok(mail)
    }

    pub fn null_mail(&mut self, _ctx: &mut MailerCtx) -> Option<Mail> {
        None
    }

    pub fn boom(&mut self, _ctx: &mut MailerCtx) -> Result<Mail> {
        Err(Error::Other("recoverable mailer boom".into()))
    }
}

fn configure_mailer(m: &mut MailerConfig) {
    m.register_mailer::<InvitationsMailer>();
}

fn configure_previews(p: &mut MailerPreviews) {
    p.add_with_params("invitations_mailer/invite", |params| {
        let project = params.get("project").unwrap_or("PreviewProject");
        Ok(Mail::new("invitations_mailer/invite")
            .to("preview@example.com")
            .subject(format!("Preview {project}"))
            .attach("readme.txt", b"hello attachment".to_vec())
            .attach_inline("logo.png", b"PNGDATA".to_vec())
            .with(context! { project, inviter => "ada@example.com" }))
    });
}

fn application() -> nails::Application {
    nails::Application::new("action_mailer_parity_test").mailer(configure_mailer).mailer_previews(configure_previews)
}

#[test]
fn action_mailer_full_parity() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    let views = root.join("app/views");
    std::fs::create_dir_all(views.join("invitations_mailer")).unwrap();
    std::fs::create_dir_all(views.join("layouts")).unwrap();
    std::fs::create_dir_all(root.join("test/fixtures/invitations_mailer")).unwrap();

    std::fs::write(views.join("invitations_mailer/invite.html.jinja"), "<h1>Invited to {{ project }}</h1><img src=\"cid:logo.png\"><p>By {{ inviter }}</p>")
        .unwrap();
    std::fs::write(views.join("invitations_mailer/invite.text.jinja"), "{{ block_format('Invited to ' ~ project ~ '\\n\\n* fast * reliable') }}").unwrap();
    std::fs::write(views.join("layouts/mailer.html.jinja"), "<html><body>{{ yield }}</body></html>").unwrap();
    std::fs::write(views.join("layouts/mailer.text.jinja"), "{{ yield }}").unwrap();
    std::fs::write(root.join("test/fixtures/invitations_mailer/invite"), "Expected fixture body").unwrap();

    std::env::set_current_dir(&root).unwrap();

    test_parameterized_mailer_callbacks_and_defaults();
    test_lazy_delivery_and_deliver_later_and_rescue();
    test_interceptors_observers_and_delivery_flags();
    test_custom_and_file_delivery_methods(&root);
    test_previews_and_downloads_and_helpers();
}

// Rails: ActionMailer::Parameterized, ActionMailer::Callbacks, ActionMailer::Base#default
// https://api.rubyonrails.org/v8.1.0/classes/ActionMailer/Parameterized.html
fn test_parameterized_mailer_callbacks_and_defaults() {
    let _db = setup(application);

    take_log();
    let delivery = InvitationsMailer::with(json!({
        "inviter": "boss@example.com",
        "invitee": "new@example.com"
    }))
    .invite(Some("Rails 8".into()));
    assert!(!delivery.is_processed());

    let msg = delivery.deliver_now().unwrap().unwrap();
    assert!(delivery.is_processed());
    assert_eq!(msg.from, "invites@example.com");
    assert_eq!(msg.to, vec!["new@example.com"]);
    assert_eq!(msg.reply_to.as_deref(), Some("boss@example.com"));
    assert_eq!(msg.header("x-mailer-app"), Some("Nails"));
    assert_eq!(msg.header("x-project"), Some("Rails 8"));
    assert_eq!(
        take_log(),
        vec![
            "around_action:before",
            "before_action:invite",
            "after_action",
            "around_action:after",
            "around_deliver:before",
            "before_deliver:Invited to Rails 8",
            "after_deliver:Invited to Rails 8:tag:Rails 8",
            "around_deliver:after",
        ]
    );

    // MailHelper (`block_format`) rendered inside text template + assert_part / assert_no_part.
    let text = assert_part_last("text");
    assert!(text.contains("  * fast\n  * reliable\n"), "{text}");
    let html = assert_part("html", &msg);
    assert!(html.contains("<h1>Invited to Rails 8</h1>"), "{html}");
    assert_no_part("application/pdf", &msg);
    assert_no_part_last("application/xml");
    assert_eq!(read_fixture::<InvitationsMailer>("invite").unwrap(), "Expected fixture body");

    // Halting in before_action skips action, after_action, and delivery.
    take_log();
    assert_no_emails(|| {
        let d = InvitationsMailer::with(json!({ "halt_action": "yes" })).invite(None);
        assert!(d.deliver_now().unwrap().is_none());
    });
    assert_eq!(take_log(), vec!["around_action:before", "before_action:invite", "around_action:after"]);

    // Halting in before_deliver skips delivery and after_deliver.
    take_log();
    assert_no_emails(|| {
        let d = InvitationsMailer::with(json!({ "invitee": "a@b.com", "halt_deliver": "yes" })).invite(None);
        let _ = d.deliver_now().unwrap();
    });
    assert_eq!(
        take_log(),
        vec![
            "around_action:before",
            "before_action:invite",
            "after_action",
            "around_action:after",
            "around_deliver:before",
            "before_deliver:Invited to Basecamp",
            "around_deliver:after",
        ]
    );

    // NullMail (action returns None) skips deliver callbacks and sends nothing.
    take_log();
    assert_no_emails(|| {
        let d = InvitationsMailer::null_mail();
        assert!(d.deliver_now().unwrap().is_none());
    });
    assert_eq!(take_log(), vec!["around_action:before", "before_action:null_mail", "after_action", "around_action:after"]);

    // LateAttachmentsProxy rejects attaching after `ctx.mail()`.
    let late = InvitationsMailer::with(json!({ "invitee": "a@b.com", "late_attach": "yes" })).invite(None);
    let err = late.deliver_now().unwrap_err();
    assert!(matches!(err, Error::Mailer(MailError::LateAttachment(_))), "{err:?}");
}

// Rails: ActionMailer::MessageDelivery, ActionMailer::MailDeliveryJob, ActionMailer.deliver_all_later, ActionMailer::Rescuable
// https://api.rubyonrails.org/v8.1.0/classes/ActionMailer/MessageDelivery.html
fn test_lazy_delivery_and_deliver_later_and_rescue() {
    let _db = setup(application);

    // Accessing `.message()` before `.deliver_later()` fails with ALREADY_PROCESSED_MESSAGE.
    let delivery = InvitationsMailer::with(json!({ "invitee": "lazy@example.com" })).invite(Some("Lazy".into()));
    assert!(delivery.message().unwrap().is_some());
    assert!(delivery.is_processed());
    let err = delivery.deliver_later().unwrap_err();
    assert!(matches!(err, Error::Mailer(MailError::AlreadyProcessed(_))), "{err:?}");

    // Deferred deliver_later enqueues MailerDeliveryJob on custom queue & runs via assert_enqueued_email_with.
    let params = json!({ "invitee": "later@example.com" });
    let args = vec![json!("QueuedProject")];
    assert_enqueued_email_with::<InvitationsMailer, _>("invite", Some(&params), Some(&args), Some("custom_mailers"), || {
        InvitationsMailer::with(params.clone()).invite(Some("QueuedProject".into())).deliver_later().unwrap();
    });

    // deliver_enqueued_emails_with filters by queue and preserves self state through after_deliver.
    take_log();
    assert_eq!(deliver_enqueued_emails_with(Some("other_queue"), None), 0);
    assert_eq!(deliver_enqueued_emails_with(Some("custom_mailers"), None), 1);
    assert_emails_count(1);
    assert_eq!(deliveries()[0].to, vec!["later@example.com"]);
    assert!(take_log().iter().any(|e| e == "after_deliver:Invited to QueuedProject:tag:QueuedProject"));

    // Boot-registered mailer delivers a serialized MailerDeliveryJob without ever calling its builder in-process.
    #[derive(Default)]
    struct WorkerOnlyMailer;
    #[nails::mailer]
    impl WorkerOnlyMailer {
        pub fn ping(&mut self, ctx: &mut MailerCtx) -> Mail {
            ctx.mail().body("worker-pong").to("ops@example.com").subject("WorkerPing")
        }
    }
    configure(|c| {
        c.register_mailer::<WorkerOnlyMailer>();
    });
    assert_emails(1, || {
        nails::mailer::MailerDeliveryJob {
            mailer: "WorkerOnlyMailer".into(),
            action: "ping".into(),
            delivery_method: "deliver_now".into(),
            params: None,
            args: Vec::new(),
        }
        .perform_later()
        .unwrap();
        assert_eq!(deliver_enqueued_emails(), 1);
    });
    assert_eq!(deliveries().last().unwrap().subject, "WorkerPing");

    // ActionMailer.deliver_all_later batch-enqueues multiple deliveries with wait option.
    let d1 = InvitationsMailer::with(json!({ "invitee": "b1@example.com" })).invite(Some("B1".into()));
    let d2 = InvitationsMailer::with(json!({ "invitee": "b2@example.com" })).invite(Some("B2".into()));
    assert_enqueued_emails(2, || {
        let jobs = deliver_all_later(&[d1, d2], DeliveryOptions::new().wait(Duration::from_mins(10))).unwrap();
        assert_eq!(jobs.len(), 2);
    });
    // Not due yet, then due after travel.
    assert_eq!(deliver_enqueued_emails(), 0);
    travel(Duration::from_secs(601), || {
        assert_eq!(deliver_enqueued_emails(), 2);
    });

    // capture_emails captures both deliver_now and deliver_later!
    let captured = capture_emails(|| {
        Mail::inline_body("now").to("now@example.com").subject("Now").deliver_now().unwrap();
        InvitationsMailer::with(json!({ "invitee": "cap@example.com" })).invite(Some("Cap".into())).deliver_later().unwrap();
    });
    assert_eq!(captured.len(), 2);
    assert_eq!(captured[0].subject, "Now");
    assert_eq!(captured[1].subject, "Invited to Cap");

    // rescue_from catches recoverable errors inside background MailerDeliveryJob!
    take_log();
    InvitationsMailer::boom().deliver_later().unwrap();
    assert_eq!(perform_enqueued_jobs(), 1);
    assert!(take_log().iter().any(|l| l.contains("rescue_from:recoverable mailer boom")));
}

// Rails: ActionMailer::Base.register_interceptor, register_observer, perform_deliveries, raise_delivery_errors
fn test_interceptors_observers_and_delivery_flags() {
    struct RewriteInterceptor;
    impl MailInterceptor for RewriteInterceptor {
        fn name(&self) -> &str {
            "rewrite"
        }
        fn delivering_email(&self, message: &mut Message) -> Result<()> {
            message.subject = format!("[SANDBOX] {}", message.subject);
            if message.to.iter().any(|t| t == "block@example.com") {
                message.perform_deliveries = false;
            }
            Ok(())
        }
    }

    struct AuditObserver(Arc<Mutex<Vec<String>>>);
    impl MailObserver for AuditObserver {
        fn name(&self) -> &str {
            "audit"
        }
        fn delivered_email(&self, message: &Message) {
            self.0.lock().unwrap().push(message.subject.clone());
        }
    }

    let _db = setup(application);
    let observed = Arc::new(Mutex::new(Vec::new()));
    configure(|c| {
        c.register_interceptor(Arc::new(RewriteInterceptor)).register_observer(Arc::new(AuditObserver(observed.clone())));
    });

    // Interceptor rewrites subject; observer sees delivered message.
    assert_emails(1, || {
        Mail::inline_body("hi").to("ok@example.com").subject("Hello").deliver_now().unwrap();
    });
    assert_eq!(deliveries().last().unwrap().subject, "[SANDBOX] Hello");
    assert_eq!(*observed.lock().unwrap(), vec!["[SANDBOX] Hello".to_string()]);

    // Interceptor setting perform_deliveries = false aborts delivery and skips observer.
    assert_no_emails(|| {
        Mail::inline_body("blocked").to("block@example.com").subject("Blocked").deliver_now().unwrap();
    });
    assert_eq!(observed.lock().unwrap().len(), 1);

    // deliver_now_bang bypasses perform_deliveries = false!
    configure(|c| {
        c.perform_deliveries(false);
    });
    assert_no_emails(|| {
        Mail::inline_body("skipped").to("ok@example.com").subject("Skipped").deliver_now().unwrap();
    });
    assert_emails(1, || {
        Mail::inline_body("forced").to("ok@example.com").subject("Forced").deliver_now_bang().unwrap();
    });
    configure(|c| {
        c.perform_deliveries(true).unregister_interceptor("rewrite").unregister_observer("audit").clear_interceptors().clear_observers();
    });
}

// Rails: ActionMailer::DeliveryMethods#add_delivery_method, raise_delivery_errors, file_settings
fn test_custom_and_file_delivery_methods(root: &std::path::Path) {
    struct FailingTransport;
    impl DeliveryMethod for FailingTransport {
        fn deliver(&self, _message: &Message) -> Result<()> {
            Err(Error::Mailer(MailError::Delivery("upstream 550".into())))
        }
    }

    struct RecordingTransport(Arc<Mutex<Vec<String>>>);
    impl DeliveryMethod for RecordingTransport {
        fn deliver(&self, message: &Message) -> Result<()> {
            self.0.lock().unwrap().push(message.subject.clone());
            Ok(())
        }
    }

    let _db = setup(application);
    let recorded = Arc::new(Mutex::new(Vec::new()));
    configure(|c| {
        c.add_delivery_method("failing", Arc::new(FailingTransport)).add_delivery_method("recording", Arc::new(RecordingTransport(recorded.clone())));
    });

    // Custom delivery method per mail
    Mail::inline_body("custom").to("a@example.com").subject("Recorded").delivery_method("recording").deliver_now().unwrap();
    assert_eq!(*recorded.lock().unwrap(), vec!["Recorded".to_string()]);

    // raise_delivery_errors = false suppresses transport error in deliver_now,
    // while deliver_now_bang and deliver_later_bang both still raise!
    configure(|c| {
        c.raise_delivery_errors(false);
    });
    Mail::inline_body("err").to("a@example.com").subject("Suppressed").delivery_method("failing").deliver_now().unwrap();
    let err = Mail::inline_body("err").to("a@example.com").subject("Forced").delivery_method("failing").deliver_now_bang().unwrap_err();
    assert!(matches!(err, Error::Mailer(MailError::Delivery(_))), "{err:?}");
    Mail::inline_body("err").to("a@example.com").subject("ForcedLater").delivery_method("failing").deliver_later_bang().unwrap();
    let failed = std::panic::catch_unwind(perform_enqueued_jobs);
    assert!(failed.is_err(), "deliver_later_bang must raise even when raise_delivery_errors is false");
    configure(|c| {
        c.raise_delivery_errors(true);
    });

    // Per-message `message.raise_delivery_errors = false` set by an interceptor suppresses transport
    // errors even when global `raise_delivery_errors` is true, while `deliver_now_bang` still raises.
    struct SuppressErrorsInterceptor;
    impl MailInterceptor for SuppressErrorsInterceptor {
        fn name(&self) -> &str {
            "suppress_errors"
        }
        fn delivering_email(&self, message: &mut Message) -> Result<()> {
            message.raise_delivery_errors = false;
            Ok(())
        }
    }
    configure(|c| {
        c.register_interceptor(Arc::new(SuppressErrorsInterceptor));
    });
    Mail::inline_body("err").to("a@example.com").subject("PerMsgSuppressed").delivery_method("failing").deliver_now().unwrap();
    let forced = Mail::inline_body("err").to("a@example.com").subject("PerMsgForced").delivery_method("failing").deliver_now_bang().unwrap_err();
    assert!(matches!(forced, Error::Mailer(MailError::Delivery(_))), "{forced:?}");
    configure(|c| {
        c.unregister_interceptor("suppress_errors");
    });

    // Custom FileSettings location
    let mail_dir = root.join("tmp/custom_mails");
    configure(|c| {
        c.file_settings(FileSettings { location: mail_dir.clone(), extension: None });
    });
    Mail::inline_body("on disk").to("a@example.com").subject("Saved").delivery_method("file").deliver_now().unwrap();
    let entries: Vec<_> = std::fs::read_dir(&mail_dir).unwrap().flatten().collect();
    assert_eq!(entries.len(), 1);
    configure(|c| {
        c.clear_delivery_method();
    });
}

// Rails: ActionMailer::Preview, InlinePreviewInterceptor, /rails/mailers & /nails/mailers
fn test_previews_and_downloads_and_helpers() {
    struct TagPreviewInterceptor;
    impl PreviewInterceptor for TagPreviewInterceptor {
        fn name(&self) -> &str {
            "tag_preview"
        }
        fn previewing_email(&self, message: &mut Message) -> Result<()> {
            message.subject = format!("[PREVIEW] {}", message.subject);
            Ok(())
        }
    }

    let mut t = IntegrationTest::new(application);
    configure(|c| {
        c.show_previews(true).register_preview_interceptor(Arc::new(TagPreviewInterceptor));
    });

    let p = preview_with_params("invitations_mailer/invite", &Params::from_pairs(&[("project", "Alpha")])).unwrap();
    assert_eq!(p.subject, "[PREVIEW] Preview Alpha");
    // InlinePreviewInterceptor converted cid:logo.png to a data URI.
    assert!(p.html.as_deref().unwrap().contains("data:image/png;base64,"), "{:?}", p.html);

    // Both /rails/mailers and /nails/mailers work, plus ?part= and /download/
    t.get("/rails/mailers");
    t.assert_response(200);
    t.assert_body_includes("invitations_mailer/invite");

    t.get("/rails/mailers/invitations_mailer/invite?project=Beta");
    t.assert_response(200);
    t.assert_body_includes("[PREVIEW] Preview Beta");

    t.get("/nails/mailers/invitations_mailer/invite?part=text/plain");
    t.assert_response(200);
    t.assert_body_includes("* fast");

    t.get("/rails/mailers/download/invitations_mailer/invite");
    t.assert_response(200);
    t.assert_body_includes("Subject: [PREVIEW] Preview PreviewProject");

    t.get("/rails/mailers/download/invitations_mailer/invite?filename=readme.txt");
    t.assert_response(200);
    assert_eq!(t.body(), "hello attachment");

    configure(|c| {
        c.unregister_preview_interceptor("tag_preview").reset_preview_interceptors().clear_show_previews();
    });

    // `#[nails::mailer(name = "...")]` + fallible argument serialization (no panic).
    #[derive(Default)]
    struct AlertsMailer;

    struct UnserializableArg;
    impl serde::Serialize for UnserializableArg {
        fn serialize<S: serde::Serializer>(&self, _serializer: S) -> std::result::Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("cannot serialize arg"))
        }
    }
    impl<'de> serde::Deserialize<'de> for UnserializableArg {
        fn deserialize<D: serde::Deserializer<'de>>(_deserializer: D) -> std::result::Result<Self, D::Error> {
            Ok(Self)
        }
    }

    #[nails::mailer(name = "Custom::AlertsMailer")]
    impl AlertsMailer {
        pub fn alert(&mut self, _arg: UnserializableArg, ctx: &mut MailerCtx) -> Mail {
            ctx.mail().body("alert").to("ops@example.com")
        }
    }

    let delivery = AlertsMailer::alert(UnserializableArg);
    assert_eq!(delivery.mailer_class(), "Custom::AlertsMailer");
    assert!(matches!(delivery.message(), Err(Error::Mailer(MailError::InvalidMessage(_)))));
    assert!(matches!(delivery.deliver_later(), Err(Error::Mailer(MailError::InvalidMessage(_)))));

    // SmtpSettings redacts password in Debug output.
    let smtp = SmtpSettings { password: Some("top-secret-smtp".into()), ..SmtpSettings::default() };
    let dbg = format!("{smtp:?}");
    assert!(!dbg.contains("top-secret-smtp"), "{dbg}");
    assert!(dbg.contains("[REDACTED]"), "{dbg}");
}
