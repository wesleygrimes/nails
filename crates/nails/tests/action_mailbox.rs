//! End-to-end Action Mailbox Rails 8.1 parity suite:
//! `InboundEmail` lifecycle, `MessageId` extraction/dedup, `Router` matchers,
//! `Mailbox` callbacks & `rescue_from` & `bounce_with`/`bounce_now_with`,
//! `RoutingJob` & `IncinerationJob`, custom `RawEmailStore`, all 5 HTTP Ingresses
//! (Relay, Postmark, `SendGrid`, Mailgun, Mandrill), Development Conductor,
//! `Relayer` HTTP client, and `ActionMailbox::TestHelper` / `MailboxTest`.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use hmac::{Hmac, KeyInit, Mac};
use nails::mailbox::{
    ActionMailbox, All, InboundEmail, InboundEmailStatus, InboundMailBuilder, IncinerationJob, Ingress, Mailbox, MailboxCtx, MailboxError, MailboxNext,
    RawEmailStore, Relayer, RouteMatcher, RoutingJob,
};
use nails::mailer::{Mail, ParsedMail};
use nails::prelude::*;
use nails::testing::{
    IntegrationTest, JobFilter, MailboxTest, assert_difference, assert_emails, assert_enqueued_emails, assert_enqueued_jobs_with, assert_enqueued_with,
    assert_no_enqueued_jobs_with, create_inbound_email_from_fixture, create_inbound_email_from_mail, create_inbound_email_from_source, deliver_enqueued_emails,
    deliveries, perform_enqueued_jobs, perform_enqueued_jobs_with, receive_inbound_email_from_fixture, receive_inbound_email_from_mail,
    receive_inbound_email_from_source, setup, travel, travel_to,
};
use sha1::Sha1;
use sha2::Sha256;

static EVENTS: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn record(event: impl Into<String>) {
    EVENTS.lock().unwrap().push(event.into());
}

fn take_events() -> Vec<String> {
    std::mem::take(&mut *EVENTS.lock().unwrap())
}

#[derive(Default)]
struct SupportMailbox;

impl Mailbox for SupportMailbox {
    fn around_processing(&mut self, ctx: &mut MailboxCtx<'_>, next: MailboxNext<'_, Self>) -> Result<()> {
        record("around:before");
        let res = next.call(self, ctx);
        record("around:after");
        res
    }

    fn before_processing(&mut self, ctx: &mut MailboxCtx<'_>) -> Result<()> {
        record(format!("before:{}", ctx.inbound_email().status));
        if ctx.mail().subject() == Some("BOUNCE_SILENT") {
            ctx.mark_bounced()?;
        } else if ctx.mail().subject() == Some("BOUNCE_WITH") {
            let reply = Mail::inline_body("Not allowed").to("sender@example.com").subject("Bounce notice");
            ctx.bounce_with(reply)?;
        } else if ctx.mail().subject() == Some("BOUNCE_NOW") {
            let reply = Mail::inline_body("Immediate bounce").to("sender@example.com").subject("Immediate bounce");
            ctx.bounce_now_with(reply)?;
        } else if ctx.mail().subject() == Some("DOUBLE_BOUNCE") {
            ctx.mark_bounced()?;
            let reply = Mail::inline_body("Second bounce").to("sender@example.com").subject("Second bounce");
            let err = ctx.bounce_with(reply).unwrap_err();
            record(format!("double_bounce_err:{err}"));
        }
        Ok(())
    }

    fn process(&mut self, ctx: &mut MailboxCtx<'_>) -> Result<()> {
        record(format!("process:{}", ctx.mail().subject().unwrap_or_default()));
        if ctx.mail().subject() == Some("RESCUED_ERROR") {
            return Err(Error::Other("verification failed".into()));
        }
        if ctx.mail().subject() == Some("UNHANDLED_ERROR") {
            return Err(Error::RecordNotFound("missing record".into()));
        }
        Ok(())
    }

    fn after_processing(&mut self, _ctx: &mut MailboxCtx<'_>) -> Result<()> {
        record("after");
        Ok(())
    }

    fn rescue_from(&mut self, ctx: &mut MailboxCtx<'_>, error: Error) -> Result<()> {
        record(format!("rescue:status={}:err={error}", ctx.inbound_email().status));
        if matches!(error, Error::Other(_)) {
            ctx.mark_bounced()?;
            return Ok(());
        }
        Err(error)
    }
}

#[derive(Default)]
struct RepliesMailbox;

impl Mailbox for RepliesMailbox {
    fn process(&mut self, ctx: &mut MailboxCtx<'_>) -> Result<()> {
        record(format!("replies:{}", ctx.mail().subject().unwrap_or_default()));
        Ok(())
    }
}

#[derive(Default)]
struct CustomMatcherMailbox;

impl Mailbox for CustomMatcherMailbox {
    fn process(&mut self, _ctx: &mut MailboxCtx<'_>) -> Result<()> {
        record("custom_matcher");
        Ok(())
    }
}

#[derive(Default)]
struct FnMailbox;

impl Mailbox for FnMailbox {
    fn process(&mut self, _ctx: &mut MailboxCtx<'_>) -> Result<()> {
        record("fn_mailbox");
        Ok(())
    }
}

#[derive(Default)]
struct BackstopMailbox;

impl Mailbox for BackstopMailbox {
    fn process(&mut self, _ctx: &mut MailboxCtx<'_>) -> Result<()> {
        record("backstop");
        Ok(())
    }
}

struct PriorityHeaderMatcher;

impl RouteMatcher for PriorityHeaderMatcher {
    fn matches(&self, _inbound_email: &InboundEmail, mail: &ParsedMail) -> bool {
        mail.header("x-priority-route") == Some("vip")
    }
}

fn configure_mailbox(m: &mut ActionMailbox) {
    m.routing::<SupportMailbox>("support@example.com")
        .routing_regex::<RepliesMailbox>(r"(?i)^replies-\w+@example\.com$")
        .routing_matcher::<CustomMatcherMailbox>(PriorityHeaderMatcher)
        .routing_fn::<FnMailbox>(|_email, mail| mail.to().len() > 2);
}

fn application() -> nails::Application {
    nails::Application::new("mailbox_test").mailbox(configure_mailbox)
}

fn basic_auth(user: &str, pass: &str) -> String {
    format!("Basic {}", B64.encode(format!("{user}:{pass}")))
}

#[test]
fn action_mailbox_full_parity() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    std::fs::create_dir_all(root.join("test/fixtures/files")).unwrap();
    std::fs::write(
        root.join("test/fixtures/files/welcome.eml"),
        "From: \"Baggins, Bilbo\" <bilbo@bagend.com>\r\nTo: support@example.com\r\nMessage-ID: <welcome-fixture@example.com>\r\nSubject: Welcome\r\n\r\nHello from fixture!",
    )
    .unwrap();
    std::env::set_current_dir(&root).unwrap();

    test_inbound_email_creation_and_dedup();
    test_router_matchers_and_unmatched_bounce();
    test_mailbox_callbacks_bounces_and_rescue();
    test_incineration_lifecycle();
    test_custom_raw_email_store();
    test_all_five_ingresses();
    test_conductor_dev_and_non_dev();
    test_relayer_over_real_http();
    test_helpers_and_mailbox_test();
}

// Rails: ActionMailbox::InboundEmail::MessageId & Routable
// https://api.rubyonrails.org/v8.1.0/classes/ActionMailbox/InboundEmail.html
fn test_inbound_email_creation_and_dedup() {
    let _db = setup(application);

    // Creating a pending inbound email enqueues RoutingJob on `action_mailbox_routing`.
    let raw = "From: a@example.com\r\nTo: support@example.com\r\nMessage-ID: <unique-1@example.com>\r\nSubject: Hi\r\n\r\nBody";
    let email = assert_enqueued_with(|job: &RoutingJob| job.inbound_email_id > 0, || InboundEmail::create_and_extract_message_id(raw).unwrap().unwrap());
    assert!(email.is_pending());
    assert_eq!(email.message_id, "unique-1@example.com");
    assert_eq!(email.message_checksum.len(), 40);

    // Duplicate (message_id, message_checksum) returns Ok(None) cleanly, including inside an enclosing transaction.
    let dup = nails::transaction(|| {
        let dup = InboundEmail::create_and_extract_message_id(raw)?;
        assert!(InboundEmail::count()? >= 1);
        Ok(dup)
    })
    .unwrap();
    assert!(dup.is_none());

    // Missing Message-ID synthesizes `<checksum>@<host>.mail`.
    let no_id = "From: a@example.com\r\nTo: support@example.com\r\nSubject: Missing ID\r\n\r\nHi";
    let synth = InboundEmail::create_and_extract_message_id_with_status(no_id, InboundEmailStatus::Processing).unwrap().unwrap();
    assert!(synth.message_id.starts_with(&format!("{}@", synth.message_checksum)), "{}", synth.message_id);
    assert!(synth.message_id.ends_with(".mail"), "{}", synth.message_id);

    // Performing enqueued RoutingJob delivers the pending email.
    take_events();
    assert_eq!(perform_enqueued_jobs_with(JobFilter::new().queue("action_mailbox_routing")), 1);
    let mut reloaded = InboundEmail::find(email.id).unwrap();
    reloaded.reload().unwrap();
    assert!(reloaded.is_delivered());
    assert_eq!(take_events(), vec!["around:before", "before:processing", "process:Hi", "after", "around:after"]);
}

// Rails: ActionMailbox::Router & ActionMailbox::Router::Route
// https://api.rubyonrails.org/v8.1.0/classes/ActionMailbox/Router.html
fn test_router_matchers_and_unmatched_bounce() {
    let _db = setup(application);

    // Case-insensitive exact match across To, Cc, Bcc, X-Original-To, X-Forwarded-To.
    for builder in [
        InboundMailBuilder::new().to("SUPPORT@EXAMPLE.COM").subject("to"),
        InboundMailBuilder::new().to("other@example.com").cc("support@example.com").subject("cc"),
        InboundMailBuilder::new().to("other@example.com").bcc("support@example.com").subject("bcc"),
        InboundMailBuilder::new().to("other@example.com").x_original_to("support@example.com").subject("xot"),
        InboundMailBuilder::new().to("other@example.com").header("X-Forwarded-To", "support@example.com").subject("xft"),
    ] {
        let email = create_inbound_email_from_mail(builder).unwrap();
        assert_eq!(nails::mailbox::mailbox_for(&email).unwrap(), Some("SupportMailbox"));
    }

    // Regex route
    take_events();
    let regex_mail = receive_inbound_email_from_mail(InboundMailBuilder::new().to("REPLIES-42@example.com").subject("re")).unwrap();
    assert!(regex_mail.is_delivered());
    assert_eq!(take_events(), vec!["replies:re"]);

    // Custom RouteMatcher object
    let custom_mail = receive_inbound_email_from_mail(InboundMailBuilder::new().to("nobody@example.com").header("X-Priority-Route", "vip")).unwrap();
    assert!(custom_mail.is_delivered());
    assert_eq!(take_events(), vec!["custom_matcher"]);

    // Closure route (>2 recipients)
    let fn_mail = receive_inbound_email_from_mail(InboundMailBuilder::new().to("a@example.com").to("b@example.com").to("c@example.com")).unwrap();
    assert!(fn_mail.is_delivered());
    assert_eq!(take_events(), vec!["fn_mailbox"]);

    // Missing route bounces the email and returns MailboxError::RoutingError.
    let mut unmatched = create_inbound_email_from_mail(InboundMailBuilder::new().to("nowhere@example.com")).unwrap();
    let err = unmatched.route().unwrap_err();
    assert!(matches!(err, Error::Mailbox(MailboxError::RoutingError(_))), "{err:?}");
    assert!(unmatched.is_bounced());

    // `:all` catch-all route in a local router.
    let mut local_router = nails::mailbox::Router::new();
    local_router.routing::<SupportMailbox>("support@example.com").routing::<BackstopMailbox>(All);
    let mut fallback = create_inbound_email_from_mail(InboundMailBuilder::new().to("anything@example.com")).unwrap();
    local_router.route(&mut fallback).unwrap();
    assert!(fallback.is_delivered());
    assert_eq!(take_events(), vec!["backstop"]);
}

// Rails: ActionMailbox::Base & ActionMailbox::Callbacks
// https://api.rubyonrails.org/v8.1.0/classes/ActionMailbox/Base.html
fn test_mailbox_callbacks_bounces_and_rescue() {
    let _db = setup(application);

    // 1. Silent `bounced!` in before_processing halts process & after_processing.
    take_events();
    let email = receive_inbound_email_from_mail(InboundMailBuilder::new().to("support@example.com").subject("BOUNCE_SILENT")).unwrap();
    assert!(email.is_bounced());
    assert_eq!(take_events(), vec!["around:before", "before:processing", "around:after"]);

    // 2. `bounce_with` marks bounced and enqueues bounce mail via deliver_later.
    take_events();
    let email =
        assert_enqueued_emails(1, || receive_inbound_email_from_mail(InboundMailBuilder::new().to("support@example.com").subject("BOUNCE_WITH")).unwrap());
    assert!(email.is_bounced());
    assert_eq!(deliver_enqueued_emails(), 1);
    assert_eq!(deliveries().last().unwrap().subject, "Bounce notice");

    // 3. `bounce_now_with` marks bounced and delivers bounce mail immediately.
    take_events();
    let email = assert_emails(1, || receive_inbound_email_from_mail(InboundMailBuilder::new().to("support@example.com").subject("BOUNCE_NOW")).unwrap());
    assert!(email.is_bounced());
    assert_eq!(deliveries().last().unwrap().subject, "Immediate bounce");

    // 4. Error marks status `:failed` BEFORE `rescue_from` runs; `rescue_from` can transition to `:bounced`.
    take_events();
    let email = receive_inbound_email_from_mail(InboundMailBuilder::new().to("support@example.com").subject("RESCUED_ERROR")).unwrap();
    assert!(email.is_bounced());
    assert_eq!(
        take_events(),
        vec!["around:before", "before:processing", "process:RESCUED_ERROR", "around:after", "rescue:status=failed:err=verification failed"]
    );

    // 5. Unhandled error stays `:failed` and returns Err.
    take_events();
    let mut failing = create_inbound_email_from_mail(InboundMailBuilder::new().to("support@example.com").subject("UNHANDLED_ERROR")).unwrap();
    let err = failing.route().unwrap_err();
    assert!(matches!(err, Error::RecordNotFound(_)));
    assert!(failing.is_failed());

    // 6. Calling bounce_with after already finished returns Err and enqueues no second email.
    take_events();
    let email =
        assert_enqueued_emails(0, || receive_inbound_email_from_mail(InboundMailBuilder::new().to("support@example.com").subject("DOUBLE_BOUNCE")).unwrap());
    assert!(email.is_bounced());
    assert!(take_events().iter().any(|e| e.starts_with("double_bounce_err:")));

    // 7. try_routing_regex rejects invalid patterns without panicking, and MailboxConfig redacts secrets in Debug.
    let mut bad_router = nails::mailbox::Router::new();
    assert!(bad_router.try_routing_regex::<SupportMailbox>("[unclosed").is_err());
    nails::mailbox::configure(|m| {
        m.ingress_password("pw-secret").mailgun_signing_key("mg-secret").mandrill_api_key("md-secret");
    });
    let cfg_dbg = format!("{:?}", nails::mailbox::config());
    assert!(!cfg_dbg.contains("pw-secret") && !cfg_dbg.contains("mg-secret") && !cfg_dbg.contains("md-secret"), "{cfg_dbg}");
    assert!(cfg_dbg.contains("[REDACTED]"), "{cfg_dbg}");
}

// Rails: ActionMailbox::InboundEmail::Incineratable & IncinerationJob
// https://api.rubyonrails.org/v8.1.0/classes/ActionMailbox/IncinerationJob.html
fn test_incineration_lifecycle() {
    let _db = setup(application);
    let base = jiff::civil::date(2026, 5, 1).at(10, 0, 0, 0);

    // Delivered -> schedules IncinerationJob for 30 days later; traveling 30 days destroys it.
    travel_to(base, || {
        let mut email = create_inbound_email_from_fixture("welcome.eml").unwrap();
        assert_enqueued_jobs_with(1, JobFilter::new().only::<IncinerationJob>().queue("action_mailbox_incineration"), || {
            email.mark_delivered().unwrap();
        });
        // Not due yet: calling incinerate early keeps the record.
        assert!(!email.incinerate().unwrap());
        assert!(InboundEmail::find(email.id).is_ok());
    });

    travel_to(base, || {
        travel(Duration::from_hours(30 * 24), || {
            assert_difference(
                || InboundEmail::count().unwrap(),
                -1,
                || {
                    perform_enqueued_jobs_with(JobFilter::new().only::<IncinerationJob>());
                },
            );
        });
    });

    // Bounced and Failed also schedule incineration.
    travel_to(base, || {
        let mut bounced = create_inbound_email_from_mail(InboundMailBuilder::new().to("a@example.com").subject("b")).unwrap();
        assert_enqueued_jobs_with(1, JobFilter::new().only::<IncinerationJob>(), || {
            bounced.mark_bounced().unwrap();
        });
        let mut failed = create_inbound_email_from_mail(InboundMailBuilder::new().to("a@example.com").subject("f")).unwrap();
        assert_enqueued_jobs_with(1, JobFilter::new().only::<IncinerationJob>(), || {
            failed.mark_failed().unwrap();
        });
    });

    // IncinerationJob discards cleanly if record was already deleted.
    let mut gone = create_inbound_email_from_mail(InboundMailBuilder::new().to("a@example.com").subject("gone")).unwrap();
    gone.mark_delivered().unwrap();
    gone.destroy().unwrap();
    travel(Duration::from_hours(31 * 24), || {
        // Must not panic or propagate RecordNotFound.
        let _ = perform_enqueued_jobs_with(JobFilter::new().only::<IncinerationJob>());
    });

    // Concurrent reroute moving status back to Pending prevents a stale Incineration handle from deleting the row.
    travel_to(base, || {
        let mut stale = create_inbound_email_from_mail(InboundMailBuilder::new().to("a@example.com").subject("rerouted")).unwrap();
        stale.mark_delivered().unwrap();
        let mut concurrent = InboundEmail::find(stale.id).unwrap();
        concurrent.mark_pending().unwrap();
        travel(Duration::from_hours(31 * 24), || {
            assert!(!stale.incinerate().unwrap());
        });
        assert_eq!(InboundEmail::find(stale.id).unwrap().status, InboundEmailStatus::Pending);
    });

    // Disabling incineration prevents scheduling IncinerationJob.
    nails::mailbox::configure(|m| {
        m.incinerate(false);
    });
    let mut skipped = create_inbound_email_from_mail(InboundMailBuilder::new().to("a@example.com").subject("skip")).unwrap();
    assert_no_enqueued_jobs_with(JobFilter::new().only::<IncinerationJob>(), || {
        skipped.mark_delivered().unwrap();
    });
    nails::mailbox::configure(|m| {
        m.incinerate(true);
    });
}

fn test_custom_raw_email_store() {
    struct MemoryStore(Mutex<HashMap<String, Vec<u8>>>);
    impl RawEmailStore for MemoryStore {
        fn store(&self, key: &str, bytes: &[u8]) -> Result<()> {
            self.0.lock().unwrap().insert(key.to_string(), bytes.to_vec());
            Ok(())
        }
        fn download(&self, key: &str) -> Result<Vec<u8>> {
            self.0.lock().unwrap().get(key).cloned().ok_or_else(|| Error::RecordNotFound(key.into()))
        }
        fn delete(&self, key: &str) -> Result<()> {
            self.0.lock().unwrap().remove(key);
            Ok(())
        }
    }

    let _db = setup(application);
    let store = Arc::new(MemoryStore(Mutex::new(HashMap::new())));
    nails::mailbox::configure(|m| {
        m.raw_email_store(Some(store.clone()));
    });

    let raw = b"From: mem@example.com\r\nTo: support@example.com\r\nMessage-ID: <mem-store@example.com>\r\nSubject: Stored\r\n\r\nExternal bytes";
    let email = InboundEmail::create_and_extract_message_id_with_status(raw, InboundEmailStatus::Processing).unwrap().unwrap();
    assert_eq!(store.0.lock().unwrap().len(), 1);

    // Fresh DB load reads source back from custom store (since DB blob column is NULL).
    let loaded = InboundEmail::find(email.id).unwrap();
    assert_eq!(loaded.source().unwrap(), raw);
    assert_eq!(loaded.mail().unwrap().decoded_body(), "External bytes");

    loaded.destroy().unwrap();
    assert!(store.0.lock().unwrap().is_empty());

    // Failing external store rolls back the DB row (no orphan `raw_email = NULL` record).
    struct FailingStore;
    impl RawEmailStore for FailingStore {
        fn store(&self, _key: &str, _bytes: &[u8]) -> Result<()> {
            Err(Error::Other("object store unavailable".into()))
        }
        fn download(&self, _key: &str) -> Result<Vec<u8>> {
            Err(Error::Other("object store unavailable".into()))
        }
        fn delete(&self, _key: &str) -> Result<()> {
            Ok(())
        }
    }
    nails::mailbox::configure(|m| {
        m.raw_email_store(Some(Arc::new(FailingStore)));
    });
    let before = InboundEmail::count().unwrap();
    let err = InboundEmail::create_and_extract_message_id_with_status(raw, InboundEmailStatus::Processing).unwrap_err();
    assert!(err.to_string().contains("object store unavailable"));
    assert_eq!(InboundEmail::count().unwrap(), before);

    nails::mailbox::configure(|m| {
        m.raw_email_store(None);
    });
}

// Rails: ActionMailbox::Ingresses::{Relay,Postmark,Sendgrid,Mailgun,Mandrill}::InboundEmailsController
// https://guides.rubyonrails.org/action_mailbox_basics.html#configuration
fn test_all_five_ingresses() {
    let mut t = IntegrationTest::new(application);
    let sample_eml = "From: sender@example.com\r\nTo: support@example.com\r\nMessage-ID: <ingress-1@example.com>\r\nSubject: Ingress\r\n\r\nHello";

    // Unconfigured ingress -> 404 without executing the handler or persisting anything!
    nails::mailbox::configure(|m| {
        m.clear_ingress().ingress_password("secret-pass");
    });
    assert_no_enqueued_jobs_with(JobFilter::new().only::<RoutingJob>(), || {
        let before = InboundEmail::count().unwrap();
        t.request_with_headers(
            "POST",
            "/rails/action_mailbox/relay/inbound_emails",
            sample_eml.as_bytes().to_vec(),
            &[("content-type", "message/rfc822"), ("authorization", &basic_auth("actionmailbox", "secret-pass"))],
        );
        t.assert_response(404);
        assert_eq!(InboundEmail::count().unwrap(), before);
    });

    // 1. Relay ingress (both /rails/... and /nails/... alias)
    // Missing credentials -> 500
    nails::mailbox::configure(|m| {
        m.ingress(Ingress::Relay).clear_ingress_password();
    });
    t.request_with_headers("POST", "/rails/action_mailbox/relay/inbound_emails", sample_eml.as_bytes().to_vec(), &[("content-type", "message/rfc822")]);
    t.assert_response(500);

    nails::mailbox::configure(|m| {
        m.ingress_password("secret-pass");
    });
    // Wrong password -> 401 with WWW-Authenticate
    t.request_with_headers(
        "POST",
        "/rails/action_mailbox/relay/inbound_emails",
        sample_eml.as_bytes().to_vec(),
        &[("content-type", "message/rfc822"), ("authorization", &basic_auth("actionmailbox", "wrong"))],
    );
    t.assert_response(401);
    // Wrong Content-Type -> 415
    t.request_with_headers(
        "POST",
        "/rails/action_mailbox/relay/inbound_emails",
        sample_eml.as_bytes().to_vec(),
        &[("content-type", "text/plain"), ("authorization", &basic_auth("actionmailbox", "secret-pass"))],
    );
    t.assert_response(415);
    // Empty body -> 422
    t.request_with_headers(
        "POST",
        "/rails/action_mailbox/relay/inbound_emails",
        Vec::new(),
        &[("content-type", "message/rfc822"), ("authorization", &basic_auth("actionmailbox", "secret-pass"))],
    );
    t.assert_response(422);
    // Valid Relay -> 204 + creates InboundEmail
    assert_difference(
        || InboundEmail::count().unwrap(),
        1,
        || {
            t.request_with_headers(
                "POST",
                "/nails/action_mailbox/relay/inbound_emails",
                sample_eml.as_bytes().to_vec(),
                &[("content-type", "message/rfc822"), ("authorization", &basic_auth("actionmailbox", "secret-pass"))],
            );
            t.assert_response(204);
        },
    );

    // 2. Postmark ingress
    nails::mailbox::configure(|m| {
        m.ingress(Ingress::Postmark);
    });
    let postmark_eml = "From: pm@example.com\r\nTo: other@example.com\r\nMessage-ID: <pm-1@example.com>\r\nSubject: PM\r\n\r\nHi";
    // Malformed JSON reaches Postmark ingress and returns 422 (not 400 from generic JSON parser).
    t.request_with_headers(
        "POST",
        "/rails/action_mailbox/postmark/inbound_emails",
        b"{not valid json".to_vec(),
        &[("content-type", "application/json"), ("authorization", &basic_auth("actionmailbox", "secret-pass"))],
    );
    t.assert_response(422);
    // Missing RawEmail -> 422
    t.request_with_headers(
        "POST",
        "/rails/action_mailbox/postmark/inbound_emails",
        br#"{"OriginalRecipient":"support@example.com"}"#.to_vec(),
        &[("content-type", "application/json"), ("authorization", &basic_auth("actionmailbox", "secret-pass"))],
    );
    t.assert_response(422);
    // Valid Postmark with OriginalRecipient prepends X-Original-To
    let pm_json = serde_json::json!({ "RawEmail": postmark_eml, "OriginalRecipient": "support@example.com" }).to_string();
    t.request_with_headers(
        "POST",
        "/rails/action_mailbox/postmark/inbound_emails",
        pm_json.into_bytes(),
        &[("content-type", "application/json"), ("authorization", &basic_auth("actionmailbox", "secret-pass"))],
    );
    t.assert_response(204);
    let last = InboundEmail::last().unwrap().unwrap();
    assert!(last.mail().unwrap().recipients().contains(&"support@example.com"));

    // 3. SendGrid ingress (multipart/form-data with envelope)
    nails::mailbox::configure(|m| {
        m.ingress(Ingress::Sendgrid);
    });
    let sg_eml = "From: sg@example.com\r\nTo: other@example.com\r\nMessage-ID: <sg-1@example.com>\r\nSubject: SG\r\n\r\nHi";
    let multipart_body = format!(
        "--sgbound\r\nContent-Disposition: form-data; name=\"email\"\r\n\r\n{sg_eml}\r\n--sgbound\r\nContent-Disposition: form-data; name=\"envelope\"\r\n\r\n{{\"to\":[\"support@example.com\"]}}\r\n--sgbound--\r\n"
    );
    t.request_with_headers(
        "POST",
        "/rails/action_mailbox/sendgrid/inbound_emails",
        multipart_body.into_bytes(),
        &[("content-type", "multipart/form-data; boundary=sgbound"), ("authorization", &basic_auth("actionmailbox", "secret-pass"))],
    );
    t.assert_response(204);
    let last = InboundEmail::last().unwrap().unwrap();
    assert_eq!(last.message_id, "sg-1@example.com");
    assert!(last.mail().unwrap().recipients().contains(&"support@example.com"));

    // Non-UTF-8 8bit bytes in SendGrid multipart are preserved verbatim (no U+FFFD corruption).
    let sg_raw_8bit = b"From: sg@example.com\r\nTo: support@example.com\r\nMessage-ID: <sg-8bit@example.com>\r\nSubject: Latin1\r\n\r\nCaf\xe9";
    let mut sg_mp_8bit = Vec::new();
    sg_mp_8bit.extend_from_slice(b"--sg8bit\r\nContent-Disposition: form-data; name=\"email\"\r\n\r\n");
    sg_mp_8bit.extend_from_slice(sg_raw_8bit);
    sg_mp_8bit.extend_from_slice(b"\r\n--sg8bit--\r\n");
    t.request_with_headers(
        "POST",
        "/rails/action_mailbox/sendgrid/inbound_emails",
        sg_mp_8bit,
        &[("content-type", "multipart/form-data; boundary=sg8bit"), ("authorization", &basic_auth("actionmailbox", "secret-pass"))],
    );
    t.assert_response(204);
    let last_8bit = InboundEmail::last().unwrap().unwrap();
    assert_eq!(last_8bit.source().unwrap(), sg_raw_8bit);

    // Malformed SendGrid envelope -> 422
    let bad_sg = "email=From%3A+a%40b.com%0A%0Ahi&envelope=not-json";
    t.request_with_headers(
        "POST",
        "/rails/action_mailbox/sendgrid/inbound_emails",
        bad_sg.as_bytes().to_vec(),
        &[("content-type", "application/x-www-form-urlencoded"), ("authorization", &basic_auth("actionmailbox", "secret-pass"))],
    );
    t.assert_response(422);

    // 4. Mailgun ingress (HMAC-SHA256 + timestamp)
    nails::mailbox::configure(|m| {
        m.ingress(Ingress::Mailgun).mailgun_signing_key("mg-secret-key");
    });
    let ts = jiff::tz::Offset::UTC.to_timestamp(nails::now()).unwrap().as_second().to_string();
    let token = "tok-12345";
    let mut mac = Hmac::<Sha256>::new_from_slice(b"mg-secret-key").unwrap();
    mac.update(ts.as_bytes());
    mac.update(token.as_bytes());
    let sig = hex::encode(mac.finalize().into_bytes());
    let mg_eml = "From: mg@example.com\r\nTo: other@example.com\r\nMessage-ID: <mg-1@example.com>\r\nSubject: MG\r\n\r\nHi";
    let mut mg_form = form_urlencoded::Serializer::new(String::new());
    mg_form
        .append_pair("timestamp", &ts)
        .append_pair("token", token)
        .append_pair("signature", &sig)
        .append_pair("recipient", "support@example.com")
        .append_pair("body-mime", mg_eml);
    t.request_with_headers(
        "POST",
        "/rails/action_mailbox/mailgun/inbound_emails/mime",
        mg_form.finish().into_bytes(),
        &[("content-type", "application/x-www-form-urlencoded")],
    );
    t.assert_response(204);
    let last = InboundEmail::last().unwrap().unwrap();
    assert_eq!(last.message_id, "mg-1@example.com");
    assert!(last.mail().unwrap().recipients().contains(&"support@example.com"));

    // Non-UTF-8 percent-encoded bytes in Mailgun urlencoded payload are preserved verbatim.
    let mg_raw_8bit = b"From: mg@example.com\r\nTo: support@example.com\r\nMessage-ID: <mg-8bit@example.com>\r\nSubject: Latin1\r\n\r\nCaf\xe9";
    let mg_encoded_8bit =
        "From%3A+mg%40example.com%0D%0ATo%3A+support%40example.com%0D%0AMessage-ID%3A+%3Cmg-8bit%40example.com%3E%0D%0ASubject%3A+Latin1%0D%0A%0D%0ACaf%E9";
    let mg_body_8bit = format!("timestamp={ts}&token={token}&signature={sig}&body-mime={mg_encoded_8bit}");
    t.request_with_headers(
        "POST",
        "/rails/action_mailbox/mailgun/inbound_emails/mime",
        mg_body_8bit.into_bytes(),
        &[("content-type", "application/x-www-form-urlencoded")],
    );
    t.assert_response(204);
    let last_mg_8bit = InboundEmail::last().unwrap().unwrap();
    assert_eq!(last_mg_8bit.source().unwrap(), mg_raw_8bit);

    // Bad Mailgun signature -> 401
    t.request_with_headers(
        "POST",
        "/rails/action_mailbox/mailgun/inbound_emails/mime",
        format!("timestamp={ts}&token={token}&signature=bad&body-mime=hi").into_bytes(),
        &[("content-type", "application/x-www-form-urlencoded")],
    );
    t.assert_response(401);

    // 5. Mandrill ingress (GET/HEAD health check + HMAC-SHA1 POST)
    nails::mailbox::configure(|m| {
        m.ingress(Ingress::Mandrill).mandrill_api_key("mandrill-key");
    });
    t.head("/rails/action_mailbox/mandrill/inbound_emails");
    t.assert_response(200);
    t.get("/rails/action_mailbox/mandrill/inbound_emails");
    t.assert_response(200);

    let mandrill_eml = "From: md@example.com\r\nTo: support@example.com\r\nMessage-ID: <md-1@example.com>\r\nSubject: MD\r\n\r\nHi";
    let events_json = serde_json::json!([
        { "event": "inbound", "msg": { "raw_msg": mandrill_eml } },
        { "event": "send", "msg": { "raw_msg": "ignored" } }
    ])
    .to_string();
    let payload = format!("http://www.example.com/rails/action_mailbox/mandrill/inbound_emailsmandrill_events{events_json}");
    let mut sha1_mac = Hmac::<Sha1>::new_from_slice(b"mandrill-key").unwrap();
    sha1_mac.update(payload.as_bytes());
    let md_sig = B64.encode(sha1_mac.finalize().into_bytes());
    let mut md_form = form_urlencoded::Serializer::new(String::new());
    md_form.append_pair("mandrill_events", &events_json);
    assert_difference(
        || InboundEmail::count().unwrap(),
        1,
        || {
            t.request_with_headers(
                "POST",
                "/rails/action_mailbox/mandrill/inbound_emails",
                md_form.finish().into_bytes(),
                &[("content-type", "application/x-www-form-urlencoded"), ("x-mandrill-signature", &md_sig)],
            );
            t.assert_response(200);
        },
    );
    assert_eq!(InboundEmail::last().unwrap().unwrap().message_id, "md-1@example.com");

    // Reset ingress config
    nails::mailbox::configure(|m| {
        m.clear_ingress();
    });
}

// Rails: Rails::Conductor::ActionMailbox::{InboundEmailsController,SourcesController,ReroutesController,IncineratesController}
fn test_conductor_dev_and_non_dev() {
    let mut t = IntegrationTest::new(application);

    // Outside development (test env) -> 403 Forbidden on both /rails/ and /nails/ prefixes.
    t.get("/rails/conductor/action_mailbox/inbound_emails");
    t.assert_response(403);
    t.get("/nails/conductor/action_mailbox/inbound_emails");
    t.assert_response(403);
}

// Rails: ActionMailbox::Relayer
// https://api.rubyonrails.org/v8.1.0/classes/ActionMailbox/Relayer.html
fn test_relayer_over_real_http() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let server = std::thread::spawn(move || {
        for status_line in [
            "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n",
            "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n",
            "HTTP/1.1 500 Error\r\nContent-Length: 0\r\n\r\n",
        ] {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 4096];
            let n = stream.read(&mut buf).unwrap();
            let req = String::from_utf8_lossy(&buf[..n]);
            assert!(req.contains("Content-Type: message/rfc822"), "{req}");
            assert!(req.contains("User-Agent: Action Mailbox relayer v"), "{req}");
            assert!(req.contains(&format!("Authorization: {}", basic_auth("actionmailbox", "relay-pw"))), "{req}");
            stream.write_all(status_line.as_bytes()).unwrap();
        }
    });

    let url = format!("http://{addr}/rails/action_mailbox/relay/inbound_emails");
    let relayer = Relayer::new(&url, "relay-pw");

    let ok = relayer.relay(b"From: a@b.com\r\n\r\nhi");
    assert!(ok.is_success());
    assert_eq!(ok.status_code, "2.0.0");

    let unauth = relayer.relay(b"From: a@b.com\r\n\r\nhi");
    assert!(unauth.is_transient_failure());
    assert_eq!(unauth.status_code, "4.7.0");

    let err = relayer.relay(b"From: a@b.com\r\n\r\nhi");
    assert!(err.is_transient_failure());
    assert_eq!(err.status_code, "4.0.0");
    assert_eq!(err.message, "HTTP 500");

    server.join().unwrap();

    // Unreachable port -> 4.4.2 transient network error
    let net_err = Relayer::new(format!("http://{addr}/rails/action_mailbox/relay/inbound_emails"), "relay-pw").relay(b"hi");
    assert!(net_err.is_transient_failure());
    assert_eq!(net_err.status_code, "4.4.2");
}

// Rails: ActionMailbox::TestHelper & ActionMailbox::TestCase
// https://api.rubyonrails.org/v8.1.0/classes/ActionMailbox/TestHelper.html
fn test_helpers_and_mailbox_test() {
    let _db = setup(application);

    take_events();
    let email = receive_inbound_email_from_fixture("welcome.eml").unwrap();
    assert!(email.is_delivered());
    assert_eq!(email.message_id, "welcome-fixture@example.com");
    assert_eq!(take_events(), vec!["around:before", "before:processing", "process:Welcome", "after", "around:after"]);

    take_events();
    let direct = receive_inbound_email_from_source("From: x@example.com\r\nTo: support@example.com\r\nSubject: Direct\r\n\r\nBody").unwrap();
    assert!(direct.is_delivered());
    assert_eq!(take_events(), vec!["around:before", "before:processing", "process:Direct", "after", "around:after"]);

    // MailboxTest<M> processes one mailbox directly without router matching.
    take_events();
    let isolated = MailboxTest::<RepliesMailbox>::process_mail(InboundMailBuilder::new().to("any@example.com").subject("Unit")).unwrap();
    assert!(isolated.is_delivered());
    assert_eq!(take_events(), vec!["replies:Unit"]);

    let from_src = create_inbound_email_from_source("From: a@b.com\r\nTo: c@d.com\r\nSubject: Raw\r\n\r\nHi").unwrap();
    assert!(from_src.is_processing());
    let _ = perform_enqueued_jobs();
}
