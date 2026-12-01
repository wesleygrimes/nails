//! Mailer rendering and delivery against a booted test app whose root is a
//! temp dir with mail templates. Its own binary because the app is process-global.

use nails::mailer::Mail;
use nails::testing::{deliveries, enqueued_jobs, perform_enqueued_jobs, setup};

fn application() -> nails::Application {
    nails::Application::new("mailer_test")
}

#[test]
fn mailer() {
    let root = std::env::temp_dir().join(format!("nails_mailer_{}", std::process::id()));
    let views = root.join("app/views");
    std::fs::create_dir_all(views.join("user_mailer")).unwrap();
    std::fs::create_dir_all(views.join("layouts")).unwrap();
    std::fs::write(views.join("user_mailer/welcome.html.jinja"), "<p>Hi {{ name }}</p>").unwrap();
    std::fs::write(views.join("user_mailer/welcome.text.jinja"), "Hi {{ name }}").unwrap();
    std::fs::write(views.join("layouts/mailer.html.jinja"), "<html><body>{{ yield }}</body></html>").unwrap();
    std::fs::write(views.join("layouts/mailer.text.jinja"), "{{ yield }}\n-- Nails").unwrap();
    std::env::set_current_dir(&root).unwrap();
    let _db = setup(application);

    let welcome = || Mail::new("user_mailer/welcome").to("ada@example.com").with(nails::context! { name => "<Ada>" });
    let message = welcome().render().unwrap();
    assert_eq!(message.html.as_deref(), Some("<html><body><p>Hi &lt;Ada&gt;</p></body></html>"));
    assert_eq!(message.text.as_deref(), Some("Hi <Ada>\n-- Nails"));
    assert_eq!(message.subject, "Welcome");
    assert_eq!(message.mailer, "UserMailer#welcome");
    assert_eq!(message.from, "from@example.com");
    assert!(message.id.ends_with("@www.example.com.mail"), "{}", message.id);

    let delivered = welcome().subject("Hello").deliver_now().unwrap();
    assert_eq!(deliveries(), vec![delivered]);

    welcome().deliver_later().unwrap();
    assert_eq!(deliveries().len(), 1);
    assert_eq!(enqueued_jobs(), 1);
    assert_eq!(perform_enqueued_jobs(), 1);
    assert_eq!(deliveries().len(), 2);
    assert_eq!(deliveries()[1].subject, "Welcome");

    let eml = String::from_utf8(message.to_lettre().unwrap().formatted()).unwrap();
    for header in ["From: from@example.com", "To: ada@example.com", "Subject: Welcome", &format!("Message-ID: <{}>", message.id), "Date: "] {
        assert!(eml.contains(header), "missing {header:?} in\n{eml}");
    }
    assert!(eml.contains("Content-Type: multipart/alternative"), "{eml}");
    assert!(eml.contains("Content-Type: text/plain") && eml.contains("Content-Type: text/html"), "{eml}");

    let missing = Mail::new("user_mailer/missing").render().unwrap_err();
    assert!(missing.to_string().contains("Missing template user_mailer/missing"), "{missing}");

    let _ = std::fs::remove_dir_all(&root);
}
