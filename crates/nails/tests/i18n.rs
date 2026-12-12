//! End-to-end I18n integration tests across controllers, views, models,
//! mailers, routes (`default_url_options`), localized templates, and jobs.
//! Its own test binary because the booted app and I18n store are process-global.

use std::collections::BTreeMap;
use std::sync::Mutex;

use nails::i18n::{self, Fallbacks};
use nails::migration::{Migration, Schema};
use nails::prelude::*;
use nails::testing::{IntegrationTest, perform_enqueued_jobs};
use serde::{Deserialize, Serialize};

#[nails::model]
#[derive(Debug, Clone, Default)]
pub struct Book {
    pub id: i64,
    pub title: String,
    pub pages: i64,
}

impl Validations for Book {
    fn validate(&self, errors: &mut Errors) {
        errors.validates_presence_of("title", &self.title);
        errors.validates_length_of("title", &self.title, Some(3), None);
        errors.validates_numericality_of("pages", &self.pages, Numericality { greater_than: Some(0.0), ..Default::default() });
    }
}

fn create_books(m: &mut Schema) {
    m.create_table("books", |t| {
        t.string("title").not_null();
        t.integer("pages").not_null();
    });
}

static OBSERVED_JOB_LOCALE: Mutex<Option<(String, String)>> = Mutex::new(None);
static OBSERVED_ERROR_LOCALES: Mutex<Vec<(&'static str, String, String, String)>> = Mutex::new(Vec::new());

#[derive(Serialize, Deserialize)]
struct RecordLocaleJob {
    key: String,
}

impl Job for RecordLocaleJob {
    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        let mut guard = OBSERVED_JOB_LOCALE.lock().unwrap();
        *guard = Some((ctx.locale.clone(), i18n::t(&self.key)));
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct FailingLocaleJob {
    key: String,
}

impl Job for FailingLocaleJob {
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        Err(Error::Other("boom".into()))
    }

    fn on_error(&self, ctx: &JobCtx, _error: &Error) -> OnError {
        OBSERVED_ERROR_LOCALES.lock().unwrap().push(("on_error", ctx.locale.clone(), i18n::locale(), i18n::t(&self.key)));
        OnError::Discard
    }

    fn after_discard(&self, ctx: &JobCtx, _error: &Error) {
        OBSERVED_ERROR_LOCALES.lock().unwrap().push(("after_discard", ctx.locale.clone(), i18n::locale(), i18n::t(&self.key)));
    }
}

#[derive(Debug, Default)]
struct LegacyCode;

impl nails::params::FromParam for LegacyCode {
    const INVALID: &'static str = "must be a valid code";

    fn from_param(value: &str) -> Option<Self> {
        value.starts_with("CODE-").then_some(Self)
    }
}

#[derive(Debug, Default)]
struct LocalizedCode;

impl nails::params::FromParam for LocalizedCode {
    const INVALID_KEY: Option<&'static str> = Some("invalid_code");

    fn from_param(value: &str) -> Option<Self> {
        value.starts_with("CODE-").then_some(Self)
    }
}

struct BooksController;

impl Controller for BooksController {
    fn before_action(c: &mut Ctx) -> Result<Option<Response>> {
        let requested = c.params().get("locale").map(ToString::to_string).or_else(|| c.request.preferred_locale());
        if let Some(loc) = requested.filter(|l| i18n::locale_available(l)) {
            c.set_locale(loc)?;
        }
        Ok(None)
    }

    fn default_url_options(_c: &Ctx) -> BTreeMap<String, String> {
        BTreeMap::from([("locale".into(), i18n::locale())])
    }

    fn index(c: &mut Ctx) -> Result<Response> {
        let published: nails::Date = "2026-03-15".parse().unwrap();
        let book = Book::default();
        c.render(context! {
            book,
            user_input => "<script>alert(1)</script>",
            published => published.to_string(),
            count => 2,
        })
    }

    fn create(c: &mut Ctx) -> Result<Response> {
        c.flash("notice", c.t(".success"));
        c.flash("shared", c.t(".shared"));
        c.redirect_to(c.path("books"))
    }
}

struct ScopedBooksController;

impl Controller for ScopedBooksController {
    fn before_action(c: &mut Ctx) -> Result<Option<Response>> {
        if let Some(loc) = c.params().get("locale").map(ToString::to_string)
            && i18n::locale_available(&loc)
        {
            c.set_locale(loc)?;
        }
        Ok(None)
    }

    fn default_url_options(_c: &Ctx) -> BTreeMap<String, String> {
        BTreeMap::from([("locale".into(), i18n::locale())])
    }

    fn index(c: &mut Ctx) -> Result<Response> {
        c.render_plain(200, format!("{}|{}", c.path("scoped_books"), i18n::t("hello")))
    }
}

fn draw_routes(r: &mut Routes) {
    r.resources::<BooksController>("books");
    r.scope("/:locale", |r| {
        r.controller::<ScopedBooksController>(|r| {
            r.get("/scoped_books", ScopedBooksController::index).as_("scoped_books");
        });
    });
}

fn application() -> nails::Application {
    nails::Application::new("i18n_test")
        .i18n(|cfg| {
            cfg.default_locale("en").available_locales(["en", "es", "pt-BR", "pt"]).fallbacks(Fallbacks::DefaultLocale);
        })
        .routes(draw_routes)
        .jobs(|j| {
            j.register::<RecordLocaleJob>();
            j.register::<FailingLocaleJob>();
        })
        .migrations(vec![Migration::new("1", "CreateBooks", create_books)])
}

// Rails: I18n guide — config/locales, views, controllers, models, mailers, jobs
// https://guides.rubyonrails.org/v8.1/i18n.html
#[test]
fn full_i18n_vertical_slice() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();

    // 1. Locale YAML files under config/locales/
    let locales_dir = root.join("config/locales");
    std::fs::create_dir_all(&locales_dir).unwrap();
    std::fs::write(
        locales_dir.join("en.yml"),
        r#"
en:
  hello: "Hello world"
  welcome_html: "<b>Welcome %{username}!</b>"
  inbox:
    zero: "no messages"
    one: "one message"
    other: "%{count} messages"
  books:
    shared: "Shared book notice"
    index:
      title: "All Books"
    book:
      byline: "Written by %{author}"
    create:
      success: "Book created!"
  book_mailer:
    welcome:
      subject: "Welcome to Books, %{user}!"
  activerecord:
    models:
      book:
        one: "Novel"
        other: "Novels"
    attributes:
      book:
        title: "Book Title"
      book/author:
        email: "Author Email"
    errors:
      models:
        book:
          attributes:
            title:
              blank: "must be provided for every %{model}"
        order:
          attributes:
            quantity:
              greater_than:
                one: "must be greater than %{count} item"
                other: "must be greater than %{count} items"
  errors:
    messages:
      invalid_code: "is not a recognized code"
"#,
    )
    .unwrap();
    std::fs::write(
        locales_dir.join("es.yml"),
        r#"
es:
  hello: "¡Hola mundo!"
  welcome_html: "<b>¡Bienvenido %{username}!</b>"
  inbox:
    zero: "sin mensajes"
    one: "un mensaje"
    other: "%{count} mensajes"
  books:
    shared: "Aviso compartido"
    index:
      title: "Todos los libros"
    book:
      byline: "Escrito por %{author}"
    create:
      success: "¡Libro creado!"
  book_mailer:
    welcome:
      subject: "¡Bienvenido a Libros, %{user}!"
  date:
    formats:
      long: "%d de %B de %Y"
    month_names: [~, enero, febrero, marzo, abril, mayo, junio, julio, agosto, septiembre, octubre, noviembre, diciembre]
  errors:
    format: "%{attribute}: %{message}"
    messages:
      blank: "no puede estar en blanco"
      invalid_code: "no es un código válido"
      not_a_number: "no es un número"
      too_short:
        one: "es demasiado corto (mínimo 1 carácter)"
        other: "es demasiado corto (mínimo %{count} caracteres)"
      greater_than: "debe ser mayor que %{count}"
  activerecord:
    models:
      book: "Libro"
    attributes:
      book:
        title: "Título"
        pages: "Páginas"
    errors:
      messages:
        record_invalid: "Validación fallida: %{errors}"
  helpers:
    select:
      prompt: "Por favor seleccione"
    submit:
      create: "Crear %{model}"
"#,
    )
    .unwrap();
    std::fs::write(
        locales_dir.join("pt.yml"),
        r#"
pt:
  hello: "Olá mundo"
"#,
    )
    .unwrap();

    // 2. Views + partial + localized Spanish view + mailer templates
    let views = root.join("app/views");
    std::fs::create_dir_all(views.join("books")).unwrap();
    std::fs::create_dir_all(views.join("book_mailer")).unwrap();
    std::fs::write(views.join("books/_book.html.jinja"), "<p class=\"partial\">{{ t('.byline', author='Ada') }}</p>").unwrap();
    std::fs::write(
        views.join("books/index.html.jinja"),
        concat!(
            "<h1>{{ t('.title') }}</h1>",
            "<div class=\"html\">{{ t('welcome_html', username=user_input) }}</div>",
            "<div class=\"html_default\">{{ t('missing_html', default=user_input) }}</div>",
            "<div class=\"count\">{{ t('inbox', count=count) }}</div>",
            "<div class=\"date\">{{ l(published, format='long') }}</div>",
            "<div class=\"missing\">{{ t('not.there') }}</div>",
            "<div class=\"switch\">{{ books_path(locale='es') }}</div>",
            "<div class=\"cur\">{{ books_path() }}</div>",
            "{% include 'books/_book.html.jinja' %}",
            "{{ form_with(model=book, scope='book') }}{{ label('title') }}{{ select('title', ['10'], prompt=true) }}{{ submit() }}{{ end_form() }}",
        ),
    )
    .unwrap();
    std::fs::write(
        views.join("books/index.es.html.jinja"),
        concat!(
            "<h1>{{ t('.title') }} (ES template)</h1>",
            "<div class=\"html\">{{ t('welcome_html', username=user_input) }}</div>",
            "<div class=\"html_default\">{{ t('missing_html', default=user_input) }}</div>",
            "<div class=\"date\">{{ l(published, format='long') }}</div>",
            "<div class=\"cur\">{{ books_path() }}</div>",
            "<div class=\"switch\">{{ books_path(locale='en') }}</div>",
            "<div class=\"flash\">{{ flash.notice }}|{{ flash.shared }}</div>",
            "{% include 'books/_book.html.jinja' %}",
            "{{ form_with(model=book, scope='book') }}{{ label('title') }}{{ select('title', ['10'], prompt=true) }}{{ submit() }}{{ end_form() }}",
        ),
    )
    .unwrap();
    std::fs::write(views.join("book_mailer/welcome.html.jinja"), "<p>EN: {{ t('hello') }}</p>").unwrap();
    std::fs::write(views.join("book_mailer/welcome.es.html.jinja"), "<p>ES: {{ t('hello') }}</p>").unwrap();

    // Minimal config/database.yml for boot_for_test
    std::fs::create_dir_all(root.join("config")).unwrap();
    std::fs::write(root.join("config/database.yml"), "test:\n  adapter: sqlite3\n  database: storage/test.sqlite3\n").unwrap();
    std::env::set_current_dir(&root).unwrap();

    let mut t = IntegrationTest::new(application);

    // --- Direct API + Fallbacks + available_locales enforcement ---
    assert_eq!(i18n::t("hello"), "Hello world");
    assert_eq!(i18n::translate("hello").try_resolve().unwrap(), "Hello world");
    assert!(matches!(i18n::translate("no.such.key").try_resolve(), Err(Error::I18n(I18nError::MissingTranslation { .. }))));
    assert!(matches!(i18n::set_locale("zz"), Err(Error::I18n(I18nError::InvalidLocale { .. }))));
    // pt-BR falls back to pt for `hello`, and to default_locale `en` for keys missing in pt.
    assert_eq!(i18n::translate("hello").locale("pt-BR").resolve(), "Olá mundo");
    assert_eq!(i18n::translate("books.index.title").locale("pt-BR").resolve(), "All Books");

    // --- Views, lazy lookup (page & partial), HTML-safe escaping, missing span, forms, default_url_options ---
    t.get("/books");
    t.assert_response("success");
    let body = t.body();
    assert!(body.contains("<h1>All Books</h1>"), "{body}");
    assert!(body.contains("<b>Welcome &lt;script&gt;alert(1)&lt;/script&gt;!</b>"), "{body}");
    assert!(body.contains("<div class=\"html_default\">&lt;script&gt;alert(1)&lt;/script&gt;</div>"), "{body}");
    assert!(body.contains("<div class=\"count\">2 messages</div>"), "{body}");
    assert!(body.contains("<div class=\"date\">March 15, 2026</div>"), "{body}");
    assert!(body.contains("<span class=\"translation_missing\" title=\"translation missing: en.not.there\">There</span>"), "{body}");
    assert!(body.contains("<div class=\"cur\">/books?locale=en</div>"), "{body}");
    assert!(body.contains("<div class=\"switch\">/books?locale=es</div>"), "{body}");
    assert!(body.contains("<p class=\"partial\">Written by Ada</p>"), "{body}");
    assert!(body.contains("<label for=\"book_title\">Book Title</label>"), "{body}");
    assert!(body.contains("<option value=\"\">Please select</option>"), "{body}");
    assert!(body.contains("value=\"Create Novel\""), "{body}");

    // --- Spanish request via ?locale=es: localized view template, localized forms, no leak afterwards ---
    t.get("/books?locale=es");
    t.assert_response("success");
    let es_body = t.body();
    assert!(es_body.contains("<h1>Todos los libros (ES template)</h1>"), "{es_body}");
    assert!(es_body.contains("<b>¡Bienvenido &lt;script&gt;alert(1)&lt;/script&gt;!</b>"), "{es_body}");
    assert!(es_body.contains("<div class=\"date\">15 de marzo de 2026</div>"), "{es_body}");
    assert!(es_body.contains("<div class=\"cur\">/books?locale=es</div>"), "{es_body}");
    assert!(es_body.contains("<div class=\"switch\">/books?locale=en</div>"), "{es_body}");
    assert!(es_body.contains("<p class=\"partial\">Escrito por Ada</p>"), "{es_body}");
    assert!(es_body.contains("<label for=\"book_title\">Título</label>"), "{es_body}");
    assert!(es_body.contains("<option value=\"\">Por favor seleccione</option>"), "{es_body}");
    assert!(es_body.contains("value=\"Crear Libro\""), "{es_body}");

    // Thread locale MUST NOT leak after the Spanish request!
    assert_eq!(i18n::locale(), "en");
    t.get("/books");
    assert!(t.body().contains("<h1>All Books</h1>"));

    // --- Accept-Language negotiation ---
    t.get_with_headers("/books", &[("Accept-Language", "de;q=0.9, es-MX;q=0.8, en;q=0.5")]);
    t.assert_response("success");
    assert!(t.body().contains("<h1>Todos los libros (ES template)</h1>"));

    // --- Controller lazy lookup (`.success` -> `books.create.success`, `.shared` -> `books.shared`) ---
    t.post("/books?locale=es", &[]);
    t.assert_redirected_to("/books?locale=es");
    t.follow_redirect();
    t.assert_response("success");
    assert!(t.body().contains("<div class=\"flash\">¡Libro creado!|Aviso compartido</div>"), "{}", t.body());

    // --- Path-scoped `/:locale` route with `default_url_options` ---
    t.get("/es/scoped_books");
    t.assert_response("success");
    assert_eq!(t.body(), "/es/scoped_books|¡Hola mundo!");

    // --- ActiveModel / ActiveRecord translations & 5-level validation lookup ---
    assert_eq!(Book::human_model_name(), "Novel");
    assert_eq!(Book::human_model_name_count(2), "Novels");
    assert_eq!(Book::human_attribute_name("title"), "Book Title");
    assert_eq!(Book::human_attribute_name("author.email"), "Author Email");

    let mut invalid = Book::default();
    let err = invalid.save().unwrap_err();
    assert_eq!(
        err.to_string(),
        "Validation failed: Book Title must be provided for every Novel, Book Title is too short (minimum is 3 characters), Pages must be greater than 0"
    );

    i18n::with_locale("es", || {
        let err_es = invalid.save().unwrap_err();
        assert_eq!(
            err_es.to_string(),
            "Validación fallida: Título: no puede estar en blanco, Título: es demasiado corto (mínimo 3 caracteres), Páginas: debe ser mayor que 0"
        );
    })
    .unwrap();
    assert_eq!(i18n::locale(), "en");

    // --- Action Mailer: default_i18n_subject & localized templates ---
    let en_mail = Mail::new("book_mailer/welcome").to("ada@example.com").default_i18n_subject(&[("user", "Ada")]).render().unwrap();
    assert_eq!(en_mail.subject, "Welcome to Books, Ada!");
    assert_eq!(en_mail.html.as_deref(), Some("<p>EN: Hello world</p>"));

    let es_mail =
        i18n::with_locale("es", || Mail::new("book_mailer/welcome").to("ada@example.com").default_i18n_subject(&[("user", "Ada")]).render()).unwrap().unwrap();
    assert_eq!(es_mail.subject, "¡Bienvenido a Libros, Ada!");
    assert_eq!(es_mail.html.as_deref(), Some("<p>ES: ¡Hola mundo!</p>"));

    // --- Active Job: locale captured at enqueue and restored during perform ---
    i18n::with_locale("es", || RecordLocaleJob { key: "hello".into() }.perform_later()).unwrap().unwrap();
    assert_eq!(i18n::locale(), "en");
    assert_eq!(perform_enqueued_jobs(), 1);
    assert_eq!(OBSERVED_JOB_LOCALE.lock().unwrap().as_ref(), Some(&("es".to_string(), "¡Hola mundo!".to_string())));
    assert_eq!(i18n::locale(), "en");

    // --- Active Job: locale stays set through on_error and after_discard ---
    OBSERVED_ERROR_LOCALES.lock().unwrap().clear();
    i18n::with_locale("es", || FailingLocaleJob { key: "hello".into() }.perform_later()).unwrap().unwrap();
    assert_eq!(i18n::locale(), "en");
    assert_eq!(perform_enqueued_jobs(), 1);
    assert_eq!(
        *OBSERVED_ERROR_LOCALES.lock().unwrap(),
        vec![
            ("on_error", "es".to_string(), "es".to_string(), "¡Hola mundo!".to_string()),
            ("after_discard", "es".to_string(), "es".to_string(), "¡Hola mundo!".to_string()),
        ]
    );
    assert_eq!(i18n::locale(), "en");

    // --- Numericality keeps numeric `count` for pluralized error translations ---
    let mut order_errors_one = Errors::for_model("order");
    order_errors_one.validates_numericality_of("quantity", &0i64, Numericality { greater_than: Some(1.0), ..Default::default() });
    assert_eq!(order_errors_one.on("quantity"), vec!["must be greater than 1 item"]);

    let mut order_errors_other = Errors::for_model("order");
    order_errors_other.validates_numericality_of("quantity", &0i64, Numericality { greater_than: Some(2.0), ..Default::default() });
    assert_eq!(order_errors_other.on("quantity"), vec!["must be greater than 2 items"]);

    // --- FromParam::INVALID preserved when custom type does not opt into INVALID_KEY ---
    let mut raw = nails::record::RawAttributes::default();
    let mut code = LegacyCode;
    let mut opt_code: Option<LegacyCode> = None;
    let mut localized_code = LocalizedCode;
    let mut num = 0i64;
    raw.cast(&mut code, "code", "bad");
    raw.cast(&mut opt_code, "opt_code", "bad");
    raw.cast(&mut localized_code, "localized_code", "bad");
    raw.cast(&mut num, "num", "not-a-num");
    let mut cast_errors = Errors::default();
    raw.validate(&mut cast_errors);
    assert_eq!(cast_errors.on("code"), vec!["must be a valid code"]);
    assert_eq!(cast_errors.on("opt_code"), vec!["must be a valid code"]);
    assert_eq!(cast_errors.on("localized_code"), vec!["is not a recognized code"]);
    assert_eq!(cast_errors.on("num"), vec!["is not a number"]);
    i18n::with_locale("es", || {
        let mut es_errors = Errors::default();
        raw.validate(&mut es_errors);
        assert_eq!(es_errors.on("code"), vec!["must be a valid code"]);
        assert_eq!(es_errors.on("localized_code"), vec!["no es un código válido"]);
        assert_eq!(es_errors.on("num"), vec!["no es un número"]);
    })
    .unwrap();
}
