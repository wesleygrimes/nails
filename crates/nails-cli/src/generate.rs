//! `nails generate scaffold|model|migration|controller|authentication|...`

use std::path::Path;

use crate::templates::scaffold as t;
use crate::{append_line, create_file};

const USAGE: &str = "Usage: nails generate GENERATOR [args]

Generators:
  scaffold   NAME [field:type ...]   Model, migration, controller, views and routes
  model      NAME [field:type ...]   Model and migration
  migration  NAME [field:type ...]   Migration (CreateXs, AddXToYs, RemoveXFromYs)
  controller NAME [action ...]       Controller, views and GET routes
  job        NAME [--queue QUEUE]    Background job (perform_later)
  channel    NAME [action ...]       Action Cable channel and test
  mailer     NAME [action ...]       Mailer with HTML and text views
  mailbox    NAME                    Action Mailbox handler and test
  action_mailbox:install             Install Action Mailbox routing and inbound emails migration
  script     NAME                    One-off script in script/ (nails runner script/NAME.rs)
  system_test NAME                   Browser test in test/system (nails test:system)
  authentication                     User and Session models, sign-in, sign-out and password resets

Field types: string text integer float decimal decimal{10,2} boolean date datetime references";

pub fn run(root: &Path, args: &[String]) -> Result<(), String> {
    if args.first().is_some_and(|kind| kind == "authentication") {
        return authentication(root);
    }
    if args.first().is_some_and(|kind| kind == "action_mailbox:install") {
        return action_mailbox_install(root);
    }
    let (Some(kind), Some(name)) = (args.first(), args.get(1)) else {
        return Err(USAGE.into());
    };
    let rest = &args[2..];
    match kind.as_str() {
        "scaffold" => scaffold(root, name, rest),
        "model" => model(root, name, rest),
        "migration" => migration(root, name, rest),
        "controller" => controller(root, name, rest),
        "job" => job(root, name, rest),
        "channel" => channel(root, name, rest),
        "mailer" => mailer(root, name, rest),
        "mailbox" => mailbox(root, name),
        "script" => crate::runner::generate_script(root, name),
        "system_test" => system_test(root, name),
        other => Err(format!("Could not find generator '{other}'.\n\n{USAGE}")),
    }
}

/// Every inflection of a model name a template needs.
struct Names {
    class: String,
    singular: String,
    plural: String,
    plural_class: String,
    human: String,
    human_plural: String,
}

impl Names {
    fn new(name: &str) -> Self {
        let singular = cruet::to_singular(&cruet::to_snake_case(name));
        let plural = cruet::to_plural(&singular);
        Self {
            class: cruet::to_pascal_case(&singular),
            plural_class: cruet::to_pascal_case(&plural),
            human: cruet::to_sentence_case(&singular),
            human_plural: cruet::to_sentence_case(&plural),
            singular,
            plural,
        }
    }

    fn fill(&self, template: &str) -> String {
        template
            .replace("__PLURAL_CLASS__", &self.plural_class)
            .replace("__CLASS__", &self.class)
            .replace("__HUMAN_PLURAL_LOWER__", &self.human_plural.to_lowercase())
            .replace("__HUMAN_PLURAL__", &self.human_plural)
            .replace("__HUMAN_LOWER__", &self.human.to_lowercase())
            .replace("__HUMAN__", &self.human)
            .replace("__PLURAL__", &self.plural)
            .replace("__SINGULAR__", &self.singular)
    }
}

struct Field {
    name: String,
    kind: String,
    /// `.precision(10).scale(2)` from `decimal{10,2}`.
    modifiers: String,
}

impl Field {
    /// `commentable:references{polymorphic}` becomes two fields: the
    /// reference (`commentable_id`) and its `commentable_type`.
    fn parse(args: &[String]) -> Result<Vec<Field>, String> {
        let mut fields = vec![];
        for a in args {
            let mut parts = a.split(':');
            let name = cruet::to_snake_case(parts.next().unwrap_or_default());
            let mut kind = parts.next().unwrap_or("string").to_string();
            if matches!(kind.as_str(), "references{polymorphic}" | "belongs_to{polymorphic}") {
                fields.push(Field { name: name.clone(), kind: "polymorphic".into(), modifiers: String::new() });
                fields.push(Field { name: format!("{name}_type"), kind: "polymorphic_type".into(), modifiers: String::new() });
                continue;
            }
            let mut modifiers = String::new();
            // Like Rails, `decimal{10-2}` and `decimal{10.2}` too, since the shell expands `{10,2}` unless quoted.
            if let Some(options) = kind.strip_prefix("decimal{").and_then(|o| o.strip_suffix('}')) {
                let Some((precision, scale)) = options.split_once([',', '.', '-']).and_then(|(p, s)| Some((p.parse::<u32>().ok()?, s.parse::<u32>().ok()?)))
                else {
                    return Err(format!("Could not generate field '{name}': expected decimal{{precision,scale}}, got '{kind}'."));
                };
                modifiers = format!(".precision({precision}).scale({scale})");
                kind = "decimal".into();
            }
            let known = ["string", "text", "integer", "float", "decimal", "boolean", "date", "datetime", "timestamp", "references", "belongs_to"];
            if !known.contains(&kind.as_str()) {
                return Err(format!("Could not generate field '{name}' with unknown type '{kind}'."));
            }
            fields.push(Field { name, kind, modifiers });
        }
        Ok(fields)
    }

    fn is_reference(&self) -> bool {
        matches!(self.kind.as_str(), "references" | "belongs_to" | "polymorphic")
    }

    /// The `#[belongs_to(...)]` line for the model struct, if any.
    fn belongs_to_attribute(&self) -> String {
        match self.kind.as_str() {
            "polymorphic" => "    #[belongs_to(polymorphic)]\n".into(),
            _ if self.is_reference() => format!("    #[belongs_to({})]\n", cruet::to_pascal_case(&self.name)),
            _ => String::new(),
        }
    }

    /// The type for `add_column` / `remove_column`.
    fn column_kind(&self) -> &str {
        match self.kind.as_str() {
            "polymorphic" => "integer",
            "polymorphic_type" => "string",
            k => k,
        }
    }

    fn column(&self) -> String {
        if self.is_reference() { format!("{}_id", self.name) } else { self.name.clone() }
    }

    fn rust_type(&self) -> &'static str {
        match self.kind.as_str() {
            "integer" | "references" | "belongs_to" | "polymorphic" => "i64",
            "float" => "f64",
            "decimal" => "Decimal",
            "boolean" => "bool",
            "date" => "Option<Date>",
            "datetime" | "timestamp" => "Option<DateTime>",
            _ => "String",
        }
    }

    fn migration_line(&self) -> String {
        match self.kind.as_str() {
            "references" | "belongs_to" => format!("        t.references({:?});\n", self.name),
            "polymorphic" => format!("        t.references_polymorphic({:?});\n", self.name),
            "polymorphic_type" => String::new(),
            "timestamp" => format!("        t.datetime({:?});\n", self.name),
            k => format!("        t.{k}({:?}){};\n", self.name, self.modifiers),
        }
    }

    /// A sample value for `test/fixtures/*.yml`, like Rails' `MyString`.
    fn fixture_line(&self) -> String {
        let value = match self.kind.as_str() {
            "references" | "belongs_to" | "polymorphic" => "one".to_string(),
            "polymorphic_type" => cruet::to_pascal_case(self.name.trim_end_matches("_type")),
            "text" => "MyText".into(),
            "integer" => "1".into(),
            "float" | "decimal" => "9.99".into(),
            "boolean" => "false".into(),
            "date" => jiff::Timestamp::now().strftime("%Y-%m-%d").to_string(),
            // Whole minutes, so system tests can enter it in a datetime-local input.
            "datetime" | "timestamp" => jiff::Timestamp::now().strftime("%Y-%m-%d %H:%M:00").to_string(),
            _ => "MyString".into(),
        };
        format!("  {}: {value}\n", self.name)
    }

    /// The field as a form param value in generated controller tests.
    fn test_param(&self, record: &str) -> String {
        let field = format!("{record}.{}", self.column());
        match self.rust_type() {
            "String" => format!("{field}.clone()"),
            t if t.starts_with("Option") => format!("{field}.map(|v| v.to_string()).unwrap_or_default()"),
            _ => format!("{field}.to_string()"),
        }
    }

    /// Filling in the field's form input from `record` in a generated system
    /// test, like Rails' `fill_in "Title", with: @post.title`.
    fn system_test_step(&self, record: &str) -> String {
        let label = cruet::to_sentence_case(&self.name);
        if self.kind == "boolean" {
            return format!("    if {record}.{} {{\n        t.check({label:?});\n    }}\n", self.column());
        }
        let value = match self.kind.as_str() {
            "datetime" | "timestamp" => format!("{record}.{}.map(|v| v.strftime(\"%Y-%m-%dT%H:%M\").to_string()).unwrap_or_default()", self.column()),
            _ => self.test_param(record),
        };
        let value = value.strip_suffix(".clone()").unwrap_or(&value);
        format!("    t.fill_in({label:?}, &{value});\n")
    }

    fn form_helper(&self) -> &'static str {
        match self.kind.as_str() {
            "text" => "text_area",
            "integer" => "number_field",
            "boolean" => "check_box",
            "date" => "date_field",
            "datetime" | "timestamp" => "datetime_field",
            _ => "text_field",
        }
    }
}

fn timestamp(root: &Path) -> String {
    let mut ts: u64 = jiff::Timestamp::now().strftime("%Y%m%d%H%M%S").to_string().parse().unwrap();
    // Two migrations generated in the same second still get distinct versions.
    let taken = |v: u64| {
        std::fs::read_dir(root.join("db/migrate")).into_iter().flatten().flatten().any(|e| e.file_name().to_string_lossy().starts_with(&v.to_string()))
    };
    while taken(ts) {
        ts += 1;
    }
    ts.to_string()
}

/// Rewrites `db/migrate/mod.rs` from the migration files on disk.
fn regenerate_migrations_mod(root: &Path) -> Result<(), String> {
    let mut files: Vec<String> = std::fs::read_dir(root.join("db/migrate"))
        .map_err(|e| e.to_string())?
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|f| f.ends_with(".rs") && f != "mod.rs" && f.as_bytes().first().is_some_and(u8::is_ascii_digit))
        .collect();
    files.sort();
    let mut mods = String::new();
    let mut list = String::new();
    for f in &files {
        let stem = f.trim_end_matches(".rs");
        let (version, name) = stem.split_once('_').unwrap_or((stem, stem));
        mods.push_str(&format!("#[path = \"{f}\"]\nmod m{stem};\n"));
        list.push_str(&format!("        Migration::new(\"{version}\", \"{}\", m{stem}::change),\n", cruet::to_pascal_case(name)));
    }
    let body = format!(
        "// This file is regenerated by `nails generate`. It lists every migration in\n// db/migrate in version order.\nuse nails::Migration;\n\n{mods}\npub fn all() -> Vec<Migration> {{\n    vec![\n{list}    ]\n}}\n"
    );
    std::fs::write(root.join("db/migrate/mod.rs"), body).map_err(|e| e.to_string())
}

fn write_migration(root: &Path, file_name: &str, body: &str) -> Result<(), String> {
    let rel = format!("db/migrate/{}_{file_name}.rs", timestamp(root));
    create_file(root, &rel, &t::MIGRATION.replace("__BODY__", body))?;
    regenerate_migrations_mod(root)
}

fn add_route(root: &Path, line: &str) -> Result<(), String> {
    let path = root.join("config/routes.rs");
    let routes = std::fs::read_to_string(&path).map_err(|e| e.to_string())?;
    if routes.contains(line.trim()) {
        return Ok(());
    }
    let anchor = "pub fn draw(r: &mut Routes) {";
    let at = routes.find(anchor).ok_or("config/routes.rs has no `pub fn draw(r: &mut Routes) {`")? + anchor.len();
    let updated = format!("{}\n{line}{}", &routes[..at], &routes[at..]);
    std::fs::write(&path, updated).map_err(|e| e.to_string())?;
    println!("       \x1b[1;32mroute\x1b[0m  {}", line.trim());
    Ok(())
}

/// The file holding the `nails::Application` builder chain.
fn application_file(root: &Path) -> std::path::PathBuf {
    let lib = root.join("src/lib.rs");
    if lib.exists() { lib } else { root.join("src/main.rs") }
}

/// API apps (`nails new --api`) call `.api_only()` on the application.
fn is_api(root: &Path) -> bool {
    std::fs::read_to_string(application_file(root)).is_ok_and(|m| m.contains(".api_only()"))
}

/// Makes sure the app has a test suite. Apps from before Nails had tests keep
/// everything in src/main.rs; split that into src/lib.rs so tests can link it.
fn ensure_test_setup(root: &Path) -> Result<(), String> {
    let app = crate::package_name(root)?;
    let fill = |s: &str| s.replace("__APP__", &app);
    if !root.join("src/lib.rs").exists() {
        let main = std::fs::read_to_string(root.join("src/main.rs")).map_err(|e| e.to_string())?;
        let (Some(start), Some(end)) = (main.find("nails::Application::new("), main.find(".run();")) else {
            return Err("src/main.rs doesn't look like a generated Nails main; move the app into src/lib.rs with `pub fn application()` to add tests".into());
        };
        let mods: String = main
            .lines()
            .filter(|l| l.starts_with("#[path") || l.starts_with("mod "))
            .map(|l| if l.starts_with("mod ") { format!("pub {l}\n") } else { format!("{l}\n") })
            .collect();
        let chain = main[start..end].trim_end();
        let lib = format!(
            "// The app's code, compiled as a library so the binary and the tests share it.\n\n{mods}\npub fn application() -> nails::Application {{\n    {chain}\n}}\n"
        );
        std::fs::write(root.join("src/lib.rs"), lib).map_err(|e| e.to_string())?;
        std::fs::write(root.join("src/main.rs"), fill(crate::templates::app::MAIN_RS)).map_err(|e| e.to_string())?;
        println!("     \x1b[1;33mconvert\x1b[0m  src/main.rs -> src/lib.rs + src/main.rs");
    }
    let cargo_path = root.join("Cargo.toml");
    let cargo = std::fs::read_to_string(&cargo_path).map_err(|e| e.to_string())?;
    if !cargo.contains("[[test]]") {
        let block = "# `nails test` runs the suite in test/, like Rails' test directory.\n[[test]]\nname = \"test\"\npath = \"test/main.rs\"\n\n";
        let updated = match cargo.find("# Keeps this app out") {
            Some(i) => format!("{}{block}{}", &cargo[..i], &cargo[i..]),
            None => format!("{cargo}\n{block}"),
        };
        std::fs::write(&cargo_path, updated).map_err(|e| e.to_string())?;
    }
    use crate::templates::app as a;
    for (rel, contents) in [
        ("test/main.rs", a::TEST_MAIN),
        ("test/test_helper.rs", a::TEST_HELPER),
        ("test/models/mod.rs", a::TEST_MODELS_MOD),
        ("test/controllers/mod.rs", a::TEST_CONTROLLERS_MOD),
        ("test/jobs/mod.rs", a::TEST_JOBS_MOD),
    ] {
        if !root.join(rel).exists() {
            create_file(root, rel, &fill(contents))?;
        }
    }
    Ok(())
}

fn model(root: &Path, name: &str, args: &[String]) -> Result<(), String> {
    let n = Names::new(name);
    let fields = Field::parse(args)?;
    println!("      \x1b[1;32minvoke\x1b[0m  active_record");
    let mut body = format!("    m.create_table({:?}, |t| {{\n", n.plural);
    for f in &fields {
        body.push_str(&f.migration_line());
    }
    body.push_str("        t.timestamps();\n    });\n");
    write_migration(root, &format!("create_{}", n.plural), &body)?;

    ensure_test_setup(root)?;
    println!("      \x1b[1;32minvoke\x1b[0m  test_unit");
    create_file(root, &format!("test/models/{}_test.rs", n.singular), t::MODEL_TEST)?;
    append_line(root, "test/models/mod.rs", &format!("mod {}_test;", n.singular))?;
    let fixture_fields: String = fields.iter().map(Field::fixture_line).collect();
    let fixture_fields = if fixture_fields.is_empty() { "  # column: value\n".to_string() } else { fixture_fields };
    create_file(root, &format!("test/fixtures/{}.yml", n.plural), &format!("{}\n", n.fill(t::FIXTURE).replace("__FIELDS__", &fixture_fields).trim_end()))?;

    let struct_fields: String = fields.iter().map(|f| format!("{}    pub {}: {},\n", f.belongs_to_attribute(), f.column(), f.rust_type())).collect();
    create_file(root, &format!("app/models/{}.rs", n.singular), &n.fill(t::MODEL).replace("__FIELDS__", &struct_fields))?;
    append_line(root, "app/models/mod.rs", &format!("pub mod {};", n.singular))?;
    append_line(root, "app/models/mod.rs", &format!("pub use {}::{};", n.singular, n.class))
}

fn scaffold(root: &Path, name: &str, args: &[String]) -> Result<(), String> {
    let n = Names::new(name);
    let fields = Field::parse(args)?;
    model(root, name, args)?;

    println!("      \x1b[1;32minvoke\x1b[0m  resource_route");
    if is_api(root) {
        // API apps have no new/edit forms, like `resources` under config.api_only.
        add_route(
            root,
            &format!("    r.resources_only::<{}Controller>({:?}, &[\"index\", \"show\", \"create\", \"update\", \"destroy\"]);", n.plural_class, n.plural),
        )?;
    } else {
        add_route(root, &format!("    r.resources::<{}Controller>({:?});", n.plural_class, n.plural))?;
    }

    println!("      \x1b[1;32minvoke\x1b[0m  scaffold_controller");
    let api = is_api(root);
    let permit = fields.iter().map(|f| format!("{:?}", f.column())).collect::<Vec<_>>().join(", ");
    let controller_file = format!("{}_controller", n.plural);
    let template = if api { t::API_CONTROLLER } else { t::CONTROLLER };
    create_file(root, &format!("app/controllers/{controller_file}.rs"), &n.fill(template).replace("__PERMIT__", &permit))?;
    append_line(root, "app/controllers/mod.rs", &format!("pub mod {controller_file};"))?;
    append_line(root, "app/controllers/mod.rs", &format!("pub use {controller_file}::{}Controller;", n.plural_class))?;

    let params = fields.iter().map(|f| format!("(\"{}[{}]\", {})", n.singular, f.column(), f.test_param(&n.singular))).collect::<Vec<_>>().join(", ");
    let json = fields.iter().map(|f| format!("\"{}\": {}.{}", f.column(), n.singular, f.column())).collect::<Vec<_>>().join(", ");
    let test = if api { t::API_CONTROLLER_TEST } else { t::CONTROLLER_TEST };
    create_file(root, &format!("test/controllers/{controller_file}_test.rs"), &n.fill(test).replace("__PARAMS__", &params).replace("__JSON__", &json))?;
    append_line(root, "test/controllers/mod.rs", &format!("mod {controller_file}_test;"))?;

    if api {
        return Ok(());
    }

    let attributes: String = fields
        .iter()
        .map(|f| {
            // Optional dates render blank instead of `none`.
            let value = format!("{}.{}", n.singular, f.column());
            let shown = match f.rust_type() {
                "bool" => format!("\"true\" if {value} else \"false\""),
                t if t.starts_with("Option") => format!("{value} or \"\""),
                _ => value,
            };
            format!("  <div>\n    <strong>{}:</strong>\n    {{{{ {shown} }}}}\n  </div>\n\n", cruet::to_sentence_case(&f.name))
        })
        .collect();
    let form_fields: String = fields
        .iter()
        .map(|f| {
            format!(
                "  <div>\n    {{{{ label({:?}, style=\"display: block\") }}}}\n    {{{{ {}({:?}) }}}}\n  </div>\n\n",
                f.column(),
                f.form_helper(),
                f.column()
            )
        })
        .collect();

    let views = format!("app/views/{}", n.plural);
    create_file(root, &format!("{views}/index.html.jinja"), &n.fill(t::INDEX))?;
    create_file(root, &format!("{views}/edit.html.jinja"), &n.fill(t::EDIT))?;
    create_file(root, &format!("{views}/show.html.jinja"), &n.fill(t::SHOW))?;
    create_file(root, &format!("{views}/new.html.jinja"), &n.fill(t::NEW))?;
    create_file(root, &format!("{views}/_form.html.jinja"), &n.fill(t::FORM).replace("__FIELDS__", &form_fields))?;
    let json_attributes: String = fields.iter().map(|f| format!("  {:?}: {{{{ {}.{} }}}},\n", f.column(), n.singular, f.column())).collect();
    create_file(root, &format!("{views}/index.json.jinja"), &n.fill(t::INDEX_JSON))?;
    create_file(root, &format!("{views}/show.json.jinja"), &n.fill(t::SHOW_JSON))?;
    create_file(root, &format!("{views}/_{}.json.jinja", n.singular), &n.fill(t::PARTIAL_JSON).replace("__ATTRIBUTES__", &json_attributes))?;
    create_file(root, &format!("{views}/_{}.html.jinja", n.singular), &n.fill(t::PARTIAL).replace("__ATTRIBUTES__", &format!("{}\n", attributes.trim_end())))?;

    println!("      \x1b[1;32minvoke\x1b[0m  system_test");
    ensure_system_test_setup(root)?;
    let mut sorted: Vec<&Field> = fields.iter().collect();
    sorted.sort_by_key(|f| f.column());
    let steps: String = sorted.iter().map(|f| f.system_test_step(&n.singular)).collect();
    let steps = if steps.is_empty() { steps } else { format!("{steps}\n") };
    create_file(root, &format!("test/system/{}_test.rs", n.plural), &n.fill(t::SCAFFOLD_SYSTEM_TEST).replace("__FIELDS__", &steps))?;
    append_line(root, "test/system/main.rs", &format!("mod {}_test;", n.plural))
}

fn migration(root: &Path, name: &str, args: &[String]) -> Result<(), String> {
    let fields = Field::parse(args)?;
    let snake = cruet::to_snake_case(name);
    let body = if let Some(table) = snake.strip_prefix("create_") {
        let mut b = format!("    m.create_table({table:?}, |t| {{\n");
        for f in fields {
            b.push_str(&f.migration_line());
        }
        b.push_str("        t.timestamps();\n    });\n");
        b
    } else if let Some((_, table)) = snake.strip_prefix("add_").and_then(|s| s.rsplit_once("_to_")) {
        let mut body: String =
            fields.iter().map(|f| format!("    m.add_column({table:?}, {:?}, {:?}){};\n", f.column(), f.column_kind(), f.modifiers)).collect();
        for f in fields.iter().filter(|f| f.kind == "polymorphic") {
            body.push_str(&format!("    m.add_index({table:?}, &[\"{0}_type\", \"{0}_id\"], false);\n", f.name));
        }
        body
    } else if let Some((_, table)) = snake.strip_prefix("remove_").and_then(|s| s.rsplit_once("_from_")) {
        let mut body = String::new();
        for f in fields.iter().filter(|f| f.kind == "polymorphic") {
            body.push_str(&format!("    m.remove_index({table:?}, &[\"{0}_type\", \"{0}_id\"]);\n", f.name));
        }
        body.extend(fields.iter().map(|f| format!("    m.remove_column({table:?}, {:?}, Some({:?}));\n", f.column(), f.column_kind())));
        body
    } else {
        "    // m.add_column(\"posts\", \"published\", \"boolean\");\n".to_string()
    };
    write_migration(root, &snake, &body)
}

fn controller(root: &Path, name: &str, actions: &[String]) -> Result<(), String> {
    let snake = cruet::to_snake_case(name.trim_end_matches("Controller"));
    let class = cruet::to_pascal_case(&snake);
    let file = format!("{snake}_controller");
    let mut fns = String::new();
    for action in actions {
        fns.push_str(&format!(
            "    // GET /{snake}/{action}\n    pub fn {action}(c: &mut Ctx) -> Result<Response> {{\n        c.render(context! {{}})\n    }}\n\n"
        ));
    }
    let body = t::PLAIN_CONTROLLER.replace("__PLURAL_CLASS__", &class).replace("__ACTIONS__", &format!("{}\n", fns.trim_end()));
    create_file(root, &format!("app/controllers/{file}.rs"), &body)?;
    append_line(root, "app/controllers/mod.rs", &format!("pub mod {file};"))?;
    append_line(root, "app/controllers/mod.rs", &format!("pub use {file}::{class}Controller;"))?;
    for action in actions {
        add_route(root, &format!("    r.get(\"/{snake}/{action}\", {class}Controller::{action});"))?;
        create_file(
            root,
            &format!("app/views/{snake}/{action}.html.jinja"),
            &format!("<h1>{class}#{action}</h1>\n<p>Find me in app/views/{snake}/{action}.html.jinja</p>\n"),
        )?;
    }
    Ok(())
}

/// Apps generated before jobs and mailers existed get the wiring on first use.
fn ensure_app_module(root: &Path, module: &str, mod_template: &str) -> Result<(), String> {
    create_file(root, &format!("app/{module}/mod.rs"), mod_template)?;
    append_line(root, "app/mod.rs", &format!("pub mod {module};"))
}

/// Parses `--queue NAME` or `--queue=NAME` for `nails generate job`, defaulting to `"default"`.
fn parse_job_queue(args: &[String]) -> Result<String, String> {
    let mut queue = "default".to_string();
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == "--queue" {
            let value = iter.next().ok_or("Usage: nails generate job NAME [--queue QUEUE]")?;
            if value.is_empty() || value.starts_with('-') {
                return Err("Usage: nails generate job NAME [--queue QUEUE]".into());
            }
            queue.clone_from(value);
        } else if let Some(value) = arg.strip_prefix("--queue=") {
            if value.is_empty() {
                return Err("Usage: nails generate job NAME [--queue QUEUE]".into());
            }
            queue = value.to_string();
        } else {
            return Err(format!("Unknown option '{arg}'. Usage: nails generate job NAME [--queue QUEUE]"));
        }
    }
    Ok(queue)
}

fn job(root: &Path, name: &str, args: &[String]) -> Result<(), String> {
    let queue = parse_job_queue(args)?;
    let base = cruet::to_snake_case(name.trim_end_matches("Job"));
    let class = cruet::to_pascal_case(&base);
    let file = format!("{base}_job");
    ensure_app_module(root, "jobs", crate::templates::app::JOBS_MOD)?;

    // Wire the registry into the application and serde into Cargo.toml if missing.
    let main_path = application_file(root);
    let main = std::fs::read_to_string(&main_path).map_err(|e| e.to_string())?;
    if !main.contains(".jobs(") {
        let updated = main.replacen(".routes(routes::draw)", ".routes(routes::draw)\n        .jobs(app::jobs::register)", 1);
        std::fs::write(&main_path, updated).map_err(|e| e.to_string())?;
    }
    let cargo_path = root.join("Cargo.toml");
    let mut cargo = std::fs::read_to_string(&cargo_path).map_err(|e| e.to_string())?;
    let mut cargo_changed = false;
    if !cargo.contains("\nserde") {
        cargo = cargo.replacen("[dependencies]\n", "[dependencies]\nserde = { version = \"1\", features = [\"derive\"] }\n", 1);
        cargo_changed = true;
    }
    if !cargo.contains("\nnails-queue") {
        let queue_path = crate::queue_crate_path().display().to_string();
        cargo = cargo.replacen("[dependencies]\n", &format!("[dependencies]\nnails-queue = {{ path = \"{queue_path}\" }}\n"), 1);
        cargo_changed = true;
    }
    if cargo_changed {
        std::fs::write(&cargo_path, cargo).map_err(|e| e.to_string())?;
    }

    println!("      \x1b[1;32minvoke\x1b[0m  job");
    create_file(root, &format!("app/jobs/{file}.rs"), &t::JOB.replace("__CLASS__", &class).replace("__QUEUE__", &queue))?;
    let mod_path = root.join("app/jobs/mod.rs");
    let jobs_mod = std::fs::read_to_string(&mod_path).map_err(|e| e.to_string())?;
    let register = format!("    j.register::<{class}Job>();\n");
    if !jobs_mod.contains(register.trim()) {
        let anchor = "pub fn register(j: &mut Jobs) {\n";
        let updated = jobs_mod.replacen(anchor, &format!("{anchor}{register}"), 1);
        std::fs::write(&mod_path, updated).map_err(|e| e.to_string())?;
    }
    append_line(root, "app/jobs/mod.rs", &format!("pub mod {file};"))?;
    append_line(root, "app/jobs/mod.rs", &format!("pub use {file}::{class}Job;"))?;

    ensure_test_setup(root)?;
    let app = crate::package_name(root)?;
    append_line(root, "test/main.rs", "mod jobs;")?;
    append_line(root, "test/test_helper.rs", &format!("pub use {app}::app::jobs::*;"))?;
    println!("      \x1b[1;32minvoke\x1b[0m  test_unit");
    create_file(root, &format!("test/jobs/{file}_test.rs"), &t::JOB_TEST.replace("__CLASS__", &class))?;
    append_line(root, "test/jobs/mod.rs", &format!("mod {file}_test;"))
}

fn channel(root: &Path, name: &str, actions: &[String]) -> Result<(), String> {
    let base = cruet::to_snake_case(name).trim_end_matches("_channel").to_string();
    let class = cruet::to_pascal_case(&base);
    let file = format!("{base}_channel");
    ensure_app_module(root, "channels", crate::templates::app::CHANNELS_MOD)?;
    create_file(root, "config/cable.yml", crate::templates::app::CABLE_YML)?;

    // Wire `.cable(app::channels::register)` and `nails-cable` into older apps if missing.
    let main_path = application_file(root);
    let main = std::fs::read_to_string(&main_path).map_err(|e| e.to_string())?;
    if !main.contains(".cable(") {
        let updated = main.replacen(".routes(routes::draw)", ".routes(routes::draw)\n        .cable(app::channels::register)", 1);
        if updated == main {
            println!("      \x1b[1;33mnote\x1b[0m    Add `.cable(app::channels::register)` to {}", main_path.display());
        } else {
            std::fs::write(&main_path, updated).map_err(|e| e.to_string())?;
        }
    }
    let cargo_path = root.join("Cargo.toml");
    let cargo = std::fs::read_to_string(&cargo_path).map_err(|e| e.to_string())?;
    if !cargo.contains("\nnails-cable") {
        let cable_path = crate::cable_crate_path().display().to_string();
        let updated = cargo.replacen("[dependencies]\n", &format!("[dependencies]\nnails-cable = {{ path = \"{cable_path}\" }}\n"), 1);
        if updated == cargo {
            println!("      \x1b[1;33mnote\x1b[0m    Add `nails-cable = {{ path = \"{cable_path}\" }}` under [dependencies] in Cargo.toml");
        } else {
            std::fs::write(&cargo_path, updated).map_err(|e| e.to_string())?;
        }
    }

    let action_block = if actions.is_empty() {
        String::new()
    } else {
        let mut fns = String::new();
        for action in actions {
            fns.push_str(&format!("\n    pub fn {action}(&mut self, _data: ActionData, _ctx: &mut ChannelCtx) -> Result<()> {{\n        Ok(())\n    }}\n"));
        }
        fns
    };

    println!("      \x1b[1;32minvoke\x1b[0m  channel");
    create_file(root, &format!("app/channels/{file}.rs"), &t::CHANNEL.replace("__CLASS__", &class).replace("__ACTIONS__", &action_block))?;

    let mod_path = root.join("app/channels/mod.rs");
    let channels_mod = std::fs::read_to_string(&mod_path).map_err(|e| e.to_string())?;
    let register = format!("    c.channel::<{class}Channel>();\n");
    if !channels_mod.contains(register.trim()) {
        let anchor = "pub fn register(c: &mut Cable) {\n";
        let updated = channels_mod.replacen(anchor, &format!("{anchor}{register}"), 1);
        if updated == channels_mod {
            println!("      \x1b[1;33mnote\x1b[0m    Register `c.channel::<{class}Channel>();` in app/channels/mod.rs");
        } else {
            std::fs::write(&mod_path, updated).map_err(|e| e.to_string())?;
        }
    }
    append_line(root, "app/channels/mod.rs", &format!("pub mod {file};"))?;
    append_line(root, "app/channels/mod.rs", &format!("pub use {file}::{class}Channel;"))?;

    ensure_test_setup(root)?;
    let app = crate::package_name(root)?;
    append_line(root, "test/main.rs", "mod channels;")?;
    append_line(root, "test/test_helper.rs", &format!("pub use {app}::app::channels::*;"))?;
    create_file(root, "test/channels/mod.rs", crate::templates::app::TEST_CHANNELS_MOD)?;
    println!("      \x1b[1;32minvoke\x1b[0m  test_unit");
    create_file(root, &format!("test/channels/{file}_test.rs"), &t::CHANNEL_TEST.replace("__CLASS__", &class))?;
    append_line(root, "test/channels/mod.rs", &format!("mod {file}_test;"))?;

    // For non-API apps, scaffold the matching Action Cable JS subscription module.
    if root.join("public/assets/application.js").exists() {
        create_file(root, "public/assets/channels/consumer.js", crate::templates::app::CHANNELS_CONSUMER_JS)?;
        create_file(root, "public/assets/channels/index.js", crate::templates::app::CHANNELS_INDEX_JS)?;
        let mut js_actions = String::new();
        for action in actions {
            js_actions.push_str(&format!("\n  {action}(data) {{\n    return this.perform(\"{action}\", data)\n  }},"));
        }
        create_file(root, &format!("public/assets/channels/{file}.js"), &t::CHANNEL_JS.replace("__CLASS__", &class).replace("__JS_ACTIONS__", &js_actions))?;
        append_line(root, "public/assets/channels/index.js", &format!("import \"./{file}.js\""))?;
        wire_browser_cable_assets(root)?;
    }
    Ok(())
}

/// Idempotently wires `@rails/actioncable`, `action_cable_meta_tag()`, and
/// `import "./channels/index.js"` into pre-Action-Cable stock layouts/entrypoints.
/// Leaves custom layouts untouched (printing manual wiring instructions instead)
/// so an app without an importmap never gets a broken bare-specifier import.
fn wire_browser_cable_assets(root: &Path) -> Result<(), String> {
    const LEGACY_IMPORTMAP: &str = r#"{ "imports": { "@hotwired/turbo": "https://cdn.jsdelivr.net/npm/@hotwired/turbo@8.0.12/+esm" } }"#;
    const UPDATED_IMPORTMAP: &str = "{\n        \"imports\": {\n          \"@hotwired/turbo\": \"https://cdn.jsdelivr.net/npm/@hotwired/turbo@8.0.12/+esm\",\n          \"@rails/actioncable\": \"https://cdn.jsdelivr.net/npm/@rails/actioncable@8.0.100/+esm\"\n        }\n      }";

    let layout_path = root.join("app/views/layouts/application.html.jinja");
    let mut importmap_ready = false;
    if layout_path.exists() {
        let mut layout = std::fs::read_to_string(&layout_path).map_err(|e| e.to_string())?;
        let mut changed = false;
        if layout.contains("\"@rails/actioncable\"") {
            importmap_ready = true;
        } else if layout.contains(LEGACY_IMPORTMAP) {
            layout = layout.replacen(LEGACY_IMPORTMAP, UPDATED_IMPORTMAP, 1);
            changed = true;
            importmap_ready = true;
        }
        if importmap_ready && !layout.contains("action_cable_meta_tag") && layout.contains("{{ csrf_meta_tags() }}") {
            layout = layout.replacen("{{ csrf_meta_tags() }}", "{{ csrf_meta_tags() }}\n    {{ action_cable_meta_tag() }}", 1);
            changed = true;
        }
        if changed {
            std::fs::write(&layout_path, layout).map_err(|e| e.to_string())?;
            println!("      \x1b[1;33mupdate\x1b[0m  app/views/layouts/application.html.jinja");
        }
    }

    let app_js_path = root.join("public/assets/application.js");
    let app_js = std::fs::read_to_string(&app_js_path).map_err(|e| e.to_string())?;
    let has_import = app_js.lines().any(|l| l.trim() == "import \"./channels/index.js\"");
    if importmap_ready {
        if !has_import {
            let sep = if app_js.ends_with('\n') || app_js.is_empty() { "" } else { "\n" };
            std::fs::write(&app_js_path, format!("{app_js}{sep}import \"./channels/index.js\"\n")).map_err(|e| e.to_string())?;
            println!("      \x1b[1;33mupdate\x1b[0m  public/assets/application.js");
        }
    } else if !has_import {
        println!(
            "\nNote: Add \"@rails/actioncable\" to your layout's importmap, include {{ action_cable_meta_tag() }}, and add `import \"./channels/index.js\"` to public/assets/application.js."
        );
    }
    Ok(())
}

fn ensure_mailers(root: &Path) -> Result<(), String> {
    ensure_app_module(root, "mailers", crate::templates::app::MAILERS_MOD)?;
    let mod_path = root.join("app/mailers/mod.rs");
    let mailers_mod = std::fs::read_to_string(&mod_path).map_err(|e| e.to_string())?;
    if !mailers_mod.contains("pub fn register(") {
        let upgraded = format!("use nails::mailer::MailerConfig;\n\n#[allow(unused_variables)]\npub fn register(m: &mut MailerConfig) {{\n}}\n\n{mailers_mod}");
        std::fs::write(&mod_path, upgraded).map_err(|e| e.to_string())?;
    }
    create_file(root, "app/views/layouts/mailer.html.jinja", crate::templates::app::MAILER_LAYOUT_HTML)?;
    create_file(root, "app/views/layouts/mailer.text.jinja", crate::templates::app::MAILER_LAYOUT_TEXT)?;
    create_file(root, "app/mailers/previews/mod.rs", crate::templates::app::PREVIEWS_MOD)?;
    append_line(root, "app/mailers/mod.rs", "pub mod previews;")?;
    let main_path = application_file(root);
    let mut main = std::fs::read_to_string(&main_path).map_err(|e| e.to_string())?;
    let mut main_changed = false;
    if !main.contains(".mailer(") {
        main = main.replacen(".routes(routes::draw)", ".routes(routes::draw)\n        .mailer(app::mailers::register)", 1);
        main_changed = true;
    }
    if !main.contains(".mailer_previews(") {
        main = main.replacen(".routes(routes::draw)", ".routes(routes::draw)\n        .mailer_previews(app::mailers::previews::register)", 1);
        main_changed = true;
    }
    if main_changed {
        std::fs::write(&main_path, main).map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// `test/mailers/previews/<mailer>_preview.rb`, compiled into the app so the
/// dev server can render it.
fn mailer_preview(root: &Path, file: &str, imports: &str, adds: &str) -> Result<(), String> {
    let contents = t::MAILER_PREVIEW.replace("__FILE__", file).replace("__IMPORTS__", imports).replace("__ADDS__", adds);
    create_file(root, &format!("app/mailers/previews/{file}_preview.rs"), &contents)?;
    let mod_path = root.join("app/mailers/previews/mod.rs");
    let previews_mod = std::fs::read_to_string(&mod_path).map_err(|e| e.to_string())?;
    let register = format!("    {file}_preview::register(p);\n");
    if !previews_mod.contains(register.trim()) {
        let anchor = "pub fn register(p: &mut MailerPreviews) {\n";
        std::fs::write(&mod_path, previews_mod.replacen(anchor, &format!("{anchor}{register}"), 1)).map_err(|e| e.to_string())?;
    }
    append_line(root, "app/mailers/previews/mod.rs", &format!("pub mod {file}_preview;"))
}

fn mailer(root: &Path, name: &str, actions: &[String]) -> Result<(), String> {
    let base = cruet::to_snake_case(name.trim_end_matches("Mailer"));
    let class = cruet::to_pascal_case(&base);
    let file = format!("{base}_mailer");
    ensure_mailers(root)?;

    let mut fns = String::new();
    for action in actions {
        fns.push_str(&format!(
            "    // Subject defaults to {:?}.\n    pub fn {action}(&mut self, ctx: &mut MailerCtx) -> Mail {{\n        let greeting = \"Hi\";\n        ctx.mail().to(\"to@example.org\").with(context! {{ greeting }})\n    }}\n\n",
            cruet::to_sentence_case(action)
        ));
    }
    println!("      \x1b[1;32minvoke\x1b[0m  mailer");
    create_file(root, &format!("app/mailers/{file}.rs"), &t::MAILER.replace("__CLASS__", &class).replace("__ACTIONS__", &format!("{}\n", fns.trim_end())))?;
    let mod_path = root.join("app/mailers/mod.rs");
    let mailers_mod = std::fs::read_to_string(&mod_path).map_err(|e| e.to_string())?;
    let register = format!("    m.register_mailer::<{class}Mailer>();\n");
    if !mailers_mod.contains(register.trim()) {
        let anchor = "pub fn register(m: &mut MailerConfig) {\n";
        let updated = mailers_mod.replacen(anchor, &format!("{anchor}{register}"), 1);
        std::fs::write(&mod_path, updated).map_err(|e| e.to_string())?;
    }
    append_line(root, "app/mailers/mod.rs", &format!("pub mod {file};"))?;
    append_line(root, "app/mailers/mod.rs", &format!("pub use {file}::{class}Mailer;"))?;
    let adds: String = actions
        .iter()
        .map(|action| {
            format!("    // Preview this email at http://localhost:3000/nails/mailers/{file}/{action}\n    p.add_delivery(\"{file}/{action}\", |_| Ok({class}Mailer::{action}()));\n")
        })
        .collect();
    if !actions.is_empty() {
        mailer_preview(root, &file, &format!("use nails::MailerPreviews;\n\nuse crate::app::mailers::{class}Mailer;\n"), &adds)?;
    }
    for action in actions {
        create_file(
            root,
            &format!("app/views/{file}/{action}.html.jinja"),
            &format!("<h1>{class}#{action}</h1>\n\n<p>\n  {{{{ greeting }}}}, find me in app/views/{file}/{action}.html.jinja\n</p>\n"),
        )?;
        create_file(
            root,
            &format!("app/views/{file}/{action}.text.jinja"),
            &format!("{class}#{action}\n\n{{{{ greeting }}}}, find me in app/views/{file}/{action}.text.jinja\n"),
        )?;
    }
    Ok(())
}

fn ensure_mailboxes(root: &Path) -> Result<(), String> {
    ensure_app_module(root, "mailboxes", crate::templates::app::MAILBOXES_MOD)?;
    create_file(root, "app/mailboxes/application_mailbox.rs", crate::templates::app::APPLICATION_MAILBOX)?;
    let main_path = application_file(root);
    let main = std::fs::read_to_string(&main_path).map_err(|e| e.to_string())?;
    if !main.contains(".mailbox(") {
        let updated = main.replacen(".routes(routes::draw)", ".routes(routes::draw)\n        .mailbox(app::mailboxes::register)", 1);
        if updated == main {
            println!("      \x1b[1;33mnote\x1b[0m    Add `.mailbox(app::mailboxes::register)` to {}", main_path.display());
        } else {
            std::fs::write(&main_path, updated).map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

/// `rails action_mailbox:install`: copies `application_mailbox.rs`, wires `.mailbox(...)`,
/// and generates the `create_action_mailbox_tables` migration.
fn action_mailbox_install(root: &Path) -> Result<(), String> {
    ensure_mailboxes(root)?;
    let has_migration = std::fs::read_dir(root.join("db/migrate"))
        .into_iter()
        .flatten()
        .flatten()
        .any(|e| e.file_name().to_string_lossy().ends_with("_create_action_mailbox_tables.rs"));
    if !has_migration {
        write_migration(root, "create_action_mailbox_tables", crate::templates::app::CREATE_ACTION_MAILBOX_TABLES)?;
    }
    Ok(())
}

/// `rails generate mailbox NAME`: creates `app/mailboxes/<name>_mailbox.rs` and its test.
fn mailbox(root: &Path, name: &str) -> Result<(), String> {
    let base = cruet::to_snake_case(name).trim_end_matches("_mailbox").to_string();
    let class = cruet::to_pascal_case(&base);
    let file = format!("{base}_mailbox");
    ensure_mailboxes(root)?;

    println!("      \x1b[1;32minvoke\x1b[0m  mailbox");
    create_file(root, &format!("app/mailboxes/{file}.rs"), &t::MAILBOX.replace("__CLASS__", &class))?;
    append_line(root, "app/mailboxes/mod.rs", &format!("pub mod {file};"))?;
    append_line(root, "app/mailboxes/mod.rs", &format!("pub use {file}::{class}Mailbox;"))?;

    ensure_test_setup(root)?;
    let app = crate::package_name(root)?;
    append_line(root, "test/main.rs", "mod mailboxes;")?;
    append_line(root, "test/test_helper.rs", &format!("pub use {app}::app::mailboxes::*;"))?;
    create_file(root, "test/mailboxes/mod.rs", crate::templates::app::TEST_MAILBOXES_MOD)?;
    println!("      \x1b[1;32minvoke\x1b[0m  test_unit");
    create_file(root, &format!("test/mailboxes/{file}_test.rs"), &t::MAILBOX_TEST.replace("__CLASS__", &class))?;
    append_line(root, "test/mailboxes/mod.rs", &format!("mod {file}_test;"))
}

/// `rails g system_test users`.
fn system_test(root: &Path, name: &str) -> Result<(), String> {
    ensure_system_test_setup(root)?;
    let n = Names::new(name);
    let file = format!("{}_test", cruet::to_snake_case(name));
    create_file(root, &format!("test/system/{file}.rs"), &n.fill(t::SYSTEM_TEST))?;
    append_line(root, "test/system/main.rs", &format!("mod {file};"))
}

/// The first system test sets up test/system and turns on nails'
/// `system-tests` feature for the app's tests.
fn ensure_system_test_setup(root: &Path) -> Result<(), String> {
    ensure_test_setup(root)?;
    let app = crate::package_name(root)?;
    let cargo_path = root.join("Cargo.toml");
    let cargo = std::fs::read_to_string(&cargo_path).map_err(|e| e.to_string())?;
    if !cargo.contains("test/system/main.rs") {
        let nails = cargo.lines().find(|l| l.starts_with("nails = ")).ok_or("Cargo.toml has no `nails = ` dependency")?;
        // Add system-tests to any features the app already turns on (postgres).
        let dev = match nails.find("features = [") {
            Some(i) => {
                let at = i + "features = [".len();
                format!("{}\"system-tests\", {}", &nails[..at], &nails[at..])
            }
            None => nails.trim_end_matches('}').trim_end().to_string() + ", features = [\"system-tests\"] }",
        };
        let block = format!(
            "# System tests drive headless Chrome; the feature stays out of the app binary.\n[dev-dependencies]\n{dev}\n\n# `nails test:system` runs test/system, one test at a time.\n[[test]]\nname = \"system\"\npath = \"test/system/main.rs\"\n\n"
        );
        let updated = match cargo.find("# Keeps this app out") {
            Some(i) => format!("{}{block}{}", &cargo[..i], &cargo[i..]),
            None => format!("{cargo}\n{block}"),
        };
        std::fs::write(&cargo_path, updated).map_err(|e| e.to_string())?;
        println!("      \x1b[1;33mupdate\x1b[0m  Cargo.toml");
    }
    use crate::templates::app as a;
    if !root.join("test/system/main.rs").exists() {
        create_file(root, "test/system/main.rs", a::SYSTEM_TEST_MAIN)?;
        create_file(root, "test/system/application_system_test_case.rs", &a::APPLICATION_SYSTEM_TEST_CASE.replace("__APP__", &app))?;
    }
    Ok(())
}

/// `rails generate authentication`: users with `has_secure_password`,
/// database-backed sessions, a sign-in page, emailed password resets and the
/// functions controllers call to require sign-in.
fn authentication(root: &Path) -> Result<(), String> {
    use crate::templates::authentication as a;
    if is_api(root) {
        return Err("The authentication generator needs cookies and views, which API apps don't have.".into());
    }
    write_migration(root, "create_users", a::CREATE_USERS)?;
    write_migration(root, "create_sessions", a::CREATE_SESSIONS)?;

    for (name, class, template) in [("user", "User", a::USER), ("session", "Session", a::SESSION), ("current", "Current", a::CURRENT)] {
        create_file(root, &format!("app/models/{name}.rs"), template)?;
        append_line(root, "app/models/mod.rs", &format!("pub mod {name};"))?;
        append_line(root, "app/models/mod.rs", &format!("pub use {name}::{class};"))?;
    }

    create_file(root, "app/controllers/authentication.rs", a::CONCERN)?;
    append_line(root, "app/controllers/mod.rs", "pub mod authentication;")?;
    create_file(root, "app/controllers/sessions_controller.rs", a::SESSIONS_CONTROLLER)?;
    append_line(root, "app/controllers/mod.rs", "pub mod sessions_controller;")?;
    append_line(root, "app/controllers/mod.rs", "pub use sessions_controller::SessionsController;")?;
    create_file(root, "app/views/sessions/new.html.jinja", a::NEW_SESSION)?;
    add_route(root, "    r.resource_only::<SessionsController>(\"session\", &[\"new\", \"create\", \"destroy\"]);")?;

    ensure_mailers(root)?;
    create_file(root, "app/mailers/passwords_mailer.rs", a::PASSWORDS_MAILER)?;
    append_line(root, "app/mailers/mod.rs", "pub mod passwords_mailer;")?;
    append_line(root, "app/mailers/mod.rs", "pub use passwords_mailer::PasswordsMailer;")?;
    create_file(root, "app/views/passwords_mailer/reset.html.jinja", a::RESET_HTML)?;
    create_file(root, "app/views/passwords_mailer/reset.text.jinja", a::RESET_TEXT)?;
    mailer_preview(
        root,
        "passwords_mailer",
        "use nails::MailerPreviews;\nuse nails::prelude::*;\n\nuse crate::app::mailers::PasswordsMailer;\nuse crate::app::models::User;\n",
        "    // Preview this email at http://localhost:3000/nails/mailers/passwords_mailer/reset\n    p.add(\"passwords_mailer/reset\", || {\n        let user = User::first()?.ok_or_else(|| Error::Other(\"Create a user to preview this email\".into()))?;\n        Ok(PasswordsMailer::reset(&user))\n    });\n",
    )?;
    create_file(root, "app/controllers/passwords_controller.rs", a::PASSWORDS_CONTROLLER)?;
    append_line(root, "app/controllers/mod.rs", "pub mod passwords_controller;")?;
    append_line(root, "app/controllers/mod.rs", "pub use passwords_controller::PasswordsController;")?;
    create_file(root, "app/views/passwords/new.html.jinja", a::NEW_PASSWORD)?;
    create_file(root, "app/views/passwords/edit.html.jinja", a::EDIT_PASSWORD)?;
    add_route(root, "    r.resources_only::<PasswordsController>(\"passwords\", &[\"new\", \"create\", \"edit\", \"update\"]).param(\"token\");")?;

    ensure_test_setup(root)?;
    create_file(root, "test/fixtures/users.yml", a::USERS_FIXTURE)?;
    create_file(root, "test/test_helpers/session_test_helper.rs", a::SESSION_TEST_HELPER)?;
    append_line(root, "test/test_helpers/mod.rs", "pub mod session_test_helper;")?;
    append_line(root, "test/main.rs", "mod test_helpers;")?;
    append_line(root, "test/test_helper.rs", "pub use crate::test_helpers::session_test_helper::*;")?;
    create_file(root, "test/models/user_test.rs", a::USER_TEST)?;
    append_line(root, "test/models/mod.rs", "mod user_test;")?;
    create_file(root, "test/controllers/sessions_controller_test.rs", a::SESSIONS_CONTROLLER_TEST)?;
    append_line(root, "test/controllers/mod.rs", "mod sessions_controller_test;")?;
    create_file(root, "test/controllers/passwords_controller_test.rs", a::PASSWORDS_CONTROLLER_TEST)?;
    append_line(root, "test/controllers/mod.rs", "mod passwords_controller_test;")?;

    // Wire `ApplicationConnection` to authenticate from the signed `session_id`
    // cookie and populate `Current { session, user }`, matching Rails 8's auth generator.
    let channels_mod = root.join("app/channels/mod.rs");
    if channels_mod.exists() {
        let src = std::fs::read_to_string(&channels_mod).map_err(|e| e.to_string())?;
        if src.contains(a::DEFAULT_CONNECTION_IMPL) {
            let updated = src.replacen(a::DEFAULT_CONNECTION_IMPL, a::AUTH_CONNECTION_IMPL, 1);
            std::fs::write(&channels_mod, updated).map_err(|e| e.to_string())?;
            println!("      \x1b[1;33mupdate\x1b[0m  app/channels/mod.rs");
        }
        let app = crate::package_name(root)?;
        create_file(root, "test/channels/mod.rs", crate::templates::app::TEST_CHANNELS_MOD)?;
        append_line(root, "test/main.rs", "mod channels;")?;
        append_line(root, "test/test_helper.rs", &format!("pub use {app}::app::channels::*;"))?;
        create_file(root, "test/channels/connection_test.rs", a::CONNECTION_TEST)?;
        append_line(root, "test/channels/mod.rs", "mod connection_test;")?;
    }

    println!("\nRequire sign-in in a controller with `fn before_action(c: &mut Ctx) -> Result<Option<Response>> {{ require_authentication(c) }}`");
    println!(
        "(from `crate::app::controllers::authentication`), and read the signed-in user with `Current::user(ctx)` in controllers, connections, or channels."
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn parses_job_queue_option() {
        assert_eq!(parse_job_queue(&args(&[])).unwrap(), "default");
        assert_eq!(parse_job_queue(&args(&["--queue", "urgent"])).unwrap(), "urgent");
        assert_eq!(parse_job_queue(&args(&["--queue=urgent"])).unwrap(), "urgent");
        assert!(parse_job_queue(&args(&["--queue"])).is_err());
        assert!(parse_job_queue(&args(&["--queue="])).is_err());
        assert!(parse_job_queue(&args(&["--queue", "--other"])).is_err());
        assert!(parse_job_queue(&args(&["--unknown"])).is_err());
    }

    #[test]
    fn generates_job_and_wires_test_on_older_app() {
        let dir = std::env::temp_dir().join(format!("nails_cli_job_gen_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("src")).unwrap();
        std::fs::create_dir_all(dir.join("app")).unwrap();
        std::fs::create_dir_all(dir.join("test")).unwrap();
        std::fs::write(
            dir.join("Cargo.toml"),
            "[package]\nname = \"demo\"\nversion = \"0.1.0\"\n\n[dependencies]\nnails = { path = \"/tmp/nails\" }\n\n[[test]]\nname = \"test\"\npath = \"test/main.rs\"\n",
        )
        .unwrap();
        std::fs::write(dir.join("src/lib.rs"), "pub fn application() -> nails::Application { nails::Application::new(\"demo\").routes(routes::draw) }\n")
            .unwrap();
        std::fs::write(dir.join("app/mod.rs"), "pub mod models;\n").unwrap();
        std::fs::write(dir.join("test/main.rs"), "mod controllers;\nmod models;\nmod test_helper;\n").unwrap();
        std::fs::write(dir.join("test/test_helper.rs"), "pub use demo::app::models::*;\n").unwrap();

        run(&dir, &args(&["job", "Cleanup", "--queue=urgent"])).unwrap();

        let job_src = std::fs::read_to_string(dir.join("app/jobs/cleanup_job.rs")).unwrap();
        assert!(job_src.contains("fn queue(&self) -> &str"));
        assert!(job_src.contains("\"urgent\""));
        assert!(job_src.contains("fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()>"));

        let jobs_mod = std::fs::read_to_string(dir.join("app/jobs/mod.rs")).unwrap();
        assert!(jobs_mod.contains("j.register::<CleanupJob>();"));
        assert!(jobs_mod.contains("pub use cleanup_job::CleanupJob;"));

        let job_test = std::fs::read_to_string(dir.join("test/jobs/cleanup_job_test.rs")).unwrap();
        assert!(job_test.contains("CleanupJob {}.perform_later().unwrap()"));
        assert!(job_test.contains("perform_enqueued_jobs()"));

        assert!(std::fs::read_to_string(dir.join("test/jobs/mod.rs")).unwrap().contains("mod cleanup_job_test;"));
        assert!(std::fs::read_to_string(dir.join("test/main.rs")).unwrap().contains("mod jobs;"));
        assert!(std::fs::read_to_string(dir.join("test/test_helper.rs")).unwrap().contains("pub use demo::app::jobs::*;"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn generates_channel_normalizing_suffix() {
        let dir = std::env::temp_dir().join(format!("nails_cli_channel_gen_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("src")).unwrap();
        std::fs::create_dir_all(dir.join("app")).unwrap();
        std::fs::create_dir_all(dir.join("test")).unwrap();
        std::fs::write(
            dir.join("Cargo.toml"),
            "[package]\nname = \"demo\"\nversion = \"0.1.0\"\n\n[dependencies]\nnails = { path = \"/tmp/nails\" }\n\n[[test]]\nname = \"test\"\npath = \"test/main.rs\"\n",
        )
        .unwrap();
        std::fs::write(dir.join("src/lib.rs"), "pub fn application() -> nails::Application { nails::Application::new(\"demo\").routes(routes::draw) }\n")
            .unwrap();
        std::fs::write(dir.join("app/mod.rs"), "pub mod models;\n").unwrap();
        std::fs::write(dir.join("test/main.rs"), "mod controllers;\nmod models;\nmod test_helper;\n").unwrap();
        std::fs::write(dir.join("test/test_helper.rs"), "pub use demo::app::models::*;\n").unwrap();

        run(&dir, &args(&["channel", "chat_channel", "speak"])).unwrap();

        assert!(dir.join("app/channels/chat_channel.rs").exists(), "expected chat_channel.rs without double _channel suffix");
        let src = std::fs::read_to_string(dir.join("app/channels/chat_channel.rs")).unwrap();
        assert!(src.contains("pub struct ChatChannel"));
        assert!(!src.contains("ChatChannelChannel"));
        assert!(src.contains("#[nails::channel]"));
        assert!(src.contains("pub fn speak(&mut self, _data: ActionData, _ctx: &mut ChannelCtx) -> Result<()>"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn generates_channel_upgrades_legacy_assets_idempotently_and_preserves_custom_layouts() {
        let dir = std::env::temp_dir().join(format!("nails_cli_legacy_channel_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("src")).unwrap();
        std::fs::create_dir_all(dir.join("app/views/layouts")).unwrap();
        std::fs::create_dir_all(dir.join("public/assets")).unwrap();
        std::fs::create_dir_all(dir.join("test")).unwrap();
        std::fs::write(
            dir.join("Cargo.toml"),
            "[package]\nname = \"demo\"\nversion = \"0.1.0\"\n\n[dependencies]\nnails = { path = \"/tmp/nails\" }\n\n[[test]]\nname = \"test\"\npath = \"test/main.rs\"\n",
        )
        .unwrap();
        std::fs::write(dir.join("src/lib.rs"), "pub fn application() -> nails::Application { nails::Application::new(\"demo\").routes(routes::draw) }\n")
            .unwrap();
        std::fs::write(dir.join("app/mod.rs"), "pub mod models;\n").unwrap();
        std::fs::write(dir.join("test/main.rs"), "mod models;\nmod test_helper;\n").unwrap();
        std::fs::write(dir.join("test/test_helper.rs"), "pub use demo::app::models::*;\n").unwrap();

        // Stock pre-Action-Cable legacy layout & application.js
        std::fs::write(
            dir.join("app/views/layouts/application.html.jinja"),
            "<html><head>\n    {{ csrf_meta_tags() }}\n    <script type=\"importmap\">\n      { \"imports\": { \"@hotwired/turbo\": \"https://cdn.jsdelivr.net/npm/@hotwired/turbo@8.0.12/+esm\" } }\n    </script>\n</head></html>\n",
        )
        .unwrap();
        std::fs::write(dir.join("public/assets/application.js"), "import \"@hotwired/turbo\"\n").unwrap();

        run(&dir, &args(&["channel", "Chat", "speak"])).unwrap();
        let layout_after_1 = std::fs::read_to_string(dir.join("app/views/layouts/application.html.jinja")).unwrap();
        let js_after_1 = std::fs::read_to_string(dir.join("public/assets/application.js")).unwrap();
        assert!(layout_after_1.contains("\"@rails/actioncable\""));
        assert!(layout_after_1.contains("{{ action_cable_meta_tag() }}"));
        assert!(js_after_1.contains("import \"./channels/index.js\""));

        // Running a second channel is idempotent on both files.
        run(&dir, &args(&["channel", "Notifications"])).unwrap();
        assert_eq!(std::fs::read_to_string(dir.join("app/views/layouts/application.html.jinja")).unwrap(), layout_after_1);
        assert_eq!(std::fs::read_to_string(dir.join("public/assets/application.js")).unwrap(), js_after_1);

        // Custom layout without stock importmap is left untouched, AND application.js is not broken with an unresolved import.
        let custom_layout = "<html><head><script src=\"/bundle.js\"></script></head></html>\n";
        let custom_js = "console.log('custom')\n";
        std::fs::write(dir.join("app/views/layouts/application.html.jinja"), custom_layout).unwrap();
        std::fs::write(dir.join("public/assets/application.js"), custom_js).unwrap();
        run(&dir, &args(&["channel", "Presence"])).unwrap();
        assert_eq!(std::fs::read_to_string(dir.join("app/views/layouts/application.html.jinja")).unwrap(), custom_layout);
        assert_eq!(std::fs::read_to_string(dir.join("public/assets/application.js")).unwrap(), custom_js);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
