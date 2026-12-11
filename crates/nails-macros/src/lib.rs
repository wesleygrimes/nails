//! Procedural macros for Nails. `#[nails::model]` is the Rust stand-in for
//! `class Post < ApplicationRecord`: it maps a struct onto a table by convention.

use proc_macro::TokenStream;
use quote::{format_ident, quote};
use syn::parse::Parser;
use syn::{Data, DeriveInput, Fields, Ident, LitStr, Path, parse_macro_input};

/// The field `#[nails::model]` adds to hold input that failed to type-cast.
const RAW_FIELD: &str = "__nails_raw";
const MODEL_FIELD: &str = "__nails_model";
const MODEL_NAME_FIELD: &str = "__nails_model_name";
const CACHE_KEY_FIELD: &str = "__nails_cache_key";
const CACHE_VERSION_FIELD: &str = "__nails_cache_version";
/// The field `#[nails::model]` adds to hold column values as last loaded or saved.
const DIRTY_FIELD: &str = "__nails_dirty";
/// The field `#[nails::model]` adds when a model declares `has_one_attached` / `has_many_attached`.
const ATTACHMENTS_FIELD: &str = "__nails_attachments";

/// Methods of `Model`, `Validations`, `Callbacks`, `ToParam` and `Serialize`,
/// which an enum's generated methods must not shadow.
const RESERVED: &[&str] = &[
    "id",
    "set_id",
    "to_broadcasting_param",
    "from_row",
    "values",
    "assign_attribute",
    "set_timestamps",
    "set_value",
    "dirty",
    "dirty_mut",
    "validate_derived",
    "destroy_dependents",
    "sync_belongs_to",
    "query",
    "unscoped",
    "select",
    "all",
    "where_",
    "where_eq",
    "where_not",
    "where_in",
    "order",
    "order_sql",
    "limit",
    "offset",
    "find",
    "find_by",
    "first",
    "last",
    "take",
    "count",
    "exists",
    "find_or_initialize_by",
    "find_or_create_by",
    "none",
    "pluck",
    "pick",
    "find_each",
    "update_all",
    "update_counters",
    "reset_counters",
    "insert_all",
    "upsert_all",
    "new",
    "create",
    "assign_attributes",
    "is_new_record",
    "is_persisted",
    "errors",
    "is_valid",
    "changed_attributes",
    "changed",
    "will_save_change_to",
    "saved_changes",
    "saved_change_to",
    "attribute_before_last_save",
    "save",
    "create_or_update",
    "persist",
    "update",
    "update_attribute",
    "update_columns",
    "update_column",
    "increment",
    "decrement",
    "toggle",
    "touch",
    "destroy",
    "delete",
    "reload",
    "with_lock",
    "validate",
    "before_validation",
    "before_save",
    "before_create",
    "before_update",
    "after_create",
    "after_update",
    "after_save",
    "before_destroy",
    "after_destroy",
    "after_commit",
    "after_create_commit",
    "after_update_commit",
    "after_destroy_commit",
    "to_param",
    "serialize",
    "default",
    "clone",
];

/// The generated method an enum value would collide with, if any.
fn enum_collision(value: &str) -> Option<String> {
    [value.to_string(), format!("is_{value}"), format!("set_{value}")].into_iter().find(|name| RESERVED.contains(&name.as_str()))
}

/// Implements `nails::Model`, `nails::ToParam` and `serde::Serialize` for a struct.
///
/// The struct must have an `id: i64` field. The table name is the pluralized
/// `snake_case` struct name (`BlogPost` -> `blog_posts`) unless overridden with
/// `#[nails(table = "...")]`. `created_at` / `updated_at` fields are maintained
/// automatically, like Rails timestamps.
///
/// Associations:
/// - `#[has_many(Comment)]` on the struct adds `post.comments()`; add
///   `foreign_key = "author_id"` to override the `post_id` default, and
///   `order = "created_at DESC"` to order both `comments()` and preloads.
/// - `dependent = destroy`, `delete_all`, `nullify`, `restrict_with_error` or
///   `restrict_with_exception` says what destroying the parent does to them,
///   as in Rails (`has_one` takes `delete` instead of `delete_all`).
/// - `#[belongs_to(Post)]` on a `post_id: i64` field adds `comment.post()` and
///   the "Post must exist" validation. Add `optional` to skip the validation,
///   `counter_cache` to keep `posts.comments_count` up to date (or
///   `counter_cache = "column"`), and `touch` to bump the post's `updated_at`
///   whenever the comment is saved or destroyed.
///
/// - `#[has_one(Profile)]` adds `user.profile()`, `build_profile` and
///   `create_profile`.
/// - `#[has_many(Tag, through = Tagging)]` adds `post.tags()` via a JOIN;
///   with `dependent = destroy` it deletes the join records, not the tags.
///   When `Tagging` has no `tag_id` column, it goes through a `has_many`
///   instead: `#[has_many(Comment, through = Post)]` on `User` reads the
///   comments whose `post_id` is one of the user's posts. `has_one` takes
///   `through` too.
///
/// Every `has_many` also gets `add_comment(&mut comment)` (`<<`) and
/// `comment_ids()`. Through associations add `remove_tag(&tag)` and
/// `set_tag_ids(&[..])`, which create and delete the join records.
///
/// Polymorphic associations:
/// - `#[belongs_to(polymorphic)]` on a `commentable_id: i64` field, next to a
///   `commentable_type: String` field, adds `comment.commentable::<Post>()`
///   (`None` when it points at another type) and `set_commentable(&post)`.
///   Its constant names the types to preload:
///   `.includes(Comment::COMMENTABLE.of::<Post>().of::<Article>())`.
/// - `#[has_many(Comment, as = commentable)]` (or `has_one`) on the target
///   adds `post.comments()`, scoped by id and type.
///
/// Every association also gets a typed constant (`Post::COMMENTS`) for
/// eager loading with `.includes(...)`.
///
/// Callbacks: add `#[nails(callbacks)]` and implement `nails::Callbacks`.
///
/// `#[nails(default_order = "created_at DESC")]` orders every query that
/// isn't given its own order (column names only, like `order`);
/// `Post::unscoped()` skips it.
///
/// `#[nails(enum(status = ["draft", "published"]))]` is Rails' `enum`, stored
/// as the string itself on a `status: String` field. It adds `is_draft()`,
/// `set_draft()`, the `Post::draft()` scope, `Post::STATUSES` and an
/// inclusion validation. A value whose methods would shadow a `Model`
/// method (`new`, `all`, `count`...) is a compile error.
///
/// `#[nails(skip)]` on a field keeps it out of the table, like Rails'
/// `attr_accessor`: it can be assigned from params but isn't loaded, saved or
/// serialized.
///
/// `#[nails(has_secure_password)]` is Rails' `has_secure_password`. It needs a
/// `password_digest: String` column and two skipped `Option<String>` fields,
/// `password` and `password_confirmation`, and adds `set_password`,
/// `authenticate`, `authenticate_by`, `password_reset_token` and
/// `find_by_password_reset_token`. Assigning `password` stores its bcrypt
/// digest; validations check it is present, at most 72 bytes and matches its
/// confirmation. The digest is never serialized. Reset tokens last 15
/// minutes and are bound to the digest, so changing the password voids them.
///
/// Input that doesn't type-cast (`age=abc`) fails validation with "is not a
/// number" or "is invalid", and forms show it again, like Rails'
/// `age_before_type_cast`.
#[proc_macro_attribute]
pub fn model(args: TokenStream, input: TokenStream) -> TokenStream {
    let args = proc_macro2::TokenStream::from(args);
    let mut input = parse_macro_input!(input as DeriveInput);
    if !args.is_empty() {
        return syn::Error::new_spanned(args, "#[nails::model] takes no arguments").to_compile_error().into();
    }
    if let Data::Struct(data) = &mut input.data
        && let Fields::Named(fields) = &mut data.fields
    {
        let has_attachments = input.attrs.iter().any(|a| a.path().is_ident("has_one_attached") || a.path().is_ident("has_many_attached"));
        let raw = format_ident!("{}", RAW_FIELD);
        let dirty = format_ident!("{}", DIRTY_FIELD);
        let mut injected = vec![
            quote! { #[nails(skip)] #[doc(hidden)] pub #raw: ::nails::record::RawAttributes },
            quote! { #[nails(skip)] #[doc(hidden)] pub #dirty: ::nails::record::Dirty },
        ];
        if has_attachments {
            let attachments = format_ident!("{}", ATTACHMENTS_FIELD);
            injected.push(quote! { #[nails(skip)] #[doc(hidden)] pub #attachments: ::nails_storage::__private::AttachmentChanges });
        }
        for field in injected {
            match syn::Field::parse_named.parse2(field) {
                Ok(field) => fields.named.push(field),
                Err(err) => return err.to_compile_error().into(),
            }
        }
    }
    input.attrs.insert(0, syn::parse_quote!(#[derive(::nails::Model)]));
    quote!(#input).into()
}

#[doc(hidden)]
#[proc_macro_derive(Model, attributes(nails, has_many, has_one, belongs_to, has_one_attached, has_many_attached))]
pub fn derive_model(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    match expand(input) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

struct HasMany {
    model: Path,
    foreign_key: Option<String>,
    dependent: Option<String>,
    order: Option<String>,
    through: Option<Path>,
    one: bool,
    /// `as = commentable`: the other side is a polymorphic `belongs_to`.
    as_name: Option<String>,
}

struct BelongsTo {
    /// None for `polymorphic`.
    model: Option<Path>,
    field: Ident,
    optional: bool,
    counter_cache: Option<String>,
    touch: bool,
}

struct VariantSpec {
    name: String,
    process: Option<String>,
    entries: Vec<(String, proc_macro2::TokenStream)>,
}

struct HasAttached {
    name: Ident,
    many: bool,
    dependent: String,
    service: Option<String>,
    service_fn: Option<Ident>,
    analyze: Option<String>,
    strict_loading: bool,
    variants: Vec<VariantSpec>,
}

fn parse_json_expr(input: syn::parse::ParseStream<'_>) -> syn::Result<proc_macro2::TokenStream> {
    if input.peek(syn::token::Bracket) {
        let content;
        syn::bracketed!(content in input);
        let mut items = Vec::new();
        while !content.is_empty() {
            items.push(parse_json_expr(&content)?);
            if content.peek(syn::Token![,]) {
                let _ = content.parse::<syn::Token![,]>()?;
            }
        }
        return Ok(quote! { ::nails::__private::serde_json::json!([ #(#items),* ]) });
    }
    if input.peek(syn::Token![-]) {
        let _: syn::Token![-] = input.parse()?;
        let lit: syn::Lit = input.parse()?;
        return match lit {
            syn::Lit::Int(i) => Ok(quote! { ::nails::__private::serde_json::json!(-#i) }),
            syn::Lit::Float(f) => Ok(quote! { ::nails::__private::serde_json::json!(-#f) }),
            other => Err(syn::Error::new_spanned(other, "expected integer or float after `-`")),
        };
    }
    let lit: syn::Lit = input.parse()?;
    Ok(quote! { ::nails::__private::serde_json::json!(#lit) })
}

fn last_ident(path: &Path) -> String {
    path.segments.last().map_or_default(|s| s.ident.to_string())
}

fn expand(input: DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let ident = &input.ident;
    let model_name = ident.to_string();

    let mut table = cruet::to_plural(&cruet::to_snake_case(&model_name));
    let mut has_callbacks = false;
    let mut has_secure_password = false;
    let mut default_order: Option<LitStr> = None;
    let mut has_many = vec![];
    let mut has_attached: Vec<HasAttached> = vec![];
    let mut enums: Vec<(Ident, Vec<LitStr>)> = vec![];
    for attr in &input.attrs {
        if attr.path().is_ident("nails") {
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("table") {
                    table = meta.value()?.parse::<LitStr>()?.value();
                } else if meta.path.is_ident("callbacks") {
                    has_callbacks = true;
                } else if meta.path.is_ident("has_secure_password") {
                    has_secure_password = true;
                } else if meta.path.is_ident("default_order") {
                    default_order = Some(meta.value()?.parse()?);
                } else if meta.path.is_ident("enum") {
                    meta.parse_nested_meta(|e| {
                        let field = e.path.get_ident().cloned().ok_or_else(|| e.error("expected a field name"))?;
                        let content;
                        let input = e.value()?;
                        syn::bracketed!(content in input);
                        let values = content.parse_terminated(syn::parse::ParseBuffer::parse::<LitStr>, syn::Token![,])?;
                        for v in &values {
                            syn::parse_str::<Ident>(&v.value()).map_err(|_| syn::Error::new_spanned(v, "enum values must be snake_case identifiers"))?;
                            if let Some(name) = enum_collision(&v.value()) {
                                return Err(syn::Error::new_spanned(v, format!("enum value {:?} would define `{name}`, which Model already has", v.value())));
                            }
                        }
                        enums.push((field, values.into_iter().collect()));
                        Ok(())
                    })?;
                } else {
                    return Err(meta.error("expected `table = \"...\"`, `callbacks`, `has_secure_password`, `default_order = \"...\"` or `enum(...)`"));
                }
                Ok(())
            })?;
        } else if attr.path().is_ident("has_many") || attr.path().is_ident("has_one") {
            let one = attr.path().is_ident("has_one");
            let mut assoc: Option<HasMany> = None;
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("dependent") {
                    let v = meta.value()?.parse::<Ident>()?.to_string();
                    let delete = if one { "delete" } else { "delete_all" };
                    if ![delete, "destroy", "nullify", "restrict_with_error", "restrict_with_exception"].contains(&v.as_str()) {
                        return Err(
                            meta.error(format!("expected `dependent = destroy`, `{delete}`, `nullify`, `restrict_with_error` or `restrict_with_exception`"))
                        );
                    }
                    assoc.as_mut().ok_or_else(|| meta.error("name the model first"))?.dependent = Some(v);
                } else if meta.path.is_ident("order") {
                    let v: LitStr = meta.value()?.parse()?;
                    assoc.as_mut().ok_or_else(|| meta.error("name the model first"))?.order = Some(v.value());
                } else if meta.path.is_ident("foreign_key") {
                    let v: LitStr = meta.value()?.parse()?;
                    assoc.as_mut().ok_or_else(|| meta.error("name the model first"))?.foreign_key = Some(v.value());
                } else if meta.path.is_ident("through") {
                    let v: Path = meta.value()?.parse()?;
                    assoc.as_mut().ok_or_else(|| meta.error("name the model first"))?.through = Some(v);
                } else if meta.path.is_ident("as") {
                    let v: Ident = meta.value()?.parse()?;
                    assoc.as_mut().ok_or_else(|| meta.error("name the model first"))?.as_name = Some(v.to_string());
                } else if assoc.is_none() {
                    assoc = Some(HasMany { model: meta.path.clone(), foreign_key: None, dependent: None, order: None, through: None, one, as_name: None });
                } else {
                    return Err(meta.error("expected `dependent = ...`, `foreign_key = \"...\"`, `order = \"...\"`, `through = Model` or `as = name`"));
                }
                Ok(())
            })?;
            let assoc = assoc.ok_or_else(|| syn::Error::new_spanned(attr, "expected #[has_many(Model)] or #[has_one(Model)]"))?;
            if assoc.as_name.is_some() && (assoc.through.is_some() || assoc.foreign_key.is_some()) {
                return Err(syn::Error::new_spanned(attr, "`as` can't be combined with `through` or `foreign_key`"));
            }
            if assoc.through.is_some() && assoc.dependent.as_ref().is_some_and(|d| one || d != "destroy") {
                let message = if one { "has_one `through` doesn't support `dependent`" } else { "`through` only supports `dependent = destroy`" };
                return Err(syn::Error::new_spanned(attr, message));
            }
            has_many.push(assoc);
        } else if attr.path().is_ident("has_one_attached") || attr.path().is_ident("has_many_attached") {
            let many = attr.path().is_ident("has_many_attached");
            let mut spec: Option<HasAttached> = None;
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("dependent") {
                    let v = meta.value()?.parse::<Ident>()?.to_string();
                    if !["purge_later", "purge", "none"].contains(&v.as_str()) {
                        return Err(meta.error("expected `dependent = purge_later`, `purge` or `none`"));
                    }
                    spec.as_mut().ok_or_else(|| meta.error("name the attachment first"))?.dependent = v;
                } else if meta.path.is_ident("service") {
                    let v = meta.value()?.parse::<LitStr>()?.value();
                    spec.as_mut().ok_or_else(|| meta.error("name the attachment first"))?.service = Some(v);
                } else if meta.path.is_ident("service_fn") {
                    let v = meta.value()?.parse::<Ident>()?;
                    spec.as_mut().ok_or_else(|| meta.error("name the attachment first"))?.service_fn = Some(v);
                } else if meta.path.is_ident("analyze") {
                    let v = meta.value()?.parse::<Ident>()?.to_string();
                    if !["later", "immediately", "lazily"].contains(&v.as_str()) {
                        return Err(meta.error("expected `analyze = later`, `immediately` or `lazily`"));
                    }
                    spec.as_mut().ok_or_else(|| meta.error("name the attachment first"))?.analyze = Some(v);
                } else if meta.path.is_ident("strict_loading") {
                    let val = if meta.input.peek(syn::Token![=]) { meta.value()?.parse::<syn::LitBool>()?.value() } else { true };
                    spec.as_mut().ok_or_else(|| meta.error("name the attachment first"))?.strict_loading = val;
                } else if meta.path.is_ident("variant") {
                    let mut variant_name: Option<String> = None;
                    let mut process: Option<String> = None;
                    let mut entries: Vec<(String, proc_macro2::TokenStream)> = Vec::new();
                    meta.parse_nested_meta(|vmeta| {
                        if variant_name.is_none() && !vmeta.input.peek(syn::Token![=]) {
                            let ident = vmeta.path.get_ident().ok_or_else(|| vmeta.error("expected variant name"))?;
                            variant_name = Some(ident.to_string());
                            return Ok(());
                        }
                        let key = vmeta.path.get_ident().ok_or_else(|| vmeta.error("expected transformation option name"))?.to_string();
                        if key == "process" {
                            let v = vmeta.value()?.parse::<Ident>()?.to_string();
                            if !["lazily", "later", "immediately"].contains(&v.as_str()) {
                                return Err(vmeta.error("expected `process = lazily`, `later` or `immediately`"));
                            }
                            process = Some(v);
                        } else if key == "preprocessed" {
                            let b = vmeta.value()?.parse::<syn::LitBool>()?.value();
                            process = Some(if b { "later".into() } else { "lazily".into() });
                        } else {
                            let expr = parse_json_expr(vmeta.value()?)?;
                            entries.push((key, expr));
                        }
                        Ok(())
                    })?;
                    let vname = variant_name.ok_or_else(|| meta.error("expected `variant(name, ...)`"))?;
                    spec.as_mut().ok_or_else(|| meta.error("name the attachment first"))?.variants.push(VariantSpec { name: vname, process, entries });
                } else if spec.is_none() {
                    let name = meta.path.get_ident().cloned().ok_or_else(|| meta.error("expected an attachment name"))?;
                    spec = Some(HasAttached {
                        name,
                        many,
                        dependent: "purge_later".into(),
                        service: None,
                        service_fn: None,
                        analyze: None,
                        strict_loading: false,
                        variants: Vec::new(),
                    });
                } else {
                    return Err(meta.error("expected `dependent`, `service`, `service_fn`, `analyze`, `strict_loading` or `variant(...)`"));
                }
                Ok(())
            })?;
            let spec = spec.ok_or_else(|| syn::Error::new_spanned(attr, "expected #[has_one_attached(name)] or #[has_many_attached(name)]"))?;
            if spec.service.is_some() && spec.service_fn.is_some() {
                return Err(syn::Error::new_spanned(attr, "specify either `service` or `service_fn`, not both"));
            }
            has_attached.push(spec);
        }
    }
    let param_key = cruet::to_snake_case(&model_name);

    let Data::Struct(data) = &input.data else {
        return Err(syn::Error::new_spanned(ident, "Model can only be derived for structs"));
    };
    let Fields::Named(fields) = &data.fields else {
        return Err(syn::Error::new_spanned(ident, "Model requires named fields"));
    };

    let mut belongs_to = vec![];
    let mut skipped = vec![];
    let mut transient = vec![];
    for f in &fields.named {
        for attr in f.attrs.iter().filter(|a| a.path().is_ident("nails")) {
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("skip") {
                    skipped.push(f.ident.clone().unwrap());
                    Ok(())
                } else if meta.path.is_ident("transient") {
                    let ident = f.ident.clone().unwrap();
                    skipped.push(ident.clone());
                    transient.push(ident);
                    Ok(())
                } else {
                    Err(meta.error("expected `skip` or `transient`"))
                }
            })?;
        }
        for attr in f.attrs.iter().filter(|a| a.path().is_ident("belongs_to")) {
            let mut assoc: Option<BelongsTo> = None;
            attr.parse_nested_meta(|meta| {
                let new = |model| BelongsTo { model, field: f.ident.clone().unwrap(), optional: false, counter_cache: None, touch: false };
                let polymorphic = assoc.as_ref().is_some_and(|a| a.model.is_none());
                if meta.path.is_ident("optional")
                    && let Some(assoc) = assoc.as_mut()
                {
                    assoc.optional = true;
                } else if meta.path.is_ident("counter_cache")
                    && !polymorphic
                    && let Some(assoc) = assoc.as_mut()
                {
                    let column = if meta.input.peek(syn::Token![=]) {
                        meta.value()?.parse::<LitStr>()?.value()
                    } else {
                        format!("{}_count", cruet::to_plural(&param_key))
                    };
                    assoc.counter_cache = Some(column);
                } else if meta.path.is_ident("touch")
                    && !polymorphic
                    && let Some(assoc) = assoc.as_mut()
                {
                    assoc.touch = true;
                } else if meta.path.is_ident("polymorphic") && assoc.is_none() {
                    assoc = Some(new(None));
                } else if assoc.is_none() {
                    assoc = Some(new(Some(meta.path.clone())));
                } else if polymorphic {
                    return Err(meta.error("expected `optional`"));
                } else {
                    return Err(meta.error("expected `optional`, `counter_cache` or `touch`"));
                }
                Ok(())
            })?;
            belongs_to.push(assoc.ok_or_else(|| syn::Error::new_spanned(attr, "expected #[belongs_to(Model)]"))?);
        }
    }

    let all: Vec<_> = fields.named.iter().map(|f| f.ident.clone().unwrap()).collect();
    for a in belongs_to.iter().filter(|a| a.model.is_none()) {
        let name = a.field.to_string();
        let Some(base) = name.strip_suffix("_id") else {
            return Err(syn::Error::new_spanned(&a.field, "a polymorphic belongs_to goes on a `<name>_id` field"));
        };
        if !all.iter().any(|f| *f == format!("{base}_type")) {
            return Err(syn::Error::new_spanned(&a.field, format!("a polymorphic belongs_to needs a `{base}_type: String` field")));
        }
    }
    if !all.iter().any(|f| f == RAW_FIELD) || !all.iter().any(|f| f == DIRTY_FIELD) {
        return Err(syn::Error::new_spanned(ident, "use `#[nails::model]` on the struct instead of `#[derive(Model)]`"));
    }
    if !all.iter().any(|f| f == "id") {
        return Err(syn::Error::new_spanned(ident, "Model requires an `id: i64` field"));
    }
    let stored: Vec<_> = all.iter().filter(|f| !skipped.contains(f)).collect();
    let stored_names: Vec<String> = stored.iter().map(ToString::to_string).collect();
    let columns: Vec<_> = stored.iter().copied().filter(|f| *f != "id").collect();
    let column_names: Vec<String> = columns.iter().map(ToString::to_string).collect();
    // With has_secure_password, `password` is assigned through `set_password`.
    let assignable: Vec<_> = skipped
        .iter()
        .filter(|f| *f != RAW_FIELD && *f != DIRTY_FIELD && *f != ATTACHMENTS_FIELD && !transient.contains(f) && !(has_secure_password && *f == "password"))
        .collect();
    let assignable_names: Vec<String> = assignable.iter().map(ToString::to_string).collect();
    let serialized: Vec<_> = stored.iter().copied().filter(|f| !(has_secure_password && *f == "password_digest")).collect();
    let serialized_names: Vec<String> = serialized.iter().map(ToString::to_string).collect();
    let field_count = serialized.len();

    if has_secure_password {
        let has = |list: &[&Ident], name: &str| list.iter().any(|f| *f == name);
        let skipped: Vec<_> = skipped.iter().collect();
        if !has(&columns, "password_digest") || !has(&skipped, "password") || !has(&skipped, "password_confirmation") {
            return Err(syn::Error::new_spanned(
                ident,
                "has_secure_password needs a `password_digest: String` field and `#[nails(skip)]` `password` and `password_confirmation: Option<String>` fields",
            ));
        }
    }

    for (field, _) in &enums {
        if !column_names.contains(&field.to_string()) {
            return Err(syn::Error::new_spanned(field, "an enum goes on a `String` column of this struct"));
        }
    }
    let enum_methods = enums.iter().map(|(field, values)| {
        let column = field.to_string();
        let constant = format_ident!("{}", cruet::to_plural(&column).to_uppercase());
        let methods = values.iter().map(|v| {
            let is = format_ident!("is_{}", v.value());
            let set = format_ident!("set_{}", v.value());
            let scope = format_ident!("{}", v.value());
            quote! {
                pub fn #is(&self) -> bool { self.#field == #v }
                pub fn #set(&mut self) { self.#field = #v.to_string(); }
                pub fn #scope() -> ::nails::Relation<Self> { ::nails::Relation::<Self>::new().where_eq(#column, #v) }
            }
        });
        quote! {
            pub const #constant: &'static [&'static str] = &[#(#values),*];
            #( #methods )*
        }
    });
    let enum_checks = enums.iter().map(|(field, values)| {
        let column = field.to_string();
        quote! { errors.validates_inclusion_of(#column, &self.#field, &[#(#values),*]); }
    });

    let has_created = all.iter().any(|f| f == "created_at");
    let has_updated = all.iter().any(|f| f == "updated_at");
    let touch_created = has_created.then(|| quote! { if creating { self.created_at = now; } });
    let touch_updated = has_updated.then(|| quote! { self.updated_at = now; });

    let assoc_name = |a: &HasMany| {
        let base = cruet::to_snake_case(&last_ident(&a.model));
        if a.one { base } else { cruet::to_plural(&base) }
    };

    // has_many / has_one / through: methods plus a typed Association constant.
    let has_many_methods = has_many.iter().map(|a| {
        let model = &a.model;
        let name = assoc_name(a);
        let method = format_ident!("{}", name);
        let constant = format_ident!("{}", name.to_uppercase());
        let fk = match &a.as_name {
            Some(as_name) => format!("{as_name}_id"),
            None => a.foreign_key.clone().unwrap_or_else(|| format!("{param_key}_id")),
        };
        let singular = cruet::to_snake_case(&last_ident(model));
        let add = format_ident!("add_{}", singular);
        let remove = format_ident!("remove_{}", singular);
        let ids = format_ident!("{}_ids", singular);
        let set_ids = format_ident!("set_{}_ids", singular);
        let order = a.order.as_ref().map(|o| quote! { .order(#o) });
        let set_type = a.as_name.as_ref().map(|as_name| {
            let type_column = format!("{as_name}_type");
            quote! { ::nails::Model::assign_attribute(record, #type_column, #model_name); }
        });
        let (scope, kind) = if let Some(as_name) = &a.as_name {
            let type_column = format!("{as_name}_type");
            let variant = if a.one {
                quote! { HasOneAs }
            } else {
                quote! { HasManyAs }
            };
            (
                quote! { .scoped(#fk, self.id).scoped_text(#type_column, #model_name) },
                quote! { ::nails::AssociationKind::#variant { foreign_key: #fk, type_column: #type_column, type_name: #model_name } },
            )
        } else {
            let variant = if a.one {
                quote! { HasOne }
            } else {
                quote! { HasMany }
            };
            (quote! { .scoped(#fk, self.id) }, quote! { ::nails::AssociationKind::#variant { foreign_key: #fk } })
        };
        if let Some(through) = &a.through {
            let target_key = format!("{}_id", cruet::to_snake_case(&last_ident(model)));
            let through_key = format!("{}_id", cruet::to_snake_case(&last_ident(through)));
            let one = a.one;
            let constant_def = quote! {
                pub const #constant: ::nails::Association<#ident, #model> = ::nails::Association::new(#name, ::nails::assoc::through(
                    <#through as ::nails::Model>::TABLE,
                    <#through as ::nails::Model>::COLUMNS,
                    #fk,
                    #target_key,
                    #through_key,
                    #one,
                )) #order;
            };
            if one {
                return quote! {
                    #constant_def

                    pub fn #method(&self) -> ::nails::Result<Option<#model>> {
                        Self::#constant.through_relation(self.id).first()
                    }
                };
            }
            return quote! {
                #constant_def

                /// `post.tags << tag`: creates the join record, saving `record` first if it's new.
                pub fn #add(&self, record: &mut #model) -> ::nails::Result<()> {
                    Self::#constant.check_join_table()?;
                    if self.id == 0 {
                        return Err(::nails::Error::Other(format!("can't add to the {} of an unsaved {}", #name, #model_name)));
                    }
                    if ::nails::Model::is_new_record(record) {
                        ::nails::Model::save(record)?;
                    }
                    let mut join = <#through as ::nails::Model>::new(&::nails::Params::default());
                    ::nails::Model::assign_attribute(&mut join, #fk, &self.id.to_string());
                    ::nails::Model::assign_attribute(&mut join, #target_key, &::nails::Model::id(record).to_string());
                    ::nails::Model::save(&mut join)
                }

                /// `post.tags.delete(tag)`: deletes the join records, not the tag.
                pub fn #remove(&self, record: &#model) -> ::nails::Result<()> {
                    Self::#constant.check_join_table()?;
                    ::nails::Relation::<#through>::new()
                        .where_eq(#fk, self.id)
                        .where_eq(#target_key, ::nails::Model::id(record))
                        .delete_all()
                        .map(|_| ())
                }

                /// `post.tag_ids`
                pub fn #ids(&self) -> ::nails::Result<Vec<i64>> {
                    self.#method().ids()
                }

                /// `post.tag_ids = [...]`: adds and removes join records to match.
                pub fn #set_ids(&self, ids: &[i64]) -> ::nails::Result<()> {
                    Self::#constant.check_join_table()?;
                    ::nails::transaction(|| {
                        let current = self.#ids()?;
                        let mut added: Vec<i64> = vec![];
                        for id in ids {
                            if !current.contains(id) && !added.contains(id) {
                                let mut record = <#model as ::nails::Model>::find(*id)?;
                                self.#add(&mut record)?;
                                added.push(*id);
                            }
                        }
                        let stale: Vec<i64> = current.into_iter().filter(|id| !ids.contains(id)).collect();
                        if !stale.is_empty() {
                            ::nails::Relation::<#through>::new().where_eq(#fk, self.id).where_in(#target_key, &stale).delete_all()?;
                        }
                        Ok(())
                    })
                }

                pub fn #method(&self) -> ::nails::Relation<#model> {
                    Self::#constant.through_relation(self.id)
                }
            };
        }
        if a.one {
            let build = format_ident!("build_{}", name);
            let create = format_ident!("create_{}", name);
            return quote! {
                pub const #constant: ::nails::Association<#ident, #model> = ::nails::Association::new(#name, #kind) #order;

                pub fn #method(&self) -> ::nails::Result<Option<#model>> {
                    Self::#constant.ordered(::nails::Relation::<#model>::new()) #scope .first()
                }

                pub fn #build(&self, attributes: &::nails::Params) -> #model {
                    ::nails::Relation::<#model>::new() #scope .build(attributes)
                }

                pub fn #create(&self, attributes: &::nails::Params) -> ::nails::Result<#model> {
                    ::nails::Relation::<#model>::new() #scope .create(attributes)
                }
            };
        }
        quote! {
            pub const #constant: ::nails::Association<#ident, #model> = ::nails::Association::new(#name, #kind) #order;

            pub fn #method(&self) -> ::nails::Relation<#model> {
                Self::#constant.ordered(::nails::Relation::<#model>::new()) #scope
            }

            /// `post.comments << comment`: points `record` at this record and saves it.
            pub fn #add(&self, record: &mut #model) -> ::nails::Result<()> {
                if self.id == 0 {
                    return Err(::nails::Error::Other(format!("can't add to the {} of an unsaved {}", #name, #model_name)));
                }
                ::nails::Model::assign_attribute(record, #fk, &self.id.to_string());
                #set_type
                ::nails::Model::save(record)
            }

            /// `post.comment_ids`
            pub fn #ids(&self) -> ::nails::Result<Vec<i64>> {
                self.#method().ids()
            }
        }
    });
    let dependents = has_many.iter().filter_map(|a| {
        let name = assoc_name(a);
        let method = format_ident!("{}", name);
        let constant = format_ident!("{}", name.to_uppercase());
        let one = a.one;
        let dependent = a.dependent.as_deref()?;
        if let Some(through) = &a.through {
            let fk = a.foreign_key.clone().unwrap_or_else(|| format!("{param_key}_id"));
            return Some(quote! {
                Self::#constant.check_join_table()?;
                ::nails::Relation::<#through>::new().where_eq(#fk, self.id).delete_all()?;
            });
        }
        Some(match (dependent, one) {
            ("destroy", true) => quote! {
                if let Some(child) = self.#method()? {
                    ::nails::Model::destroy(&child)?;
                }
            },
            ("destroy", false) => quote! {
                for child in self.#method().load()? {
                    ::nails::Model::destroy(&child)?;
                }
            },
            ("delete", _) => quote! {
                if let Some(child) = self.#method()? {
                    ::nails::Model::delete(&child)?;
                }
            },
            ("delete_all", _) => quote! { self.#method().delete_all()?; },
            ("nullify", _) => quote! { Self::#constant.nullify(self.id)?; },
            (restrict, _) => {
                let raise = restrict == "restrict_with_exception";
                let exists = if one {
                    quote! { self.#method()?.is_some() }
                } else {
                    quote! { self.#method().exists()? }
                };
                quote! {
                    if #exists {
                        return Err(::nails::assoc::delete_restriction(#name, #one, #raise));
                    }
                }
            }
        })
    });

    // belongs_to: comment.post() -> Result<Post>, plus Comment::POST
    let belongs_to_methods = belongs_to.iter().map(|a| {
        let field = &a.field;
        let name = field.to_string();
        let base = name.strip_suffix("_id").unwrap_or(&name).to_string();
        let method = format_ident!("{}", base);
        let Some(model) = &a.model else {
            let type_field = format_ident!("{}_type", base);
            let setter = format_ident!("set_{}", base);
            let constant = format_ident!("{}", base.to_uppercase());
            let type_column = format!("{base}_type");
            return quote! {
                pub const #constant: ::nails::Polymorphic<#ident> = ::nails::Polymorphic::new(#base, #name, #type_column, |r| (r.#type_field.as_str(), r.#field));

                /// The record this points at, when it is a `T`; `None` when
                /// it points at another type or at nothing.
                pub fn #method<T: ::nails::Model>(&self) -> ::nails::Result<Option<T>> {
                    if self.#type_field != <T as ::nails::Model>::MODEL_NAME {
                        return Ok(None);
                    }
                    ::nails::Relation::<T>::new().where_eq("id", self.#field).first()
                }

                /// Points this at `record`, setting both the id and the type.
                pub fn #setter<T: ::nails::Model>(&mut self, record: &T) {
                    self.#type_field = <T as ::nails::Model>::MODEL_NAME.to_string();
                    self.#field = ::nails::Model::id(record);
                }
            };
        };
        let constant = format_ident!("{}", base.to_uppercase());
        quote! {
            pub const #constant: ::nails::Association<#ident, #model> = ::nails::Association::belongs_to(#base, #name, |r| r.#field);

            pub fn #method(&self) -> ::nails::Result<#model> {
                <#model as ::nails::Model>::find(self.#field)
            }
        }
    });
    let belongs_to_syncs = belongs_to.iter().filter(|a| a.counter_cache.is_some() || a.touch).map(|a| {
        let model = &a.model;
        let name = a.field.to_string();
        let counter_cache = if let Some(column) = &a.counter_cache {
            quote! { Some(#column) }
        } else {
            quote! { None }
        };
        let touch = a.touch;
        quote! { ::nails::record::sync_belongs_to::<Self, #model>(self, #name, #counter_cache, #touch, write)?; }
    });
    let counter_caches = belongs_to.iter().filter_map(|a| {
        let column = a.counter_cache.as_ref()?;
        let name = a.field.to_string();
        Some(quote! { (#name, #column) })
    });
    let belongs_to_checks = belongs_to.iter().filter(|a| !a.optional).map(|a| {
        let field = &a.field;
        let name = field.to_string();
        let attr = name.strip_suffix("_id").unwrap_or(&name).to_string();
        let message = "must exist";
        let Some(model) = &a.model else {
            let type_field = format_ident!("{}_type", attr);
            return quote! {
                if !::nails::record::polymorphic_record_exists(&self.#type_field, self.#field) {
                    errors.add(#attr, #message);
                }
            };
        };
        quote! {
            if !<#model as ::nails::Model>::exists(self.#field).unwrap_or(false) {
                errors.add(#attr, #message);
            }
        }
    });

    let set_password_arm = has_secure_password.then(|| {
        quote! {
            "password" => {
                self.set_password(value);
                true
            }
        }
    });
    let secure_password_checks = has_secure_password.then(|| {
        quote! {
            if self.password_digest.is_empty() {
                errors.add("password", "can't be blank");
            }
            if let Some(password) = &self.password {
                if password.len() > ::nails::secure_password::MAX_PASSWORD_BYTES {
                    errors.add("password", format!("is too long (maximum is {} bytes)", ::nails::secure_password::MAX_PASSWORD_BYTES));
                }
                errors.validates_confirmation_of("password", password, self.password_confirmation.as_deref());
            }
        }
    });
    let secure_password_methods = has_secure_password.then(|| {
        quote! {
            /// `user.password = "..."`: keeps the password for validation and
            /// stores its bcrypt digest. A blank password is ignored, so an
            /// edit form left empty keeps the current one.
            pub fn set_password(&mut self, password: &str) {
                if password.is_empty() {
                    return;
                }
                self.password_digest = ::nails::secure_password::digest(password);
                self.password = Some(password.to_string());
            }

            /// `user.authenticate(password)`: whether `password` matches the
            /// stored digest, compared in constant time.
            pub fn authenticate(&self, password: &str) -> bool {
                ::nails::secure_password::verify(password, &self.password_digest)
            }

            /// `User.authenticate_by(email_address:, password:)`: the record
            /// whose `column` is `value`, if `password` matches it. When no
            /// record matches it still hashes `password`, so response times
            /// don't reveal which values exist.
            pub fn authenticate_by(column: &str, value: impl ::nails::db::ToValue, password: &str) -> ::nails::Result<Option<Self>> {
                match <Self as ::nails::Model>::find_by(column, value)? {
                    Some(record) => Ok(record.authenticate(password).then_some(record)),
                    None => {
                        ::nails::secure_password::digest(password);
                        Ok(None)
                    }
                }
            }

            /// `user.password_reset_token`
            pub fn password_reset_token(&self) -> String {
                ::nails::token::generate(self, "password_reset", ::nails::secure_password::RESET_TOKEN_EXPIRES_IN, &self.password_digest)
            }

            /// `User.find_by_password_reset_token(token)`: the user, unless the
            /// token is forged, expired or from before the password last changed.
            pub fn find_by_password_reset_token(token: &str) -> ::nails::Result<Option<Self>> {
                ::nails::token::find_by_token("password_reset", token, |record: &Self| Some(record.password_digest.clone()))
            }
        }
    });

    let default_order = if let Some(order) = &default_order {
        quote! { Some(#order) }
    } else {
        quote! { None }
    };

    let cache_version_body = if has_updated {
        quote! { ::nails::record::model_cache_version_from(self, &::nails::record::to_value(&self.updated_at)) }
    } else {
        quote! { ::std::option::Option::None }
    };

    let has_attachments = !has_attached.is_empty();
    let attached_model_hooks = has_attachments.then(|| {
        quote! {
            fn has_pending_attachment_changes(&self) -> bool {
                !self.__nails_attachments.is_empty()
            }

            fn analyze_attachments(&mut self) -> ::nails::Result<()> {
                ::nails_storage::__private::analyze_all(self)
            }

            fn save_attachments(&mut self) -> ::nails::Result<()> {
                ::nails_storage::__private::save_all(self)
            }

            fn take_pending_attachment_uploads(&mut self) -> Option<Box<dyn FnOnce() -> ::nails::Result<()>>> {
                ::nails_storage::__private::take_uploads(self)
            }

            fn upload_pending_attachments(&mut self) -> ::nails::Result<()> {
                ::nails_storage::__private::upload_pending(self)
            }

            fn assign_uploaded_files(&mut self, attributes: &::nails::Params) {
                ::nails_storage::__private::assign_from_params(self, attributes);
            }
        }
    });
    let attached_destroy = has_attachments.then(|| quote! { ::nails_storage::__private::destroy_all_attachments(self)?; });
    let attached_trait_and_methods = has_attachments.then(|| {
        let reflection_builders = has_attached.iter().map(|a| {
            let name_str = a.name.to_string();
            let macro_kind = if a.many {
                quote! { ::nails_storage::AttachmentMacro::HasManyAttached }
            } else {
                quote! { ::nails_storage::AttachmentMacro::HasOneAttached }
            };
            let dependent = match a.dependent.as_str() {
                "purge" => quote! { ::nails_storage::AttachmentDependent::Purge },
                "none" => quote! { ::nails_storage::AttachmentDependent::None },
                _ => quote! { ::nails_storage::AttachmentDependent::PurgeLater },
            };
            let service = if let Some(s) = &a.service {
                quote! { Some(#s.to_string()) }
            } else {
                quote! { None }
            };
            let analyze = match a.analyze.as_deref() {
                Some("immediately") => quote! { Some(::nails_storage::AnalyzeMode::Immediately) },
                Some("later") => quote! { Some(::nails_storage::AnalyzeMode::Later) },
                Some("lazily") => quote! { Some(::nails_storage::AnalyzeMode::Lazily) },
                _ => quote! { None },
            };
            let strict_loading = a.strict_loading;
            let variant_adds = a.variants.iter().map(|v| {
                let vname = &v.name;
                let process = match v.process.as_deref() {
                    Some("immediately") => quote! { ::nails_storage::ProcessMode::Immediately },
                    Some("later") => quote! { ::nails_storage::ProcessMode::Later },
                    _ => quote! { ::nails_storage::ProcessMode::Lazily },
                };
                let sets = v.entries.iter().map(|(k, val)| {
                    quote! { t.set(#k, #val); }
                });
                quote! {
                    {
                        let mut t = ::nails_storage::Transformations::new();
                        #( #sets )*
                        r.add_variant(#vname, ::nails_storage::NamedVariant::new(t, #process));
                    }
                }
            });
            quote! {
                {
                    let mut r = ::nails_storage::AttachmentReflection::new(
                        #model_name,
                        #name_str,
                        #macro_kind,
                        #dependent,
                        #service,
                        #analyze,
                        #strict_loading,
                    );
                    r.set_table(<Self as ::nails::Model>::TABLE);
                    #( #variant_adds )*
                    r
                }
            }
        });

        let service_arms = has_attached.iter().filter_map(|a| {
            let name_str = a.name.to_string();
            if let Some(fn_ident) = &a.service_fn {
                Some(quote! {
                    #name_str => Ok(::nails_storage::__private::into_optional_service_name(self.#fn_ident())),
                })
            } else {
                a.service.as_ref().map(|svc| {
                    quote! {
                        #name_str => Ok(Some(#svc.to_string())),
                    }
                })
            }
        });

        let methods = has_attached.iter().map(|a| {
            let name = &a.name;
            let name_str = name.to_string();
            let ref_method = format_ident!("{}_ref", name);
            let setter = format_ident!("set_{}", name);
            let with_attached = format_ident!("with_attached_{}", name);
            let preload_const = format_ident!("WITH_ATTACHED_{}", name_str.to_uppercase());
            if a.many {
                let attachments_method = format_ident!("{}_attachments", name);
                let blobs_method = format_ident!("{}_blobs", name);
                quote! {
                    pub const #preload_const: ::nails_storage::WithAttachedMany<Self> = ::nails_storage::WithAttachedMany::new(#name_str);

                    pub fn #with_attached() -> ::nails::Relation<Self> {
                        <Self as ::nails::Model>::query().includes(Self::#preload_const)
                    }

                    pub fn #name(&mut self) -> ::nails_storage::AttachedMany<'_, Self> {
                        ::nails_storage::AttachedMany::new(#name_str, self)
                    }

                    pub fn #ref_method(&self) -> ::nails_storage::AttachedManyRef<'_, Self> {
                        ::nails_storage::AttachedManyRef::new(#name_str, self)
                    }

                    pub fn #setter<I, T>(&mut self, attachables: I)
                    where
                        I: IntoIterator<Item = T>,
                        T: Into<::nails_storage::AttachableInput>,
                    {
                        let list: Vec<::nails_storage::AttachableInput> = attachables.into_iter().map(Into::into).collect();
                        ::nails_storage::__private::set_many(self, #name_str, list);
                    }

                    pub fn #attachments_method(&self) -> ::nails::Result<Vec<::nails_storage::Attachment>> {
                        ::nails_storage::__private::load_attachments(self, #name_str)
                    }

                    pub fn #blobs_method(&self) -> ::nails::Result<Vec<::nails_storage::Blob>> {
                        ::nails_storage::__private::load_blobs(self, #name_str)
                    }
                }
            } else {
                let attachment_method = format_ident!("{}_attachment", name);
                let blob_method = format_ident!("{}_blob", name);
                quote! {
                    pub const #preload_const: ::nails_storage::WithAttachedOne<Self> = ::nails_storage::WithAttachedOne::new(#name_str);

                    pub fn #with_attached() -> ::nails::Relation<Self> {
                        <Self as ::nails::Model>::query().includes(Self::#preload_const)
                    }

                    pub fn #name(&mut self) -> ::nails_storage::AttachedOne<'_, Self> {
                        ::nails_storage::AttachedOne::new(#name_str, self)
                    }

                    pub fn #ref_method(&self) -> ::nails_storage::AttachedOneRef<'_, Self> {
                        ::nails_storage::AttachedOneRef::new(#name_str, self)
                    }

                    pub fn #setter(&mut self, attachable: impl Into<::nails_storage::AttachableInput>) {
                        ::nails_storage::__private::set_one(self, #name_str, attachable.into());
                    }

                    pub fn #attachment_method(&self) -> ::nails::Result<Option<::nails_storage::Attachment>> {
                        ::nails_storage::__private::load_attachment(self, #name_str)
                    }

                    pub fn #blob_method(&self) -> ::nails::Result<Option<::nails_storage::Blob>> {
                        ::nails_storage::__private::load_blob(self, #name_str)
                    }
                }
            }
        });

        quote! {
            impl ::nails_storage::HasAttachments for #ident {
                fn attachment_changes(&self) -> &::nails_storage::__private::AttachmentChanges {
                    &self.__nails_attachments
                }

                fn attachment_changes_mut(&mut self) -> &mut ::nails_storage::__private::AttachmentChanges {
                    &mut self.__nails_attachments
                }

                fn attachment_reflections() -> Vec<::nails_storage::AttachmentReflection> {
                    vec![ #( #reflection_builders ),* ]
                }

                fn resolve_service_name(&self, name: &str) -> ::nails::Result<Option<String>> {
                    match name {
                        #( #service_arms )*
                        _ => Ok(None),
                    }
                }
            }

            ::nails_storage::__private::inventory::submit! {
                ::nails_storage::__private::ModelReflectionRegistration {
                    build: <#ident as ::nails_storage::HasAttachments>::attachment_reflections,
                }
            }

            impl #ident {
                pub fn reflect_on_all_attachments() -> Vec<::nails_storage::AttachmentReflection> {
                    <Self as ::nails_storage::HasAttachments>::attachment_reflections()
                }

                pub fn reflect_on_attachment(name: &str) -> Option<::nails_storage::AttachmentReflection> {
                    Self::reflect_on_all_attachments().into_iter().find(|r| r.name == name)
                }

                #( #methods )*
            }
        }
    });

    let callbacks_impl = (!has_callbacks).then(|| quote! { impl ::nails::Callbacks for #ident {} });

    Ok(quote! {
        impl ::nails::Model for #ident {
            const TABLE: &'static str = #table;
            const MODEL_NAME: &'static str = #model_name;
            const PARAM_KEY: &'static str = #param_key;
            const COLUMNS: &'static [&'static str] = &[#(#column_names),*];
            const HAS_CALLBACKS: bool = #has_callbacks;
            const COUNTER_CACHES: &'static [(&'static str, &'static str)] = &[#(#counter_caches),*];
            const DEFAULT_ORDER: Option<&'static str> = #default_order;

            fn id(&self) -> i64 { self.id }
            fn set_id(&mut self, id: i64) { self.id = id; }

            fn from_row(row: &::nails::db::Row) -> ::nails::Result<Self> {
                let mut record = Self { #( #stored: row.get(#stored_names)?, )* #( #skipped: ::std::default::Default::default(), )* };
                record.__nails_dirty = ::nails::record::Dirty::loaded(::nails::Model::values(&record));
                Ok(record)
            }

            fn dirty(&self) -> &::nails::record::Dirty { &self.__nails_dirty }
            fn dirty_mut(&mut self) -> &mut ::nails::record::Dirty { &mut self.__nails_dirty }

            fn values(&self) -> Vec<::nails::db::Value> {
                vec![ #( ::nails::record::to_value(&self.#columns) ),* ]
            }

            fn assign_attribute(&mut self, name: &str, value: &str) -> bool {
                match name {
                    #set_password_arm
                    #( #column_names => {
                        self.__nails_raw.cast(&mut self.#columns, #column_names, value);
                        true
                    } )*
                    #( #assignable_names => {
                        self.__nails_raw.cast(&mut self.#assignable, #assignable_names, value);
                        true
                    } )*
                    _ => false,
                }
            }

            #[allow(unused_variables)]
            fn set_timestamps(&mut self, now: ::nails::DateTime, creating: bool) {
                #touch_created
                #touch_updated
            }

            #[allow(unused_variables)]
            fn set_value(&mut self, column: &str, value: &::nails::db::Value) -> ::nails::Result<()> {
                match column {
                    #( #column_names => {
                        self.#columns = ::nails::db::FromValue::from_value(value).map_err(|e| ::nails::Error::Database(format!("{column}: {e}")))?;
                    } )*
                    _ => return Err(::nails::Error::UnknownAttributeReference(format!("unknown attribute '{column}' for {}", #model_name))),
                }
                Ok(())
            }

            #[allow(unused_variables)]
            fn validate_derived(&self, errors: &mut ::nails::Errors) {
                self.__nails_raw.validate(errors);
                #( #belongs_to_checks )*
                #( #enum_checks )*
                #secure_password_checks
            }

            fn destroy_dependents(&self) -> ::nails::Result<()> {
                #( #dependents )*
                #attached_destroy
                Ok(())
            }

            #[allow(unused_variables)]
            fn sync_belongs_to(&self, write: ::nails::record::Write) -> ::nails::Result<()> {
                #( #belongs_to_syncs )*
                Ok(())
            }

            #attached_model_hooks
        }

        impl #ident {
            #( #has_many_methods )*
            #( #belongs_to_methods )*
            #( #enum_methods )*
            #secure_password_methods
        }

        #attached_trait_and_methods

        #callbacks_impl

        impl ::nails::ToParam for #ident {
            fn to_param(&self) -> String { self.id.to_string() }
        }

        impl ::nails::cable::Broadcastable for #ident {
            fn to_broadcasting_param(&self) -> String {
                format!("{}:{}", <Self as ::nails::Model>::MODEL_NAME, self.id)
            }
        }

        impl ::nails::CacheKey for #ident {
            fn cache_key(&self) -> String {
                ::nails::record::model_cache_key(self)
            }

            fn cache_version(&self) -> Option<String> {
                #cache_version_body
            }
        }

        impl ::nails::__private::serde::Serialize for #ident {
            fn serialize<S: ::nails::__private::serde::Serializer>(&self, serializer: S) -> ::std::result::Result<S::Ok, S::Error> {
                use ::nails::__private::serde::ser::SerializeStruct;
                let raw = self.__nails_raw.for_forms();
                let view = ::nails::record::serializing_for_view();
                let cache_version = if view { <Self as ::nails::CacheKey>::cache_version(self) } else { ::std::option::Option::None };
                let view_fields = if view { 3 + usize::from(cache_version.is_some()) } else { 0 };
                let mut state = serializer.serialize_struct(#model_name, #field_count + usize::from(raw.is_some()) + view_fields)?;
                #( state.serialize_field(#serialized_names, &self.#serialized)?; )*
                if let Some(raw) = raw {
                    state.serialize_field(#RAW_FIELD, raw)?;
                }
                if view {
                    state.serialize_field(#MODEL_FIELD, #param_key)?;
                    state.serialize_field(#MODEL_NAME_FIELD, #model_name)?;
                    state.serialize_field(#CACHE_KEY_FIELD, &::nails::record::model_cache_key(self))?;
                    if let Some(ref version) = cache_version {
                        state.serialize_field(#CACHE_VERSION_FIELD, version)?;
                    }
                }
                state.end()
            }
        }
    })
}

/// Turns an inherent `impl MyChannel { ... }` block into a `nails::Channel`
/// implementation with Rails-style action dispatch.
///
/// - Lifecycle methods (`name`, `before_subscribe`, `subscribed`, `after_subscribe`,
///   `before_unsubscribe`, `unsubscribed`, `after_unsubscribe`, `perform`, `receive`,
///   `rescue_from`, `periodic_timers`) are placed into `impl ::nails::Channel for MyChannel`.
/// - `pub fn` methods taking `(&mut self, ctx: &mut ChannelCtx)` or
///   `(&mut self, data: T, ctx: &mut ChannelCtx)` are automatically wired into
///   `Channel::perform`. `T` may be `ActionData`, `Params`, `Json`/`serde_json::Value`,
///   or any `serde::Deserialize` struct (parsed via `data.parse()?`).
/// - Private `fn` / `pub(crate) fn` helpers stay private inherent methods and are
///   never callable by WebSocket clients.
/// - `#[periodically(every = "30s")]` (or `every = 30`, `every = 0.5`, or
///   `every = Duration::from_secs(30)`) on a method taking `(&mut self, ctx: &mut ChannelCtx)`
///   wires it into `Channel::periodic_timers()`.
/// - Optional `#[nails::channel(name = "Custom::WireNameChannel")]` overrides `Channel::name()`.
#[proc_macro_attribute]
pub fn channel(attr: TokenStream, item: TokenStream) -> TokenStream {
    let item_impl = parse_macro_input!(item as syn::ItemImpl);
    match expand_channel(attr, item_impl) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

const CHANNEL_TRAIT_METHODS: &[&str] = &[
    "name",
    "before_subscribe",
    "subscribed",
    "after_subscribe",
    "before_unsubscribe",
    "unsubscribed",
    "after_unsubscribe",
    "perform",
    "receive",
    "rescue_from",
    "periodic_timers",
];

enum CtxParamKind {
    MutChannelCtx,
    ImmChannelCtx,
    Other,
}

fn unwrap_type_groups(mut ty: &syn::Type) -> &syn::Type {
    loop {
        match ty {
            syn::Type::Group(g) => ty = &g.elem,
            syn::Type::Paren(p) => ty = &p.elem,
            _ => return ty,
        }
    }
}

fn last_type_ident(ty: &syn::Type) -> Option<String> {
    match unwrap_type_groups(ty) {
        syn::Type::Path(p) => p.path.segments.last().map(|s| s.ident.to_string()),
        _ => None,
    }
}

fn classify_ctx_param(ty: &syn::Type) -> CtxParamKind {
    match unwrap_type_groups(ty) {
        syn::Type::Reference(r) if last_type_ident(&r.elem).as_deref() == Some("ChannelCtx") => {
            if r.mutability.is_some() {
                CtxParamKind::MutChannelCtx
            } else {
                CtxParamKind::ImmChannelCtx
            }
        }
        _ => CtxParamKind::Other,
    }
}

fn parse_duration_literal_str(raw: &str) -> std::result::Result<proc_macro2::TokenStream, String> {
    let trimmed = raw.trim();
    let split_idx = trimmed.find(|c: char| !(c.is_ascii_digit() || c == '.' || c == '_')).unwrap_or(trimmed.len());
    let num_str: String = trimmed[..split_idx].chars().filter(|&c| c != '_').collect();
    let unit = trimmed[split_idx..].trim().to_ascii_lowercase();
    if num_str.is_empty() {
        return Err(format!("expected a positive duration like \"30s\", \"500ms\", \"5m\", or \"1h\", got {raw:?}"));
    }
    let multiplier = match unit.as_str() {
        "ms" | "msec" | "msecs" | "millisecond" | "milliseconds" => 0.001,
        "" | "s" | "sec" | "secs" | "second" | "seconds" => 1.0,
        "m" | "min" | "mins" | "minute" | "minutes" => 60.0,
        "h" | "hr" | "hrs" | "hour" | "hours" => 3600.0,
        _ => return Err(format!("unknown duration unit {unit:?} in {raw:?}; use ms, s, m, or h")),
    };
    let amount: f64 = num_str.parse().map_err(|_| format!("invalid duration number in {raw:?}"))?;
    let secs = amount * multiplier;
    if !secs.is_finite() || secs <= 0.0 {
        return Err(format!("periodic timer interval must be positive, got {raw:?}"));
    }
    if secs.fract() == 0.0 && secs <= u64::MAX as f64 {
        let whole = secs as u64;
        Ok(quote! { ::std::time::Duration::from_secs(#whole) })
    } else {
        Ok(quote! { ::std::time::Duration::from_secs_f64(#secs) })
    }
}

fn parse_periodically_attr(attr: &syn::Attribute) -> syn::Result<proc_macro2::TokenStream> {
    let mut every_expr: Option<syn::Expr> = None;
    attr.parse_nested_meta(|meta| {
        if meta.path.is_ident("every") {
            every_expr = Some(meta.value()?.parse::<syn::Expr>()?);
            Ok(())
        } else {
            Err(meta.error("expected `every = ...`"))
        }
    })?;
    let expr = every_expr.ok_or_else(|| syn::Error::new_spanned(attr, "expected `#[periodically(every = ...)]`"))?;
    match &expr {
        syn::Expr::Lit(expr_lit) => match &expr_lit.lit {
            syn::Lit::Str(s) => parse_duration_literal_str(&s.value()).map_err(|msg| syn::Error::new_spanned(s, msg)),
            syn::Lit::Int(i) => {
                let secs: u64 = i.base10_parse()?;
                if secs == 0 {
                    return Err(syn::Error::new_spanned(i, "periodic timer interval must be positive"));
                }
                Ok(quote! { ::std::time::Duration::from_secs(#secs) })
            }
            syn::Lit::Float(f) => {
                let secs: f64 = f.base10_parse()?;
                if !secs.is_finite() || secs <= 0.0 {
                    return Err(syn::Error::new_spanned(f, "periodic timer interval must be positive"));
                }
                Ok(quote! { ::std::time::Duration::from_secs_f64(#secs) })
            }
            other => Err(syn::Error::new_spanned(other, "expected a duration string (\"30s\"), positive number of seconds, or `Duration` expression")),
        },
        _ => Ok(quote! { #expr }),
    }
}

fn expand_channel(attr: TokenStream, item_impl: syn::ItemImpl) -> syn::Result<proc_macro2::TokenStream> {
    let mut custom_name: Option<LitStr> = None;
    if !attr.is_empty() {
        let parser = syn::meta::parser(|meta| {
            if meta.path.is_ident("name") {
                custom_name = Some(meta.value()?.parse::<LitStr>()?);
                Ok(())
            } else {
                Err(meta.error("expected `name = \"...\"`"))
            }
        });
        parser.parse(attr)?;
    }

    if let Some((trait_path, _)) = &item_impl.trait_ {
        return Err(syn::Error::new_spanned(trait_path, "#[nails::channel] must be applied to an inherent `impl MyChannel { ... }` block, not a trait impl"));
    }

    let mut trait_methods: Vec<syn::ImplItemFn> = Vec::new();
    let mut inherent_items: Vec<syn::ImplItem> = Vec::new();
    let mut action_arms: Vec<proc_macro2::TokenStream> = Vec::new();
    let mut periodic_entries: Vec<(Vec<syn::Attribute>, proc_macro2::TokenStream, Ident)> = Vec::new();
    let mut has_explicit_perform = false;
    let mut has_explicit_name = false;
    let mut has_explicit_periodic_timers = false;

    for item in item_impl.items {
        let syn::ImplItem::Fn(mut method) = item else {
            inherent_items.push(item);
            continue;
        };

        // Extract any `#[periodically(every = ...)]` attributes on this method.
        let mut method_timers: Vec<proc_macro2::TokenStream> = Vec::new();
        let mut remaining_attrs: Vec<syn::Attribute> = Vec::with_capacity(method.attrs.len());
        let mut cfg_attrs: Vec<syn::Attribute> = Vec::new();
        for a in method.attrs {
            if a.path().is_ident("periodically") {
                method_timers.push(parse_periodically_attr(&a)?);
            } else {
                if a.path().is_ident("cfg") {
                    cfg_attrs.push(a.clone());
                }
                remaining_attrs.push(a);
            }
        }
        method.attrs = remaining_attrs;

        let fn_name = method.sig.ident.to_string();
        if CHANNEL_TRAIT_METHODS.contains(&fn_name.as_str()) {
            if !method_timers.is_empty() {
                return Err(syn::Error::new_spanned(&method.sig, "`#[periodically(...)]` cannot be placed on a `Channel` lifecycle method"));
            }
            if fn_name == "perform" {
                has_explicit_perform = true;
            } else if fn_name == "name" {
                has_explicit_name = true;
            } else if fn_name == "periodic_timers" {
                has_explicit_periodic_timers = true;
            }
            method.vis = syn::Visibility::Inherited;
            trait_methods.push(method);
            continue;
        }

        if !method_timers.is_empty() {
            let valid_recv = matches!(method.sig.inputs.first(), Some(syn::FnArg::Receiver(r)) if matches!(r.kind, syn::ReceiverKind::Reference(..)));
            let typed_args: Vec<&syn::PatType> = method
                .sig
                .inputs
                .iter()
                .skip(1)
                .filter_map(|arg| match arg {
                    syn::FnArg::Typed(pat_type) => Some(pat_type),
                    syn::FnArg::Receiver(_) => None,
                })
                .collect();
            let valid_ctx = typed_args.len() == 1 && matches!(classify_ctx_param(&typed_args[0].ty), CtxParamKind::MutChannelCtx);
            if !valid_recv || !valid_ctx {
                return Err(syn::Error::new_spanned(
                    &method.sig,
                    "`#[periodically(...)]` methods must take `(&mut self, ctx: &mut ChannelCtx)` or `(&self, ctx: &mut ChannelCtx)`",
                ));
            }
            for dur in method_timers {
                periodic_entries.push((cfg_attrs.clone(), dur, method.sig.ident.clone()));
            }
        }

        if matches!(method.vis, syn::Visibility::Public(_))
            && let Some(syn::FnArg::Receiver(recv)) = method.sig.inputs.first()
        {
            let typed_args: Vec<&syn::PatType> = method
                .sig
                .inputs
                .iter()
                .skip(1)
                .filter_map(|arg| match arg {
                    syn::FnArg::Typed(pat_type) => Some(pat_type),
                    syn::FnArg::Receiver(_) => None,
                })
                .collect();

            if let Some(last) = typed_args.last() {
                match classify_ctx_param(&last.ty) {
                    CtxParamKind::ImmChannelCtx => {
                        return Err(syn::Error::new_spanned(last, "#[nails::channel] action methods must take `ctx: &mut ChannelCtx`"));
                    }
                    CtxParamKind::MutChannelCtx => {
                        if !matches!(recv.kind, syn::ReceiverKind::Reference(..)) {
                            return Err(syn::Error::new_spanned(recv, "#[nails::channel] action methods must take `&mut self` or `&self`"));
                        }
                        let ident = &method.sig.ident;
                        match typed_args.len() {
                            1 => {
                                action_arms.push(quote! { #(#cfg_attrs)* #fn_name => self.#ident(ctx), });
                            }
                            2 => {
                                let data_ty = &typed_args[0].ty;
                                let arg_expr = match last_type_ident(data_ty).as_deref() {
                                    Some("ActionData") => quote! { data },
                                    Some("Json" | "Value") => quote! { data.into_json() },
                                    Some("Params") => quote! { data.to_params() },
                                    _ => quote! { data.parse()? },
                                };
                                action_arms.push(quote! { #(#cfg_attrs)* #fn_name => self.#ident(#arg_expr, ctx), });
                            }
                            _ => {
                                return Err(syn::Error::new_spanned(
                                    &method.sig,
                                    "#[nails::channel] action methods take `(&mut self, ctx: &mut ChannelCtx)` or `(&mut self, data: T, ctx: &mut ChannelCtx)`",
                                ));
                            }
                        }
                    }
                    CtxParamKind::Other => {
                        if typed_args.iter().any(|a| last_type_ident(&a.ty).as_deref() == Some("ActionData")) {
                            return Err(syn::Error::new_spanned(
                                &method.sig,
                                "#[nails::channel] action methods taking `ActionData` must also take `ctx: &mut ChannelCtx` as their final parameter",
                            ));
                        }
                    }
                }
            }
        }

        inherent_items.push(syn::ImplItem::Fn(method));
    }

    if has_explicit_perform && !action_arms.is_empty() {
        return Err(syn::Error::new_spanned(&item_impl.self_ty, "cannot combine explicit `fn perform` with `pub fn` action methods in #[nails::channel]"));
    }
    if has_explicit_name && custom_name.is_some() {
        return Err(syn::Error::new_spanned(&item_impl.self_ty, "cannot specify both `#[nails::channel(name = \"...\")]` and `fn name()`"));
    }
    if has_explicit_periodic_timers && !periodic_entries.is_empty() {
        return Err(syn::Error::new_spanned(&item_impl.self_ty, "cannot combine `#[periodically(...)]` attributes with explicit `fn periodic_timers()`"));
    }

    let attrs = &item_impl.attrs;
    let self_ty = &item_impl.self_ty;
    let (impl_generics, _, where_clause) = item_impl.generics.split_for_impl();

    let name_fn = custom_name.map(|lit| {
        quote! {
            fn name() -> &'static str {
                #lit
            }
        }
    });

    let perform_fn = (!action_arms.is_empty()).then(|| {
        quote! {
            fn perform(&mut self, action: &str, data: ::nails::ActionData, ctx: &mut ::nails::ChannelCtx) -> ::nails::Result<()> {
                let _ = (&data, &ctx);
                match action {
                    #(#action_arms)*
                    other => ::std::result::Result::Err(::nails::Error::Cable(::nails::CableError::UnknownAction(other.to_string()))),
                }
            }
        }
    });

    let periodic_timers_fn = (!periodic_entries.is_empty()).then(|| {
        let pushes = periodic_entries.iter().map(|(cfg_attrs, dur, ident)| {
            quote! {
                #(#cfg_attrs)*
                timers.push(::nails::PeriodicTimer::every(#dur, |ch: &mut Self, ctx: &mut ::nails::ChannelCtx| ch.#ident(ctx)));
            }
        });
        quote! {
            fn periodic_timers() -> ::std::vec::Vec<::nails::PeriodicTimer<Self>> {
                #[allow(unused_mut)]
                let mut timers = ::std::vec::Vec::new();
                #(#pushes)*
                timers
            }
        }
    });

    let inherent_impl = (!inherent_items.is_empty()).then(|| {
        quote! {
            #[allow(clippy::unused_self)]
            #(#attrs)*
            impl #impl_generics #self_ty #where_clause {
                #(#inherent_items)*
            }
        }
    });

    let trait_attrs = inherent_items.is_empty().then(|| quote! { #(#attrs)* });

    Ok(quote! {
        #inherent_impl

        #trait_attrs
        impl #impl_generics ::nails::Channel for #self_ty #where_clause {
            #name_fn
            #(#trait_methods)*
            #perform_fn
            #periodic_timers_fn
        }
    })
}

/// Implements `nails::Mailer` from an inherent `impl MyMailer { ... }` block,
/// turning `pub fn <action>(&mut self, args..., ctx: &mut MailerCtx) -> Mail | Result<Mail> | Option<Mail> | Result<Option<Mail>>`
/// into typed `MyMailer::<action>(args...) -> MessageDelivery` and
/// `MyMailer::with(params).<action>(args...) -> MessageDelivery` entry points
/// plus a generated `Mailer::dispatch` implementation.
#[proc_macro_attribute]
pub fn mailer(attr: TokenStream, item: TokenStream) -> TokenStream {
    let item_impl = parse_macro_input!(item as syn::ItemImpl);
    match expand_mailer(attr, item_impl) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

const MAILER_TRAIT_METHODS: &[&str] = &[
    "class_name",
    "mailer_path",
    "default_headers",
    "layout",
    "deliver_later_queue_name",
    "delivery_method",
    "before_action",
    "around_action",
    "after_action",
    "before_deliver",
    "around_deliver",
    "after_deliver",
    "rescue_from",
    "dispatch",
];

fn is_mut_mailer_ctx(ty: &syn::Type) -> Option<bool> {
    match unwrap_type_groups(ty) {
        syn::Type::Reference(r) if last_type_ident(&r.elem).as_deref() == Some("MailerCtx") => Some(r.mutability.is_some()),
        _ => None,
    }
}

fn expand_mailer(attr: TokenStream, item_impl: syn::ItemImpl) -> syn::Result<proc_macro2::TokenStream> {
    let mut custom_name: Option<LitStr> = None;
    if !attr.is_empty() {
        let parser = syn::meta::parser(|meta| {
            if meta.path.is_ident("name") {
                custom_name = Some(meta.value()?.parse::<LitStr>()?);
                Ok(())
            } else {
                Err(meta.error("expected `name = \"...\"`"))
            }
        });
        parser.parse(attr)?;
    }

    if let Some((trait_path, _)) = &item_impl.trait_ {
        return Err(syn::Error::new_spanned(trait_path, "#[nails::mailer] must be applied to an inherent `impl MyMailer { ... }` block, not a trait impl"));
    }
    if !item_impl.generics.params.is_empty() {
        return Err(syn::Error::new_spanned(&item_impl.generics, "#[nails::mailer] does not support generic mailer impl blocks"));
    }

    let self_ty = item_impl.self_ty.clone();
    let self_ident = last_type_ident(&self_ty).ok_or_else(|| syn::Error::new_spanned(&self_ty, "#[nails::mailer] requires a named mailer struct"))?;
    let with_struct_ident = format_ident!("__Nails{self_ident}With");

    let mut trait_methods: Vec<syn::ImplItemFn> = Vec::new();
    let mut inherent_items: Vec<syn::ImplItem> = Vec::new();
    let mut static_action_fns: Vec<proc_macro2::TokenStream> = Vec::new();
    let mut with_action_fns: Vec<proc_macro2::TokenStream> = Vec::new();
    let mut dispatch_arms: Vec<proc_macro2::TokenStream> = Vec::new();
    let mut has_explicit_dispatch = false;
    let mut has_explicit_class_name = false;

    for item in item_impl.items {
        let syn::ImplItem::Fn(mut method) = item else {
            inherent_items.push(item);
            continue;
        };

        let fn_name = method.sig.ident.to_string();
        if MAILER_TRAIT_METHODS.contains(&fn_name.as_str()) {
            if fn_name == "dispatch" {
                has_explicit_dispatch = true;
            } else if fn_name == "class_name" {
                has_explicit_class_name = true;
            }
            method.vis = syn::Visibility::Inherited;
            trait_methods.push(method);
            continue;
        }

        let cfg_attrs: Vec<syn::Attribute> = method.attrs.iter().filter(|a| a.path().is_ident("cfg")).cloned().collect();

        if matches!(method.vis, syn::Visibility::Public(_))
            && let Some(syn::FnArg::Receiver(recv)) = method.sig.inputs.first()
        {
            let typed_args: Vec<&syn::PatType> = method
                .sig
                .inputs
                .iter()
                .skip(1)
                .filter_map(|arg| match arg {
                    syn::FnArg::Typed(pat_type) => Some(pat_type),
                    syn::FnArg::Receiver(_) => None,
                })
                .collect();

            if let Some(last) = typed_args.last()
                && let Some(is_mut) = is_mut_mailer_ctx(&last.ty)
            {
                if !is_mut {
                    return Err(syn::Error::new_spanned(last, "#[nails::mailer] action methods must take `ctx: &mut MailerCtx`"));
                }
                if !matches!(recv.kind, syn::ReceiverKind::Reference(..)) {
                    return Err(syn::Error::new_spanned(recv, "#[nails::mailer] action methods must take `&mut self` or `&self`"));
                }
                if let Some(asyncness) = &method.sig.asyncness {
                    return Err(syn::Error::new_spanned(asyncness, "#[nails::mailer] action methods must be synchronous (remove `async`)"));
                }
                if !method.sig.generics.params.is_empty() {
                    return Err(syn::Error::new_spanned(&method.sig.generics, "#[nails::mailer] action methods cannot declare generic parameters"));
                }

                let action_ident = method.sig.ident.clone();
                let internal_ident = format_ident!("__nails_action_{action_ident}");
                let user_params = &typed_args[..typed_args.len() - 1];

                let mut wrapper_params: Vec<proc_macro2::TokenStream> = Vec::with_capacity(user_params.len());
                let mut serialize_stmts: Vec<proc_macro2::TokenStream> = Vec::with_capacity(user_params.len());
                let mut deserialize_stmts: Vec<proc_macro2::TokenStream> = Vec::with_capacity(user_params.len());
                let mut call_args: Vec<Ident> = Vec::with_capacity(user_params.len());

                for (idx, param) in user_params.iter().enumerate() {
                    let param_ident = format_ident!("__arg_{idx}");
                    let param_ty = &param.ty;
                    wrapper_params.push(quote! { #param_ident: #param_ty });
                    serialize_stmts.push(quote! {
                        __args.push(::nails::__private::serde_json::to_value(&#param_ident).map_err(|e| {
                            ::std::format!("failed to serialize argument {} for {}#{}: {e}", #idx, <#self_ty as ::nails::Mailer>::class_name(), #fn_name)
                        })?);
                    });
                    deserialize_stmts.push(quote! {
                        let #param_ident: #param_ty = ::nails::__private::serde_json::from_value(
                            args.get(#idx).cloned().unwrap_or(::nails::__private::serde_json::Value::Null)
                        ).map_err(|e| ::nails::Error::Mailer(::nails::MailError::InvalidMessage(
                            ::std::format!("invalid argument {} for {}#{}: {e}", #idx, <Self as ::nails::Mailer>::class_name(), #fn_name)
                        )))?;
                    });
                    call_args.push(param_ident);
                }

                let serialize_args_expr = if serialize_stmts.is_empty() {
                    quote! { ::std::result::Result::Ok(::std::vec::Vec::new()) }
                } else {
                    quote! {
                        (|| -> ::std::result::Result<::std::vec::Vec<::nails::Json>, ::std::string::String> {
                            let mut __args = ::std::vec::Vec::new();
                            #(#serialize_stmts)*
                            ::std::result::Result::Ok(__args)
                        })()
                    }
                };

                let doc_attrs: Vec<syn::Attribute> = method.attrs.iter().filter(|a| a.path().is_ident("doc")).cloned().collect();
                static_action_fns.push(quote! {
                    #(#cfg_attrs)*
                    #(#doc_attrs)*
                    #[allow(dead_code)]
                    pub fn #action_ident(#(#wrapper_params),*) -> ::nails::MessageDelivery {
                        ::nails::MessageDelivery::try_new::<Self>(#fn_name, ::std::option::Option::None, #serialize_args_expr)
                    }
                });
                with_action_fns.push(quote! {
                    #(#cfg_attrs)*
                    #(#doc_attrs)*
                    #[allow(dead_code)]
                    pub fn #action_ident(&self, #(#wrapper_params),*) -> ::nails::MessageDelivery {
                        ::nails::MessageDelivery::try_new::<#self_ty>(
                            #fn_name,
                            ::std::option::Option::Some(self.params.clone()),
                            #serialize_args_expr,
                        )
                    }
                });
                dispatch_arms.push(quote! {
                    #(#cfg_attrs)*
                    #fn_name => {
                        #(#deserialize_stmts)*
                        ::nails::__private::IntoMailResult::into_mail_result(self.#internal_ident(#(#call_args,)* ctx))
                    }
                });

                method.vis = syn::Visibility::Inherited;
                method.sig.ident = internal_ident;
                inherent_items.push(syn::ImplItem::Fn(method));
                continue;
            }
        }

        inherent_items.push(syn::ImplItem::Fn(method));
    }

    if has_explicit_dispatch && !dispatch_arms.is_empty() {
        return Err(syn::Error::new_spanned(&item_impl.self_ty, "cannot combine explicit `fn dispatch` with `pub fn` action methods in #[nails::mailer]"));
    }
    if has_explicit_class_name && custom_name.is_some() {
        return Err(syn::Error::new_spanned(&item_impl.self_ty, "cannot specify both `#[nails::mailer(name = \"...\")]` and `fn class_name()`"));
    }

    let attrs = &item_impl.attrs;
    let (impl_generics, _, where_clause) = item_impl.generics.split_for_impl();

    let class_name_fn = custom_name.map(|lit| {
        quote! {
            fn class_name() -> &'static str {
                #lit
            }
        }
    });

    let dispatch_fn = (!has_explicit_dispatch).then(|| {
        quote! {
            fn dispatch(
                &mut self,
                action: &str,
                args: &[::nails::Json],
                ctx: &mut ::nails::MailerCtx,
            ) -> ::nails::Result<::std::option::Option<::nails::Mail>> {
                let _ = (&args, &ctx);
                match action {
                    #(#dispatch_arms)*
                    other => ::std::result::Result::Err(::nails::Error::Mailer(::nails::MailError::UnknownMailer(
                        ::std::format!("unknown action {other:?} on {}", <Self as ::nails::Mailer>::class_name())
                    ))),
                }
            }
        }
    });

    let with_helpers = (!static_action_fns.is_empty()).then(|| {
        quote! {
            #[doc(hidden)]
            #[allow(dead_code)]
            #[derive(Clone, Debug)]
            pub struct #with_struct_ident {
                params: ::nails::Json,
            }

            #[allow(dead_code)]
            impl #with_struct_ident {
                #(#with_action_fns)*

                pub fn action(
                    &self,
                    action: impl ::std::convert::Into<::std::string::String>,
                    args: ::std::vec::Vec<::nails::Json>,
                ) -> ::nails::MessageDelivery {
                    <#self_ty as ::nails::Mailer>::with(self.params.clone()).action(action, args)
                }
            }
        }
    });

    let with_ctor = (!static_action_fns.is_empty()).then(|| {
        quote! {
            #[allow(dead_code)]
            pub fn with(params: ::nails::Json) -> #with_struct_ident {
                ::nails::mailer::register_mailer::<Self>();
                #with_struct_ident { params }
            }
        }
    });

    Ok(quote! {
        #with_helpers

        #[allow(clippy::unused_self)]
        #(#attrs)*
        impl #impl_generics #self_ty #where_clause {
            #with_ctor
            #(#static_action_fns)*
            #(#inherent_items)*
        }

        impl #impl_generics ::nails::Mailer for #self_ty #where_clause {
            #class_name_fn
            #(#trait_methods)*
            #dispatch_fn
        }
    })
}

#[cfg(test)]
mod tests {
    use super::{enum_collision, parse_duration_literal_str};

    #[test]
    fn enum_values_cant_shadow_model_methods() {
        for value in
            ["new", "all", "first", "last", "count", "find", "where_", "order", "limit", "create", "save", "destroy", "update", "none", "valid", "persisted"]
        {
            assert!(enum_collision(value).is_some(), "{value}");
        }
        assert_eq!(enum_collision("id").as_deref(), Some("id"));
        assert_eq!(enum_collision("new_record").as_deref(), Some("is_new_record"));
        assert_eq!(enum_collision("draft"), None);
    }

    #[test]
    fn periodically_duration_strings_parse_and_reject_invalid() {
        assert_eq!(parse_duration_literal_str("30s").unwrap().to_string(), ":: std :: time :: Duration :: from_secs (30u64)");
        assert_eq!(parse_duration_literal_str("2 minutes").unwrap().to_string(), ":: std :: time :: Duration :: from_secs (120u64)");
        assert_eq!(parse_duration_literal_str("1h").unwrap().to_string(), ":: std :: time :: Duration :: from_secs (3600u64)");
        assert!(parse_duration_literal_str("500ms").unwrap().to_string().contains("from_secs_f64"));
        assert!(parse_duration_literal_str("1.5s").unwrap().to_string().contains("from_secs_f64"));
        assert!(parse_duration_literal_str("0s").is_err());
        assert!(parse_duration_literal_str("-5s").is_err());
        assert!(parse_duration_literal_str("5weeks").is_err());
        assert!(parse_duration_literal_str("abc").is_err());
    }
}
