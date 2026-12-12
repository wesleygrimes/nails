# Rails → Nails

How Rails code and commands map to Nails. Back to the [README](../README.md).
What counts as parity is set out in [the scope doc](scope.md).

## Status

How far each part of Rails 8.1 is covered. Done means the common API is
there, not every option. Each gap links the one issue that tracks it.

| Rails 8.1 | Status | What's left |
|---|---|---|
| Active Record | partial | MySQL adapter ([#13](https://github.com/wesleygrimes/nails/issues/13)) |
| Active Model (validations, dirty tracking, secure password) | done | |
| Action Pack (routes, controllers) | partial | Content Security Policy and host authorization ([#183](https://github.com/wesleygrimes/nails/issues/183)) |
| Action View | done | |
| Active Job and Solid Queue | done | |
| Action Mailer | done | |
| Testing | done | |
| Command line and generators | done | |
| Active Storage | done | |
| Action Cable and Solid Cable | done | |
| Action Text | missing | [#171](https://github.com/wesleygrimes/nails/issues/171) |
| Action Mailbox | done | |
| Caching and Solid Cache | done | |
| I18n | done | |
| Hotwire | partial | Stimulus ([#173](https://github.com/wesleygrimes/nails/issues/173)) |
| Kamal | missing | [#12](https://github.com/wesleygrimes/nails/issues/12) |

When a gap closes, update its row in the same pull request.

## Active Record

| Rails | Nails |
|---|---|
| `class Post < ApplicationRecord` | `#[nails::model] struct Post` |
| `validates :title, presence: true` | `errors.validates_presence_of("title", &self.title)` |
| `validates :age, numericality: { only_integer: true, greater_than: 0 }` | `errors.validates_numericality_of("age", &self.age, Numericality { only_integer: true, greater_than: Some(0.0), ..Default::default() })` |
| `validates :ends_at, comparison: { greater_than: :starts_at }` | `errors.validates_comparison_of("ends_at", &self.ends_at, Comparison { greater_than: Some(self.starts_at), ..Default::default() })` |
| `inclusion:`, `exclusion:`, `confirmation:`, `acceptance:` | `validates_inclusion_of("status", &self.status, &["draft", "published"])`, `validates_exclusion_of`, `validates_confirmation_of("password", &self.password, self.password_confirmation.as_deref())`, `validates_acceptance_of("terms", self.terms)` |
| `Post.find(params.expect(:id))` | `Post::find(c.params().id()?)` |
| `Post.where(title: "x").order(created_at: :desc)`, `order(Arel.sql("..."))` | `Post::where_eq("title", "x").order("created_at DESC").load()` (column names only, else `UnknownAttributeReference`), `.order_sql("...")` |
| `Post.where(id: [1, 2])`, `joins(...)` | `.where_in("id", &[1, 2])`, `.joins("INNER JOIN ...")` |
| `Post.where(...).ids`, `delete_all`, `destroy_all` | same names on `Relation` |
| `Post.where.not(title: "x")`, `.or(...)`, `Post.none`, `distinct` | `Post::where_not("title", "x")`, `.or(Post::where_eq(...))`, `Post::none()`, `.distinct()` |
| `Post.find_by!(title: "x")` | `Post::find_by("title", "x")?.or_not_found()?` (`RecordNotFound`, 404) |
| `Post.find_or_create_by(title: "x")`, `find_or_initialize_by` | `Post::find_or_create_by(&[("title", &"x")])?` (also on relations, keeping their scope) |
| `Post.pluck(:title)`, `pluck(:id, :title)`, `pick(:title)` | `Post::pluck::<String>("title")?`, `.pluck2::<i64, String>("id", "title")`, `.pick::<String>("title")` (column names only, like `order`) |
| `Post.sum(:views)`, `average`, `minimum`, `maximum` | `Post::query().sum::<i64>("views")?`, `.average("views")` (`Option<f64>`), `.minimum::<i64>(..)`, `.maximum::<i64>(..)` |
| `Post.group(:status).having("COUNT(*) > ?", 1).count` | `Post::query().group("status").having("COUNT(*) > ?", &[&1]).count::<String>()?` (a `BTreeMap`; also `.sum`, `.average::<String, f64>(..)`, `.minimum`, `.maximum`) |
| `Post.select(:id, :title)` | `Post::select(&["id", "title"]).load()?` (column names only; the rest stay at their defaults, `save` writes only the loaded columns and returns `Error::MissingAttribute` if a column left out, or `id`, is needed) |
| `default_scope { order(created_at: :desc) }`, `Post.unscoped` | `#[nails(default_order = "created_at DESC")]` (used when a query has no `order`, not by `group`), `Post::unscoped()`. Default `where` conditions aren't supported: scope queries explicitly |
| `Post.find_each(batch_size: 500) { }`, `find_in_batches`, `in_batches` | `Post::find_each(500, \|post\| { ... Ok(()) })?`, `.find_in_batches(500, \|posts\| ..)`, `.in_batches(500, \|batch\| batch.update_all(..))` (by id; order is ignored) |
| `Post.where(...).update_all(views: 0)` | `.update_all(&[("views", &0)])?` (no validations, callbacks or `updated_at`) |
| `post.update_column(s)`, `update_attribute` | `post.update_column("views", 0)?`, `update_columns(&[..])` (no validations, callbacks or `updated_at`), `update_attribute("title", "x")` (no validations) |
| `post.increment!(:views)`, `decrement!`, `toggle!`, `touch` | `post.increment("views", 1)?` (atomic `views = views + 1`), `decrement`, `toggle("published")`, `touch()` |
| `Post.update_counters(id, comments_count: 1)` | `Post::update_counters(id, &[("comments_count", 1)])?` |
| `Post.insert_all([{ title: "a" }, ...])` | `Post::insert_all(&[&[("title", &"a")], ...])?` (one INSERT; skips validations, callbacks and rows hitting a unique index; fills `created_at`/`updated_at`; returns the count) |
| `Post.upsert_all([...], unique_by: :slug)` | `Post::upsert_all(&[..], &["slug"])?` (`ON CONFLICT (slug) DO UPDATE`; Postgres, SQLite 3.24+) |
| `scope :published, -> { where(published: true) }` | a plain associated fn: `impl Post { pub fn published() -> Relation<Post> { Post::where_eq("published", true) } }`, chained like any relation |
| `enum :status, { draft: "draft", published: "published" }` | `#[nails(enum(status = ["draft", "published"]))]` on a `status: String` field → `is_draft()`, `set_published()` (then save), `Post::draft()`, `Post::STATUSES`, inclusion validation. Stored as the string, not an integer |
| `after_commit`, `after_create_commit`, `after_update_commit`, `after_destroy_commit` | same methods on `impl Callbacks` once the outermost transaction commits (skipped on rollback); `nails::record::after_commit(\|\| ...)` for any block |
| `has_secure_password` | `#[nails(has_secure_password)]` with `password_digest` and `#[nails(skip)]` `password`/`password_confirmation` fields → `user.authenticate(pw)`, `User::authenticate_by("email_address", email, pw)?` |
| `user.password_reset_token`, `User.find_by_password_reset_token(token)` | `user.password_reset_token()`, `User::find_by_password_reset_token(&token)?` (15 minutes, void once the password changes) |
| `generates_token_for :purpose, expires_in: ... { value }` | `impl GeneratesTokenFor for User { fn token_definition(&self, purpose) -> Option<(Duration, String)> }` → `user.generate_token_for("purpose")`, `User::find_by_token_for("purpose", &token)?` |
| `before_save :set_slug` | `#[nails(callbacks)]` + `impl Callbacks { fn before_save }` |
| `post.changed?`, `changed`, `will_save_change_to_title?`, `saved_change_to_title?` | `post.changed()`, `changed_attributes()`, `will_save_change_to("title")`, `saved_change_to("title")`, `attribute_before_last_save("title")` (saves write only changed columns, and skip the UPDATE when nothing changed) |
| `lock_version` column → `ActiveRecord::StaleObjectError` | same column → `Error::StaleObject` (409) from `save` and `destroy` |
| `Post.lock`, `post.with_lock { }` | `Post::query().lock()` (`FOR UPDATE` on Postgres), `post.with_lock(\|p\| ...)` |
| `ActiveRecord::Base.transaction { }` | `nails::transaction(\|\| { ... })` (nests via savepoints) |
| `ActiveRecord::Base.connection.select_all(sql)` | `nails::record::with_connection(\|c\| c.query(sql, &[id.to_value()]))` |

## Associations

| Rails | Nails |
|---|---|
| `has_many :comments, dependent: :destroy` | `#[has_many(Comment, dependent = destroy)]` on the struct |
| `dependent: :delete_all` / `:nullify` | `dependent = delete_all` (`delete` on `has_one`) / `dependent = nullify` (also clears the type for `as =`) |
| `dependent: :restrict_with_error` | `dependent = restrict_with_error`: `destroy()` returns `Error::RecordInvalid` with "Cannot delete record because dependent comments exist" on base |
| `dependent: :restrict_with_exception` | `dependent = restrict_with_exception`: `destroy()` returns `Error::DeleteRestriction` (500) |
| `has_many :comments, -> { order(created_at: :desc) }` | `#[has_many(Comment, order = "created_at DESC")]`: applies to `post.comments()` and `includes`; column names only, like `order`, and bare names are qualified with the target table |
| `belongs_to :post` | `#[belongs_to(Post)] pub post_id: i64` |
| `belongs_to :post, counter_cache: true` | `#[belongs_to(Post, counter_cache)]` keeps `posts.comments_count` current on create, destroy and moves (`counter_cache = "column"` to rename); `Post::reset_counters(id, Post::COMMENTS)?` recounts |
| `belongs_to :post, touch: true` | `#[belongs_to(Post, touch)]` sets the post's `updated_at` after the comment is saved or destroyed, skipping callbacks |
| `has_one :profile, dependent: :destroy` | `#[has_one(Profile, dependent = destroy)]` → `profile()`, `create_profile` |
| `has_many :tags, through: :taggings` | `#[has_many(Tag, through = Tagging)]` → `post.tags()`; `dependent = destroy` deletes the taggings |
| `has_many :comments, through: :posts`, `has_one :avatar, through: :profile` | `#[has_many(Comment, through = Post)]`, `#[has_one(Avatar, through = Profile)]`: when the through table has no `comment_id`, the target's `post_id` is joined instead. Read-only, like Rails; `includes` works |
| `inverse_of` | not supported: records don't cache associations, so `comment.post()` queries; use the post the comments were loaded from |
| `post.comments.create(params)` | `post.comments().create(&params)?` |
| `post.comments << comment`, `post.comment_ids` | `post.add_comment(&mut comment)?`, `post.comment_ids()?` |
| `post.tags << tag`, `post.tags.delete(tag)` | `post.add_tag(&mut tag)?`, `post.remove_tag(&tag)?` (join records only) |
| `post.tag_ids = [1, 2]` | `post.set_tag_ids(&[1, 2])?` (in a transaction) |
| `Post.includes(:comments, :user)` | `Post::query().includes(Post::COMMENTS).includes(Post::USER).load_included()?` |
| `post.comments` (preloaded) | `post.many(Post::COMMENTS)`; `{{ post.comments }}` in templates |
| `belongs_to :commentable, polymorphic: true` | `#[belongs_to(polymorphic)] commentable_id` + `commentable_type: String` → `comment.commentable::<Post>()?` (`None` for another type), `set_commentable(&post)` |
| `Comment.includes(:commentable)` | `Comment::query().includes(Comment::COMMENTABLE.of::<Post>().of::<Article>()).load_included()?` (one query per type) → `comment.polymorphic::<Post>(Comment::COMMENTABLE)`; `{{ comment.commentable }}` in templates |
| `has_many :comments, as: :commentable` | `#[has_many(Comment, as = commentable)]` (also `has_one`, `dependent`, `order`, `includes`) |
| `g model Comment commentable:references{polymorphic}` | same; `t.references_polymorphic("commentable")` in the migration |
| fixtures: `commentable: one (Post)` | same |
| `g model Product 'price:decimal{10,2}'` | same → `pub price: Decimal` (exact, like `BigDecimal`; JSON renders `"9.99"`) and `t.decimal("price").precision(10).scale(2)` |

## Controllers, routes and views

| Rails | Nails |
|---|---|
| `resources :posts` | `r.resources::<PostsController>("posts")` |
| `resource :session, only: [:new, :create, :destroy]` | `r.resource_only::<SessionsController>("session", &["new", "create", "destroy"])` |
| `resources :posts, except: [:destroy]` | `r.resources::<PostsController>("posts").except(&["destroy"])` |
| `resources :passwords, param: :token` | `r.resources::<PasswordsController>("passwords").param("token")` → `params["token"]` |
| `resources :posts do resources :comments end` | `r.resources::<PostsController>("posts").draw(\|r\| { r.resources::<CommentsController>("comments"); })` → `/posts/:post_id/comments`, `post_comments_path(post)` |
| `member { post :publish }`, `collection { get :search }` | inside `.draw`: `r.member(\|r\| { r.post("publish", PostsController::publish); })`, `r.collection(\|r\| { r.get("search", PostsController::search); })` |
| `namespace :admin do ... end` | `r.namespace("admin", \|r\| { ... })` → `/admin/...`, `admin_` helpers, `Admin::PostsController`, `app/views/admin/posts` |
| `scope "/v1" do ... end` | `r.scope("/v1", \|r\| { ... })` |
| `get "/old", to: redirect("/new/%{id}")` | `r.get_redirect("/old", "/new/%{id}")` (301) |
| `get "/files/*path"` | same pattern; `params["path"]` keeps the slashes |
| `root "posts#index"` | `r.root(PostsController::index)` |
| `params.expect(post: [:title, tag_ids: []])`, `post_params[:tag_ids]` | `c.params().expect("post", &["title", "tag_ids[]"])`, `post_params.get_all("tag_ids")` |
| `before_action :authenticate, only: [:edit]` | `fn before_action(c)` + `c.action_in(&["edit"])` |
| `rate_limit to: 10, within: 3.minutes, only: :create` | In `before_action`: `if c.action_in(&["create"]) { if let Some(r) = c.rate_limit(10, Duration::from_secs(180))? { return Ok(Some(r)); } }` (429; `c.rate_limit_by(key, ...)` for `by:`), counted in the `nails_rate_limits` table |
| `redirect_to @post, notice: "..."` | `c.flash("notice", "..."); c.redirect_to(c.path_for("post", &post))` |
| `redirect_to url, allow_other_host: true` | `c.redirect_to_external(url)`; `redirect_to` to another host is an `UnsafeRedirectError` (500) |
| `render :new, status: :unprocessable_entity` | `c.render_status("new", 422, context! { post, errors })` |
| `respond_to { \|format\| format.json { } }` | `c.respond_to(\|c\| html..., \|c\| json...)` |
| `render json: @post.errors, status: 422` | `c.render_json(422, &errors.as_json())` |
| `send_data csv, filename: "posts.csv"`, `send_file path, disposition: :inline` | `c.send_data(csv, Some("posts.csv"), None, Disposition::Attachment)`, `c.send_file(path, None, Disposition::Inline)` (type guessed from the extension; the file is read into memory, not streamed) |
| `fresh_when etag: @post, last_modified: @post.updated_at`, `stale?` | `if let Some(r) = c.fresh_when(Some(&key), Some(post.updated_at)) { return Ok(r); }` (304 for GET/HEAD; weak ETag), `c.is_stale(...)` |
| `expires_in 5.minutes, public: true`, `expires_now`, `http_cache_forever` | `c.expires_in(Duration::from_secs(300), CacheControl::public())` (`s_maxage`, `must_revalidate`, `stale_while_revalidate`, `stale_if_error`, `immutable`), `c.expires_in_public(...)`, `c.expires_now()`, `c.http_cache_forever(true)` |
| `rescue_from ActiveRecord::RecordNotFound, with: :not_found` | `fn rescue_from(c, error)` on the controller: match the error and return a response, or `Err(error)` for the default page |
| `cookies.signed[:user_id]`, `cookies.encrypted[:token]` | `c.cookies.signed("user_id")`, `c.cookies.encrypted("token")` |
| `config.filter_parameters += [:pin]` | `NAILS_FILTER_PARAMETERS=pin` (comma-separated, added to Rails' default list) |
| `config.force_ssl = true` (production default) | On in production; `NAILS_FORCE_SSL=0` turns it off, `NAILS_FORCE_SSL=1` turns it on elsewhere |
| `app/views/posts/index.html.erb` | `app/views/posts/index.html.jinja` |
| `index.json.jbuilder` | `index.json.jinja` (values auto JSON-encoded) |
| `<%= yield %>` / `content_for :title` | `{{ yield }}` / `{{ content_for("title", "...") }}` |
| `link_to`, `button_to`, `form_with` | same names, Jinja call syntax |
| `f.select :status, choices, include_blank: true`, `f.collection_select`, `f.radio_button`, `f.file_field` (`multipart: true`) | `select("status", choices, include_blank=true)`, `collection_select`, `radio_button`, `file_field` (`form_with(..., multipart=true)`), plus `time_field`, `search_field`, `color_field` |
| `dom_id(post)`, `dom_id(post, :edit)` | `{{ dom_id(post) }}`, `{{ dom_id(post, "edit") }}` in views; `dom_id(&post)`, `dom_id_with(&post, "edit")` in Rust (`nails::prelude::*`) |
| `rails new --api` | `nails new --api` (no sessions, CSRF or views) |
| `rails new -d postgresql` | `nails new -d postgresql` |

## Jobs and mail

| Rails | Nails |
|---|---|
| `class CleanupJob < ApplicationJob; def perform(post)` | `impl Job for CleanupJob { fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> }` |
| `GlobalID` (`CleanupJob.perform_later(post)`) | `RecordRef<Post>` (`CleanupJob { post: RecordRef::of(&post)? }.perform_later()?`, `.load()?`) |
| `set(wait: 1.hour, queue: :low, priority: 10).perform_later` | `.set().wait(Duration::from_secs(3600)).queue("low").priority(10).perform_later()?` |
| `ActiveJob.perform_all_later(jobs)` | `nails::jobs::perform_all_later(vec![job.into_pending()?])?` |
| `retry_on`, `discard_on`, `after_discard` | `on_error` returning `OnError::retry_polynomial(5)` or `OnError::Discard`, plus `after_discard` |
| `ActiveJob::Continuable` (`step :a`, `step :b, start: 0`, `isolated: true`) | `ctx.step("a", \|_\| ...)`, `ctx.step_from("b", 0, \|s\| ...)`, `ctx.step_isolated("c", 0, \|s\| ...)` |
| `limits_concurrency(key:, to:, duration:, on_conflict:)` | `Job::concurrency(&self) -> Option<ConcurrencyLimit>` (`OnConflict::Block \| Discard`, fenced semaphores) |
| `SolidQueue::Batch` (`on_finish`, `on_success`, `on_failure`, `metadata`) | `nails_queue::Batch::builder().metadata(...).on_finish(...).enqueue(\|b\| ...)` + `Batch::for_ctx(ctx)` (`JobCtxBatchExt::batch`) + `Batch::sweep_stalled` |
| `config/recurring.yml` (`every 5 minutes`, `every day at 3am America/Toronto`) | Same `config/recurring.yml` (`class:` or `command:` via `nails_queue::install_with` / `QueueConfig::register_command`) + `UNIQUE(task_key, run_at)` dedupe (`nails-queue`) |
| `config/queue.yml` multi-pool workers & `SolidQueue::Queue.pause` | Same `config/queue.yml` via `nails jobs` (`nails jobs:check`, `jobs:pause`, `jobs:resume`, `jobs:retry`) + `nails_queue::Queue::pause` / `Jobs::on_terminal_failure` |
| `config.active_job.queue_adapter` (`:solid_queue`, `:inline`, `:test`) | `QueueAdapter` (`nails_queue::DatabaseAdapter` via `nails_queue::install`, `InlineAdapter`, `TestAdapter`) via `Jobs::adapter` |
| Solid Queue / `bin/jobs` | `nails-queue` crate (`nails_jobs` + coordination tables) / `nails jobs` (loads `config/queue.yml` & `config/recurring.yml`; in-server in development) |
| `UserMailer.with(user:).welcome.deliver_later` | `UserMailer::with(json!({ "user": user })).welcome().deliver_later()?` (generated by `#[nails::mailer]`) or `UserMailer::welcome(user.id).deliver_later()?` (register mailers at boot via `Application::mailer`, wired by `nails g mailer`) |
| `ActionMailer::Base` (`default`, `before_action`, `before_deliver`, `rescue_from`, `deliver_now`, `deliver_later`, `ActionMailer.deliver_all_later`) | `#[nails::mailer] impl UserMailer` (or manual `impl Mailer`: `default_headers`, `before_action`, `after_action`, `around_action`, `before_deliver`, `after_deliver`, `around_deliver`, `rescue_from`, `MessageDelivery`, `MailerDeliveryJob`, `deliver_all_later`) |
| `register_interceptor`, `register_observer`, `register_preview_interceptor`, `add_delivery_method` | Same names in `nails::mailer` (`MailInterceptor`, `MailObserver`, `PreviewInterceptor`, `InlinePreviewInterceptor`, `DeliveryMethod`, `:smtp`, `:sendmail`, `:file`, `:test`) |
| `config.action_mailer.default_url_options = { host:, protocol: }` | `APP_HOST` and `APP_PROTOCOL` env vars (protocol defaults to `https` when force_ssl is on) |
| letter_opener / `ActionMailer::Base.deliveries` | `/nails/mails` in development / `nails::mailer::deliveries()` in test |
| `attachments["invoice.pdf"] = bytes`, `attachments.inline["logo.png"]` | `.attach("invoice.pdf", bytes)`, `.attach_inline("logo.png", bytes)` shown with `<img src="cid:logo.png">` |
| `test/mailers/previews/user_mailer_preview.rb` at `/rails/mailers` | `app/mailers/previews/user_mailer_preview.rs` (`p.add("user_mailer/welcome", \|\| Ok(...))`) at `/rails/mailers` and `/nails/mailers` in development (including `/download/*path` and `?part=`) |

## Action Mailbox

| Rails | Nails |
|---|---|
| `bin/rails action_mailbox:install` | `nails g action_mailbox:install` (`app/mailboxes/application_mailbox.rs` + `create_action_mailbox_tables` migration) |
| `bin/rails g mailbox support` | `nails g mailbox Support` (`app/mailboxes/support_mailbox.rs` + `test/mailboxes/support_mailbox_test.rs`) |
| `class ApplicationMailbox < ActionMailbox::Base` (`routing /support@/i => :support`, `:all => :backstop`) | `Application::mailbox(\|m\| ...)` (`m.routing::<M>("help@example.com")`, `m.routing_regex::<M>(...)`, `m.routing_fn::<M>(...)`, `m.routing_matcher::<M>(...)`, `m.routing_all::<M>()`) |
| `class SupportMailbox < ApplicationMailbox` (`before_processing`, `after_processing`, `around_processing`, `rescue_from`, `process`) | `impl Mailbox for SupportMailbox` with `MailboxCtx` (`mail()`, `inbound_email()`, `mark_delivered()`, `mark_bounced()`, `bounce_with()`, `bounce_now_with()`) |
| `ActionMailbox::InboundEmail` (`pending`, `processing`, `delivered`, `failed`, `bounced`, `create_and_extract_message_id!`, `route_later`, `incinerate_later`) | `nails::mailbox::InboundEmail` + `InboundEmailStatus` + `RoutingJob` + `IncinerationJob` (pluggable `RawEmailStore`, DB-backed by default) |
| Ingress webhooks (`/rails/action_mailbox/{relay,postmark,sendgrid,mailgun,mandrill}/inbound_emails`) | All 5 ingresses mounted at `/rails/action_mailbox/*` and `/nails/action_mailbox/*` (`m.ingress(Ingress::Relay \| Postmark \| Sendgrid \| Mailgun \| Mandrill)`) |
| `bin/rails action_mailbox:ingress:{exim,postfix,qmail}` & `ActionMailbox::Relayer` | `nails action_mailbox:ingress:{exim,postfix,qmail}` & `nails::mailbox::Relayer` |
| `/rails/conductor/action_mailbox/inbound_emails` | Development conductor UI at `/rails/conductor/action_mailbox/*` and `/nails/conductor/action_mailbox/*` (form with attachments, raw source, reroute, incinerate) |
| `ActionMailbox::TestHelper` & `ActionMailbox::TestCase` (`create_inbound_email_from_*`, `receive_inbound_email_from_*`) | Same functions in `nails::testing`, plus `MailboxTest<M>` |

## Action Cable & Solid Cable

| Rails | Nails |
|---|---|
| `ApplicationCable::Connection < ActionCable::Connection::Base` | `impl Connection for ApplicationConnection` (`connect`, `disconnect`, `before_command`, `around_command`, `after_command`, `rescue_from`) |
| `identified_by :current_user`, `reject_unauthorized_connection` | `Connection::identifiers()` + `ctx.identify("current_user", &user)`, `return Err(ctx.reject_unauthorized_connection())` |
| `class ChatChannel < ApplicationCable::Channel` | `#[nails::channel] impl ChatChannel` (`subscribed`, `unsubscribed`, `before_subscribe`, `after_subscribe`, `rescue_from`, plus `pub fn action(&mut self, data: ActionData \| Params \| T, ctx: &mut ChannelCtx) -> Result<()>` auto-routed via `perform`; private `fn` stays internal) or manual `impl Channel` |
| `stream_from "chat_1"`, `stream_for @room`, `stream_or_reject_for` | `ctx.stream_from("chat_1")?`, `ctx.stream_for(&room)?`, `ctx.stream_or_reject_for(room.as_ref())?` (`stream_from_raw` / `stream_from_json` / `stream_from_with::<Self>` / `stream_from_json_with::<Self>`) |
| `stop_stream_from`, `stop_stream_for`, `stop_all_streams` | same names on `ChannelCtx` |
| `periodically :tick, every: 5.seconds` | `#[periodically(every = "5s")] fn tick(&mut self, ctx: &mut ChannelCtx) -> Result<()>` inside `#[nails::channel]` (or manual `Channel::periodic_timers()`) |
| `ActionCable.server.broadcast("chat_1", msg)` | `nails::cable::broadcast("chat_1", &msg)?` (`ChatChannel::broadcast_to(&room, &msg)?`); opt-in body-free debug logs via `cable.debug(true)` or `NAILS_CABLE_DEBUG=1` |
| `ActionCable.server.remote_connections.where(current_user: u).disconnect` | `nails::cable::server().remote_connections().where_id("current_user", &u).disconnect(true)?` |
| `<%= action_cable_meta_tag %>` | `{{ action_cable_meta_tag() }}` |
| `<%= turbo_stream_from @room %>`, `Turbo::StreamsChannel`, `Turbo::Broadcastable` | `{{ turbo_stream_from(room) }}` (HMAC-signed stream names), auto-registered `TurboStreamsChannel`, `TurboBroadcast` on every model (`self.broadcast_append_to(&room)?`, `broadcast_replace_to`, `broadcast_remove_to`), `TurboStreams::broadcast_*_partial_to`, `c.wants_turbo_stream()` / `Response::turbo_stream(...)` |
| `app/javascript/channels/consumer.js` + `rails g channel` JS | `public/assets/channels/consumer.js` (`@rails/actioncable` + `<turbo-cable-stream-source>`) + `nails g channel` scaffolds `public/assets/channels/<name>_channel.js` |
| `config/cable.yml` (`solid_cable`, `postgresql`, `redis`, `async`, `inline`, `test`) | Same `config/cable.yml` via `nails-cable` (`nails_cable::install(cable)` or `nails new --cable=solid_cable\|postgresql\|redis`): Solid Cable (SQLite/Postgres, batched writes, polling listener, autotrimming, optional AES-256-GCM encryption), native PostgreSQL `LISTEN`/`NOTIFY` (`features = ["postgres"]`, 8 KB `NOTIFY` payload limit), and Redis pub/sub (`features = ["redis"]`, TLS + Sentinel) |
| `ActionCable::Connection::TestCase`, `ActionCable::Channel::TestCase` | `ConnectionTest<Conn>`, `ChannelTest<Ch>` (`stub_connection`, `subscribe`, `perform`, `advance_time`, `transmissions`, `assert_has_stream_for`) |
| `assert_broadcasts`, `assert_no_broadcasts`, `assert_broadcast_on`, `capture_broadcasts` | same names in `nails::testing` (accepting `&str` or `String`), plus `ChatChannel::assert_broadcasts(&room, 1, \|\| ...)` via `ChannelTestAssertions` |

## I18n

| Rails | Nails |
|---|---|
| `config/locales/*.yml` | Same YAML files, auto-loaded at boot and reloaded on edit in development |
| `config.i18n.default_locale`, `available_locales`, `fallbacks`, `raise_on_missing_translations` | `Application::new(...).i18n(\|c\| { c.default_locale("en").available_locales(["en", "es"]).fallbacks(Fallbacks::DefaultLocale); })` |
| `I18n.t("key")`, `I18n.t!("key")`, `I18n.t("k", count: 2, name: "Ada")` | `nails::i18n::t("key")`, `nails::i18n::translate("key").try_resolve()?`, `nails::i18n::translate("k").count(2).var("name", "Ada").resolve()` |
| `I18n.l(time, format: :short)` | `nails::i18n::l(&time)`, `nails::i18n::localize(&time).format("short").resolve()` |
| `I18n.with_locale(:es) { ... }` | `nails::i18n::with_locale("es", \|\| ...)?` (thread-local locale is reset automatically after every HTTP request, job and test) |
| `t(".success")` in controller, `default_url_options` | `c.t(".success")` (`<controller>.<action>.<key>` → `<controller>.<key>`), `c.set_locale("es")?`, `Controller::default_url_options` |
| `<%= t(".title") %>`, `<%= t("welcome_html", name:) %>`, `<%= l(date) %>` | `{{ t(".title") }}`, `{{ t("welcome_html", name=...) }}`, `{{ l(date) }}`, `{{ relative_time_in_words(dt) }}` |
| `index.es.html.erb` localized templates | `index.es.html.jinja` (checked across fallback locales before `index.html.jinja`; works for pages, layouts, partials and mailers) |
| `User.model_name.human`, `User.human_attribute_name(:login)` | `User::human_model_name()`, `User::human_attribute_name("login")`, plus 5-level `activerecord.errors.*` validation cascade and `errors.format` |
| `default_i18n_subject(user:)` in Action Mailer | `Mail::default_i18n_subject(&[("user", &name)])` (automatic `<mailer>.<action>.subject` lookup when no subject is set) |
| `ActiveJob` locale preservation | `JobEnvelope::locale` captured on enqueue, restored during `perform`, `on_error`, and `after_discard` (persisted by `nails-queue`) |

## Caching and Solid Cache

| Rails | Nails |
|---|---|
| `Rails.cache.read` / `write` / `fetch` / `delete` / `exist?` | `nails::cache::read`, `write`, `fetch`, `delete`, `exist` (or on a `Store`, plus `*_with` for `CacheOptions`: `expires_in`, `expires_at`, `version`, `race_condition_ttl`, `skip_nil`, `force`, `unless_exist`, `compress`, `compress_threshold`, `namespace`, `raw`) |
| `fetch(key) { \|k, opts\| opts.expires_at = ... }` | `cache.fetch_with("key", &opts, \|k, write_opts\| { write_opts.set_expires_at(...); Ok(val) })` |
| `read_multi`, `write_multi`, `fetch_multi`, `delete_multi` | same names on `Store` and `nails::cache` |
| `increment`, `decrement`, `read_counter`, `write_counter` | same names on `Store` and `nails::cache` |
| `delete_matched(/pattern/)`, `cleanup`, `clear` | `cache.delete_matched(&regex)`, `cache.cleanup()`, `cache.clear()` |
| `post.cache_key`, `cache_version`, `cache_key_with_version` | same methods on every `#[nails::model]` (implements `CacheKey`, supporting recyclable cache keys) |
| `Post.where(...).cache_key`, `cache_version`, `cache_key_with_version` | same methods on `Relation<M>`, plus `to_cache_key()` returning a recyclable `CollectionCacheKey` |
| `<% cache @post do %>`, `cache_if`, `cache_unless`, `render partial:, collection:, cached: true` | `{% call cache(post) %}...{% endcall %}` (Russian doll nesting + template digest auto-invalidation), `cache_if`, `cache_unless`, `{{ render_collection("posts/post", posts, cached=true) }}` |
| `ActiveRecord::Base.cache` / `uncached` (SQL query cache) | `nails::record::cache(\|\| ...)`, `nails::record::uncached(\|\| ...)`, `clear_query_cache()` (enabled automatically per HTTP request, cleared on writes/rollbacks) |
| `bin/rails dev:cache` | `nails dev:cache` (toggles `tmp/caching-dev.txt` for `dev_cache: true` in `config/cache.yml`) |
| `ActiveSupport::Cache::MemoryStore`, `FileStore`, `NullStore` | `MemoryStore` (LRU, 32 MiB default), `FileStore` (Adler-32 sharded atomic files with per-key sidecar lock), `NullStore` |
| `ActiveSupport::Cache::MemCacheStore` | `nails_cache::MemCacheStore` (Memcached binary protocol, connection pool, Maglev clustering & failover, SASL PLAIN auth, multi-key `gets`, batched multi writes/deletes, `stats`, `nails new --cache=memcache`) |
| `ActiveSupport::Cache::RedisCacheStore` | `nails_cache::RedisCacheStore` (`features = ["redis"]`, single-node, multi-node ring, Redis Cluster `MOVED`/`ASK`, TLS + Sentinel, `GETDEL`, `MGET`, pipelined `SET`, `UNLINK`, `SCAN` `delete_matched_glob`, `INCRBY` + `EXPIRE NX`, `stats`, `nails new --cache=redis`) |
| `ActiveSupport::Cache::Strategy::LocalCache` | `store.with_local_cache(\|\| ...)` (also wraps every HTTP request automatically) |
| `SolidCache::Store` / `config/cache.yml` | `nails-cache` crate (`nails_cache::install` + `config/cache.yml` / `nails new --cache=solid_cache\|redis\|memcache`: SQLite/PostgreSQL `solid_cache_entries`, Maglev consistent-hash sharding, FIFO expiry by `max_age` / `max_entries` / `max_size` with moving-average size estimation, background thread or `ExpiryJob`, failsafe with optional re-raise, optional AES-256-GCM encryption, `nails cache:status\|cache:clear\|cache:expire`) |

## Active Storage

| Rails | Nails |
|---|---|
| `has_one_attached :avatar` / `has_many_attached :photos` | `#[has_one_attached(avatar)]` / `#[has_many_attached(photos)]` on `#[nails::model]` (options: `dependent = purge_later \| purge \| none`, `service = "..."`, `service_fn = method`, `analyze = later \| immediately \| lazily`, `strict_loading`, `variant(name, ..., process = lazily \| later \| immediately)`) |
| `user.avatar.attach(io: ..., filename: ...)` / `purge` / `purge_later` / `detach` | `user.avatar().attach(Attachable::new(bytes, "a.png"))?`, `.purge()?`, `.purge_later()?`, `.detach()?`, `user.set_avatar(...)`, `user.avatar_ref().is_attached()?`, `.download()?`, `user.avatar_blob()?` |
| `User.with_attached_avatar` | `User::with_attached_avatar().load_included()?` (2 queries for attachments + blobs, no N+1) |
| `ActiveStorage::Blob.create_and_upload!`, `create_before_direct_upload!`, `compose`, `signed_id`, `find_signed!`, `unattached` | `Blob::create_and_upload(&bytes, CreateBlobOptions::new("a.png"))?`, `Blob::create_before_direct_upload(...)`, `Blob::compose(...)`, `blob.signed_id(...)`, `Blob::find_signed(...)?.or_not_found()?`, `Blob::unattached()` |
| `blob.variant(resize_to_limit: [100, 100]).processed` / `user.avatar.variant(:thumb)` | `blob.variant(Transformations::new().resize_to_limit(100, 100))?.processed()?`, `user.avatar_ref().variant("thumb")?.processed()?` (pure-Rust `image` default, `Disabled`, or custom `TransformerFactory`) |
| `blob.preview(resize_to_limit: [200, 200]).processed` / `blob.representation(...)` | `blob.preview(...)?.processed()?`, `blob.representation(...)?.processed()?` (pluggable `Previewer` trait) |
| `ActiveStorage::Analyzer` | Pure-Rust `ImageAnalyzer` (dimensions + EXIF orientation), `NullAnalyzer`, or custom `Analyzer` |
| `config/storage.yml` (`Disk`, `Mirror`, `S3`, `GCS`) | Same `config/storage.yml` via `nails_storage::install`: `Disk` and `Mirror` built in; `S3` (`features = ["s3"]`, SigV4 + multipart + presigned URLs) and `GCS` (`features = ["gcs"]`, JSON API + V2 signed URLs) |
| `/rails/active_storage/blobs/(redirect\|proxy)/...`, `representations/...`, `disk/...`, `direct_uploads` | Mounted automatically by `.storage(nails_storage::install)` with RFC 9110 byte ranges (`206`/`416`), `If-Modified-Since` (`304`), `skip_session`, XSS `application/octet-stream` + `attachment` enforcement, and `public/assets/activestorage.js` |
| `rails_blob_path`, `rails_representation_path`, `rails_storage_proxy_path`, `url_for`, `image_tag`, `file_field(..., direct_upload: true)` | Same names in Jinja views and Rust (`nails_storage::prelude::*`) |
| `bin/rails active_storage:install` | `nails active_storage:install` (and `nails storage:status`) |

## Testing

| Rails | Nails |
|---|---|
| `bin/rails test` | `nails test` (each test: own in-memory DB, rolled back) |
| `test/fixtures/posts.yml`, `posts(:one)` | same YAML, `fixture::<Post>("one")` (same ids as Rails) |
| `get posts_url; assert_response :success` | `t.get(&t.path("posts")); t.assert_response("success")` |
| `assert_select "h1", "Posts"`, `count: 2` | `t.assert_select_text("h1", "Posts")`, `t.assert_select_count("li", 2)` |
| `assert_difference("Post.count") { }` | `assert_difference(\|\| Post::count().unwrap(), 1, \|\| { ... })` |
| `assert_queries_count(2) { }` | `assert_queries_count(2, \|\| { ... })` |
| `assert_enqueued_jobs`, `assert_no_enqueued_jobs`, `assert_performed_jobs`, `assert_no_performed_jobs` | same names, plus `perform_enqueued_jobs()` and `JobFilter` (`only`, `except`, `queue`) |
| `assert_enqueued_with(job: CleanupJob, args: [1]) { }`, `assert_performed_with` | `assert_enqueued_with(\|job: &CleanupJob\| job.post.id() == 1, \|\| { ... })`, `assert_performed_with` |
| `assert_emails`, `assert_no_emails`, `assert_enqueued_emails`, `perform_enqueued_jobs` | `assert_emails`, `assert_no_emails`, `assert_enqueued_emails`, `deliver_enqueued_emails` |
| `interrupt_job_during_step`, `interrupt_job_after_step` | same names, for testing resumable continuations |
| `assert_changes -> { post.title }, from: "a", to: "b" { }`, `assert_no_changes` | `assert_changes(\|\| post.reload().unwrap().title, "a", "b", \|\| { ... })`, `assert_no_changes(\|\| ..., \|\| { ... })` |
| `travel_to(time) { }`, `travel 1.day { }`, `freeze_time { }` | `travel_to(time, \|\| ...)`, `travel(Duration::from_secs(86_400), \|\| ...)`, `freeze_time(\|\| ...)` (moves `nails::now()` on the test's thread) |
| `sign_in_as(user)` (from `g authentication`) | `sign_in_as(&mut t, &user)`, `sign_out(&mut t)` in test/test_helpers/session_test_helper.rs |
| fixtures: `<%= 2.days.ago %>`, `<%= Time.current %>`, `<%= Date.current %>` | `{{ 2.days.ago }}`, `{{ 3.hours.from_now }}`, `{{ now }}`, `{{ today }}` (seconds to weeks; no other Ruby) |
| `fixture_file_upload`, multipart posts | `fixture_file_upload(path, content_type)`, `t.post_multipart(path, params, files)` (`patch_multipart`, `put_multipart`, `put_raw`) |
| `bin/rails test:system` | `nails test:system` (headless Chrome; fixtures reloaded per test, one test at a time) |
| `bin/rails g system_test posts` | `nails g system_test posts` (the first adds test/system and the `system-tests` feature) |
| `visit posts_url; click_on "New post"` | `t.visit(&t.path("posts")); t.click_on("New post")` |
| `fill_in "Title", with: "Hi"`, `check`, `select` | `t.fill_in("Title", "Hi")`, `t.check(..)`, `t.select(option, from)` |
| `assert_text`, `assert_selector`, `assert_current_path` | same names, retried for 5s; a failure saves `tmp/screenshots/*.png` |

## Command line

| Rails | Nails |
|---|---|
| `bin/rails server` (code reloading) | `nails server`: rebuilds and restarts on `.rs` changes; compile errors show in the browser |
| `bin/rails db:migrate`, `routes`, `s` | `nails db:migrate`, `nails routes`, `nails s` |
| `bin/rails runner "Post.count"` | `nails runner 'Post::count()?'` |
| `bin/rails generate authentication` | `nails g authentication`, then `require_authentication(c)` in a controller's `before_action` and `Current::user(c)`; includes emailed password resets at `/passwords/new` |
| `bin/rails generate script backfill` | `nails g script backfill` → `nails runner script/backfill.rs` |
| `bin/rails console` | `nails console` (one line at a time; `let` variables carry over when they're records, `Vec`s or `Option`s of records, or serde values; others are dropped after their line) |
| `bin/rails dbconsole` | `nails dbconsole` (psql or sqlite3) |
| `config/credentials.yml.enc` + `master.key` | same files (AES-128-GCM; YAML payload, not Rails-interchangeable) |
| `bin/rails credentials:edit -e production` | `nails credentials:edit -e production` |
| `Rails.application.credentials.dig(:aws, :key)` | `nails::credentials().get("aws.key")` |

Generators: `scaffold`, `model`, `migration`, `controller`, `job`, `channel`, `mailer`, `mailbox`, `action_mailbox:install`,
`script`, `system_test` and `authentication`. Field types: `string`, `text`, `integer`, `float`,
`decimal` (or `decimal{10,2}` for precision and scale), `boolean`, `date`, `datetime` and `references`.

