//! Turbo Streams over Action Cable (`turbo-rails`):
//!
//! - HMAC-signed stream names ([`signed_stream_name`], [`verified_stream_name`])
//!   so clients cannot subscribe to arbitrary streams by tampering with params.
//! - Built-in [`TurboStreamsChannel`] (`"Turbo::StreamsChannel"`), auto-registered
//!   on every [`crate::Cable`] server unless overridden.
//! - [`TurboStreams`] helpers to build and broadcast `<turbo-stream>` HTML frames
//!   (including rendering `MiniJinja` partials without a layout).

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;

use crate::cable::channel::{Channel, ChannelCtx};
use crate::cable::connection::Broadcastable;
use crate::error::{Error, Result};
use crate::view::h;

/// Wire channel class name matching `turbo-rails`'s `Turbo::StreamsChannel`.
pub const TURBO_STREAMS_CHANNEL: &str = "Turbo::StreamsChannel";

/// Signs `streamable` with the booted application's Turbo Streams HMAC key
/// (`Turbo::StreamsChannel.signed_stream_name`).
pub fn signed_stream_name(streamable: &(impl Broadcastable + ?Sized)) -> Result<String> {
    let key = turbo_key()?;
    Ok(sign_stream_name_with_key(&streamable.to_broadcasting_param(), &key))
}

/// Verifies a `signed_stream_name` produced by [`signed_stream_name`] (or
/// `{{ turbo_stream_from(...) }}`), returning `Ok(Some(stream_name))` if valid
/// or `Ok(None)` if forged or malformed.
pub fn verified_stream_name(signed: &str) -> Result<Option<String>> {
    let key = turbo_key()?;
    Ok(verify_stream_name_with_key(signed, &key))
}

pub(crate) fn sign_stream_name_with_key(stream_name: &str, key: &[u8; 32]) -> String {
    let encoded = URL_SAFE_NO_PAD.encode(stream_name.as_bytes());
    let sig = crate::session::sign(&encoded, key);
    format!("{encoded}.{sig}")
}

pub(crate) fn verify_stream_name_with_key(signed: &str, key: &[u8; 32]) -> Option<String> {
    let (encoded, sig) = signed.split_once('.')?;
    let expected = crate::session::sign(encoded, key);
    if !crate::session::constant_time_eq(expected.as_bytes(), sig.as_bytes()) {
        return None;
    }
    let bytes = URL_SAFE_NO_PAD.decode(encoded).ok()?;
    String::from_utf8(bytes).ok()
}

fn turbo_key() -> Result<[u8; 32]> {
    crate::app::current().map(|app| app.turbo_stream_key()).ok_or_else(|| Error::Other("Turbo Streams need a booted Nails application".into()))
}

/// Built-in Action Cable channel (`Turbo::StreamsChannel`) that verifies the
/// `signed_stream_name` parameter and streams `<turbo-stream>` HTML updates.
///
/// Auto-registered on every [`crate::Cable`] server; register a custom channel
/// with `fn name() -> &'static str { "Turbo::StreamsChannel" }` to override it.
#[derive(Default)]
pub struct TurboStreamsChannel;

impl Channel for TurboStreamsChannel {
    fn name() -> &'static str {
        TURBO_STREAMS_CHANNEL
    }

    fn subscribed(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        let signed = ctx.param_str("signed_stream_name").ok_or_else(|| ctx.reject_subscription())?;
        let stream = verified_stream_name(&signed)?.filter(|s| !s.is_empty()).ok_or_else(|| ctx.reject_subscription())?;
        ctx.stream_from(&stream)
    }
}

/// Helpers for building and broadcasting Turbo Streams over Action Cable
/// (`Turbo::StreamsChannel.broadcast_*_to`).
pub struct TurboStreams;

impl TurboStreams {
    /// Renders a `<turbo-stream action="{action}" target="{target}"><template>{html}</template></turbo-stream>` tag.
    pub fn action(action: &str, target: &str, html: &str) -> String {
        format!("<turbo-stream action=\"{}\" target=\"{}\"><template>{html}</template></turbo-stream>", h(action), h(target))
    }

    pub fn append(target: &str, html: &str) -> String {
        Self::action("append", target, html)
    }

    pub fn prepend(target: &str, html: &str) -> String {
        Self::action("prepend", target, html)
    }

    pub fn replace(target: &str, html: &str) -> String {
        Self::action("replace", target, html)
    }

    pub fn update(target: &str, html: &str) -> String {
        Self::action("update", target, html)
    }

    pub fn before(target: &str, html: &str) -> String {
        Self::action("before", target, html)
    }

    pub fn after(target: &str, html: &str) -> String {
        Self::action("after", target, html)
    }

    /// Renders `<turbo-stream action="remove" target="{target}"></turbo-stream>`.
    pub fn remove(target: &str) -> String {
        format!("<turbo-stream action=\"remove\" target=\"{}\"></turbo-stream>", h(target))
    }

    /// Renders `<turbo-stream action="refresh"></turbo-stream>`.
    pub fn refresh() -> String {
        "<turbo-stream action=\"refresh\"></turbo-stream>".to_string()
    }

    /// Renders a `MiniJinja` partial template without layout (e.g. `"posts/post"` ->
    /// `app/views/posts/_post.html.jinja`) for use in Turbo Stream broadcasts.
    pub fn render(partial: &str, locals: minijinja::Value) -> Result<String> {
        crate::view::render_partial(partial, locals)
    }

    /// Renders a model's conventional partial (`"{TABLE}/{PARAM_KEY}"`, e.g.
    /// `"messages/message"` -> `app/views/messages/_message.html.jinja`) with the
    /// model bound under its `PARAM_KEY` local (`{ message => record }`).
    pub fn render_record<M: crate::Model>(record: &M) -> Result<String> {
        let partial = format!("{}/{}", M::TABLE, M::PARAM_KEY);
        let mut locals = std::collections::BTreeMap::new();
        locals.insert(M::PARAM_KEY, minijinja::Value::from_serialize(record));
        Self::render(&partial, minijinja::Value::from(locals))
    }

    /// Computes the raw pub/sub stream name for `streamable` (useful in tests with
    /// `assert_broadcasts(&TurboStreams::stream_name(&room), ...)`).
    pub fn stream_name(streamable: &(impl Broadcastable + ?Sized)) -> String {
        streamable.to_broadcasting_param()
    }

    /// Broadcasts a raw `<turbo-stream>` HTML payload to `streamable`.
    pub fn broadcast_stream_to(streamable: &(impl Broadcastable + ?Sized), turbo_stream_html: &str) -> Result<()> {
        let stream = streamable.to_broadcasting_param();
        crate::cable::broadcast(&stream, &turbo_stream_html)
    }

    pub fn broadcast_action_to(streamable: &(impl Broadcastable + ?Sized), action: &str, target: &str, html: &str) -> Result<()> {
        Self::broadcast_stream_to(streamable, &Self::action(action, target, html))
    }

    pub fn broadcast_append_to(streamable: &(impl Broadcastable + ?Sized), target: &str, html: &str) -> Result<()> {
        Self::broadcast_stream_to(streamable, &Self::append(target, html))
    }

    pub fn broadcast_prepend_to(streamable: &(impl Broadcastable + ?Sized), target: &str, html: &str) -> Result<()> {
        Self::broadcast_stream_to(streamable, &Self::prepend(target, html))
    }

    pub fn broadcast_replace_to(streamable: &(impl Broadcastable + ?Sized), target: &str, html: &str) -> Result<()> {
        Self::broadcast_stream_to(streamable, &Self::replace(target, html))
    }

    pub fn broadcast_update_to(streamable: &(impl Broadcastable + ?Sized), target: &str, html: &str) -> Result<()> {
        Self::broadcast_stream_to(streamable, &Self::update(target, html))
    }

    pub fn broadcast_before_to(streamable: &(impl Broadcastable + ?Sized), target: &str, html: &str) -> Result<()> {
        Self::broadcast_stream_to(streamable, &Self::before(target, html))
    }

    pub fn broadcast_after_to(streamable: &(impl Broadcastable + ?Sized), target: &str, html: &str) -> Result<()> {
        Self::broadcast_stream_to(streamable, &Self::after(target, html))
    }

    pub fn broadcast_remove_to(streamable: &(impl Broadcastable + ?Sized), target: &str) -> Result<()> {
        Self::broadcast_stream_to(streamable, &Self::remove(target))
    }

    pub fn broadcast_refresh_to(streamable: &(impl Broadcastable + ?Sized)) -> Result<()> {
        Self::broadcast_stream_to(streamable, &Self::refresh())
    }

    pub fn broadcast_append_partial_to(streamable: &(impl Broadcastable + ?Sized), target: &str, partial: &str, locals: minijinja::Value) -> Result<()> {
        let html = Self::render(partial, locals)?;
        Self::broadcast_append_to(streamable, target, &html)
    }

    pub fn broadcast_prepend_partial_to(streamable: &(impl Broadcastable + ?Sized), target: &str, partial: &str, locals: minijinja::Value) -> Result<()> {
        let html = Self::render(partial, locals)?;
        Self::broadcast_prepend_to(streamable, target, &html)
    }

    pub fn broadcast_replace_partial_to(streamable: &(impl Broadcastable + ?Sized), target: &str, partial: &str, locals: minijinja::Value) -> Result<()> {
        let html = Self::render(partial, locals)?;
        Self::broadcast_replace_to(streamable, target, &html)
    }

    pub fn broadcast_update_partial_to(streamable: &(impl Broadcastable + ?Sized), target: &str, partial: &str, locals: minijinja::Value) -> Result<()> {
        let html = Self::render(partial, locals)?;
        Self::broadcast_update_to(streamable, target, &html)
    }

    pub fn broadcast_before_partial_to(streamable: &(impl Broadcastable + ?Sized), target: &str, partial: &str, locals: minijinja::Value) -> Result<()> {
        let html = Self::render(partial, locals)?;
        Self::broadcast_before_to(streamable, target, &html)
    }

    pub fn broadcast_after_partial_to(streamable: &(impl Broadcastable + ?Sized), target: &str, partial: &str, locals: minijinja::Value) -> Result<()> {
        let html = Self::render(partial, locals)?;
        Self::broadcast_after_to(streamable, target, &html)
    }
}

/// Rails `Turbo::Broadcastable` convention methods on every [`crate::Model`].
///
/// Renders the model's conventional partial (`app/views/{TABLE}/_{PARAM_KEY}.html.jinja`)
/// with `{ PARAM_KEY => self }` and targets `M::TABLE` for append/prepend or
/// `dom_id(self)` for replace/update/remove:
///
/// ```ignore
/// impl Callbacks for Message {
///     fn after_create_commit(&self) -> Result<()> { self.broadcast_append_to(&self.room()?) }
///     fn after_update_commit(&self) -> Result<()> { self.broadcast_replace_to(&self.room()?) }
///     fn after_destroy_commit(&self) -> Result<()> { self.broadcast_remove_to(&self.room()?) }
/// }
/// ```
pub trait TurboBroadcast: crate::Model {
    /// Renders this record's partial and appends it to DOM target `Self::TABLE`.
    fn broadcast_append_to(&self, streamable: &(impl Broadcastable + ?Sized)) -> Result<()> {
        self.broadcast_append_to_target(streamable, Self::TABLE)
    }

    /// Renders this record's partial and appends it to an explicit DOM `target`.
    fn broadcast_append_to_target(&self, streamable: &(impl Broadcastable + ?Sized), target: &str) -> Result<()> {
        let html = TurboStreams::render_record(self)?;
        TurboStreams::broadcast_append_to(streamable, target, &html)
    }

    /// Renders this record's partial and prepends it to DOM target `Self::TABLE`.
    fn broadcast_prepend_to(&self, streamable: &(impl Broadcastable + ?Sized)) -> Result<()> {
        self.broadcast_prepend_to_target(streamable, Self::TABLE)
    }

    /// Renders this record's partial and prepends it to an explicit DOM `target`.
    fn broadcast_prepend_to_target(&self, streamable: &(impl Broadcastable + ?Sized), target: &str) -> Result<()> {
        let html = TurboStreams::render_record(self)?;
        TurboStreams::broadcast_prepend_to(streamable, target, &html)
    }

    /// Renders this record's partial and replaces DOM target `dom_id(self)`.
    fn broadcast_replace_to(&self, streamable: &(impl Broadcastable + ?Sized)) -> Result<()> {
        let html = TurboStreams::render_record(self)?;
        TurboStreams::broadcast_replace_to(streamable, &crate::view::dom_id(self), &html)
    }

    /// Renders this record's partial and updates DOM target `dom_id(self)`.
    fn broadcast_update_to(&self, streamable: &(impl Broadcastable + ?Sized)) -> Result<()> {
        let html = TurboStreams::render_record(self)?;
        TurboStreams::broadcast_update_to(streamable, &crate::view::dom_id(self), &html)
    }

    /// Broadcasts a Turbo Stream remove targeting `dom_id(self)`.
    fn broadcast_remove_to(&self, streamable: &(impl Broadcastable + ?Sized)) -> Result<()> {
        TurboStreams::broadcast_remove_to(streamable, &crate::view::dom_id(self))
    }

    /// Broadcasts a Turbo Stream page refresh to `streamable`.
    fn broadcast_refresh_to(&self, streamable: &(impl Broadcastable + ?Sized)) -> Result<()> {
        TurboStreams::broadcast_refresh_to(streamable)
    }
}

impl<M: crate::Model> TurboBroadcast for M {}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: [u8; 32] = [42; 32];

    #[test]
    fn signs_and_verifies_stream_names_and_rejects_tampering() {
        for name in ["Room:7:messages", "a👍🏾", "ab~", "foo--bar"] {
            let signed = sign_stream_name_with_key(name, &KEY);
            assert_eq!(verify_stream_name_with_key(&signed, &KEY).as_deref(), Some(name), "failed round-trip for {name:?}");
            assert_eq!(verify_stream_name_with_key(&format!("{signed}x"), &KEY), None);
            assert_eq!(verify_stream_name_with_key(&signed, &[99; 32]), None);
        }
        assert_eq!(verify_stream_name_with_key("not-signed", &KEY), None);
    }

    #[test]
    fn builds_escaped_turbo_stream_tags() {
        assert_eq!(
            TurboStreams::append("messages", "<p>hi</p>"),
            "<turbo-stream action=\"append\" target=\"messages\"><template><p>hi</p></template></turbo-stream>"
        );
        assert_eq!(TurboStreams::remove("post_\"1\""), "<turbo-stream action=\"remove\" target=\"post_&quot;1&quot;\"></turbo-stream>");
        assert_eq!(TurboStreams::refresh(), "<turbo-stream action=\"refresh\"></turbo-stream>");
    }
}
