//! Active Record's `generates_token_for`: signed tokens naming a record, a
//! purpose and an expiry, which stop working once the value they're bound to
//! changes, so a password reset link dies with the password it was sent for.
//!
//! ```no_run
//! # use std::time::Duration;
//! # use nails::prelude::*;
//! # #[nails::model]
//! # #[derive(Debug, Clone, Default)]
//! # pub struct User {
//! #     pub id: i64,
//! #     pub email_address: String,
//! # }
//! # impl Validations for User {}
//! impl GeneratesTokenFor for User {
//!     fn token_definition(&self, purpose: &str) -> Option<(Duration, String)> {
//!         match purpose {
//!             "email_confirmation" => Some((Duration::from_secs(24 * 60 * 60), self.email_address.clone())),
//!             _ => None,
//!         }
//!     }
//! }
//!
//! # fn confirm(user: User) -> nails::Result<()> {
//! let token = user.generate_token_for("email_confirmation");
//! let user = User::find_by_token_for("email_confirmation", &token)?;
//! # Ok(())
//! # }
//! ```
//!
//! A token is `{id}-{expires_at}-{signature}`. The signature is an HMAC over
//! the model, purpose, id, expiry and bound value, under a key derived from
//! `secret_key_base`; the bound value itself is never in the token.

use std::time::Duration;

use crate::error::{Error, Result};
use crate::record::Model;

pub trait GeneratesTokenFor: Model {
    /// `generates_token_for :purpose, expires_in: ... { value }`: how long a
    /// token for `purpose` lives and the value it's bound to, or `None` if
    /// this model issues no such token.
    fn token_definition(&self, purpose: &str) -> Option<(Duration, String)>;

    /// `record.generate_token_for(:purpose)`. Panics if `purpose` isn't defined.
    fn generate_token_for(&self, purpose: &str) -> String {
        let (expires_in, binding) = self.token_definition(purpose).unwrap_or_else(|| panic!("{} defines no token for {purpose:?}", Self::MODEL_NAME));
        generate(self, purpose, expires_in, &binding)
    }

    /// `Model.find_by_token_for(:purpose, token)`: the record, if the token is
    /// genuine, unexpired, for `purpose`, and its bound value is unchanged.
    fn find_by_token_for(purpose: &str, token: &str) -> Result<Option<Self>> {
        find_by_token(purpose, token, |record: &Self| record.token_definition(purpose).map(|(_, binding)| binding))
    }
}

/// A token for `record` and `purpose`, bound to `binding`.
pub fn generate<M: Model>(record: &M, purpose: &str, expires_in: Duration, binding: &str) -> String {
    let key = key().unwrap_or_else(|e| panic!("{e}"));
    let expires_at = now().saturating_add(i64::try_from(expires_in.as_secs()).unwrap_or(i64::MAX));
    encode(&key, M::MODEL_NAME, purpose, record.id(), expires_at, binding)
}

/// The record `token` was generated for, if it is valid for `purpose` and
/// `binding` still gives the value it was bound to.
pub fn find_by_token<M: Model>(purpose: &str, token: &str, binding: impl FnOnce(&M) -> Option<String>) -> Result<Option<M>> {
    let Some(claims) = unexpired(token) else {
        return Ok(None);
    };
    let Some(record) = M::find_by("id", claims.0)? else {
        return Ok(None);
    };
    let Some(binding) = binding(&record) else {
        return Ok(None);
    };
    Ok(signed(&key()?, M::MODEL_NAME, purpose, claims, &binding, token).then_some(record))
}

fn key() -> Result<[u8; 32]> {
    crate::app::current().map(|app| app.token_key()).ok_or_else(|| Error::Other("Tokens need a booted Nails application".into()))
}

fn now() -> i64 {
    jiff::tz::Offset::UTC.to_timestamp(crate::now()).expect("UTC datetime").as_second()
}

fn encode(key: &[u8; 32], model: &str, purpose: &str, id: i64, expires_at: i64, binding: &str) -> String {
    let signed = serde_json::json!([model, purpose, id, expires_at, binding]).to_string();
    format!("{id}-{expires_at}-{}", crate::session::sign(&signed, key))
}

/// The id and expiry a token claims, unless it has expired.
fn unexpired(token: &str) -> Option<(i64, i64)> {
    let mut parts = token.splitn(3, '-');
    let claims = (parts.next()?.parse().ok()?, parts.next()?.parse().ok()?);
    (claims.1 > now()).then_some(claims)
}

fn signed(key: &[u8; 32], model: &str, purpose: &str, (id, expires_at): (i64, i64), binding: &str, token: &str) -> bool {
    crate::session::constant_time_eq(encode(key, model, purpose, id, expires_at, binding).as_bytes(), token.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: [u8; 32] = [7; 32];

    fn verify(token: &str, purpose: &str, binding: &str) -> bool {
        unexpired(token).is_some_and(|claims| signed(&KEY, "User", purpose, claims, binding, token))
    }

    #[test]
    fn accepts_a_genuine_unexpired_token() {
        let token = encode(&KEY, "User", "password_reset", 42, now() + 900, "digest");
        assert!(token.starts_with("42-"));
        assert!(!token.contains("digest"), "the bound value isn't in the token");
        assert!(verify(&token, "password_reset", "digest"));
    }

    #[test]
    fn rejects_expired_tampered_and_misused_tokens() {
        assert!(!verify(&encode(&KEY, "User", "password_reset", 42, now() - 1, "digest"), "password_reset", "digest"));

        let expires_at = now() + 900;
        let token = encode(&KEY, "User", "password_reset", 42, expires_at, "digest");
        let signature = token.splitn(3, '-').nth(2).unwrap();
        assert!(!verify(&format!("43-{expires_at}-{signature}"), "password_reset", "digest"));
        assert!(!verify(&format!("42-{}-{signature}", expires_at + 9000), "password_reset", "digest"));
        assert!(!verify(&format!("042-{expires_at}-{signature}"), "password_reset", "digest"));
        assert!(!verify(&format!("{token}x"), "password_reset", "digest"));
        assert!(!verify("garbage", "password_reset", "digest"));

        assert!(!verify(&token, "email_confirmation", "digest"));
        assert_ne!(token, encode(&KEY, "Admin", "password_reset", 42, expires_at, "digest"));
        assert_ne!(token, encode(&[8; 32], "User", "password_reset", 42, expires_at, "digest"));
    }

    #[test]
    fn dies_when_the_bound_password_changes() {
        let digest = |password| bcrypt::hash(password, 4).unwrap();
        let old = digest("old password");
        let token = encode(&KEY, "User", "password_reset", 42, now() + 900, &old);
        assert!(verify(&token, "password_reset", &old));
        assert!(!verify(&token, "password_reset", &digest("new password")));
        assert!(!verify(&token, "password_reset", &digest("old password")), "a fresh salt invalidates it too");
    }
}
