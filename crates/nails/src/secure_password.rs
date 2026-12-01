//! bcrypt digests behind `#[nails(has_secure_password)]`.

/// How long a `password_reset_token` lasts, like Rails 8.
pub const RESET_TOKEN_EXPIRES_IN: std::time::Duration = std::time::Duration::from_secs(15 * 60);

/// bcrypt only reads the first 72 bytes, so longer passwords fail validation
/// instead of being silently truncated.
pub const MAX_PASSWORD_BYTES: usize = 72;

/// Rails' `ActiveModel::SecurePassword.min_cost`: tests hash at bcrypt's
/// cheapest cost so fixtures and sign-ins stay fast.
const MIN_COST: u32 = 4;

fn cost() -> u32 {
    let env = crate::app::current().map(|app| app.env.clone()).or_else(|| std::env::var("NAILS_ENV").ok());
    if env.as_deref() == Some("test") { MIN_COST } else { bcrypt::DEFAULT_COST }
}

/// `BCrypt::Password.create(password)`, with a fresh random salt.
pub fn digest(password: &str) -> String {
    bcrypt::hash(password, cost()).expect("the bcrypt cost is in range and the OS has randomness")
}

/// Whether `password` matches `digest`, compared in constant time. A blank or
/// malformed digest never matches.
pub fn verify(password: &str, digest: &str) -> bool {
    bcrypt::verify(password, digest).unwrap_or(false)
}
