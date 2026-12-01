//! Encrypted credentials, like `Rails.application.credentials`.
//!
//! `config/credentials.yml.enc` holds YAML encrypted with AES-128-GCM under
//! the 32-hex-char key in `config/master.key` (or `NAILS_MASTER_KEY`). A
//! per-environment pair `config/credentials/<env>.yml.enc` +
//! `config/credentials/<env>.key` takes precedence when present. The file
//! format is Rails' `base64(data)--base64(iv)--base64(tag)`, but the payload
//! is plain YAML rather than Ruby Marshal, so files aren't interchangeable.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use aes_gcm::aead::{Aead, Generate, KeyInit, Nonce, Payload};
use aes_gcm::{Aes128Gcm, Aes256Gcm, Key};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;

use crate::error::{Error, Result};

const TAG_LEN: usize = 16;

/// A new random master key: 32 hex characters (128 bits), like Rails.
pub fn generate_key() -> String {
    let key = Key::<Aes128Gcm>::generate();
    hex::encode(key)
}

fn parse_key(key_hex: &str) -> Result<[u8; 16]> {
    let bytes = hex::decode(key_hex.trim()).map_err(|_| Error::Other("master key must be 32 hex characters".into()))?;
    bytes.try_into().map_err(|_| Error::Other("master key must be 32 hex characters (128 bits)".into()))
}

fn join(ciphertext_and_tag: &[u8], iv: &[u8]) -> String {
    let (data, tag) = ciphertext_and_tag.split_at(ciphertext_and_tag.len() - TAG_LEN);
    format!("{}--{}--{}", B64.encode(data), B64.encode(iv), B64.encode(tag))
}

fn split(message: &str) -> Result<(Vec<u8>, Vec<u8>)> {
    let parts: Vec<&str> = message.trim().split("--").collect();
    let [data, iv, tag] = parts[..] else {
        return Err(Error::Other("encrypted message is malformed".into()));
    };
    let decode = |s: &str| B64.decode(s).map_err(|_| Error::Other("encrypted message is malformed".into()));
    let mut combined = decode(data)?;
    combined.extend(decode(tag)?);
    Ok((combined, decode(iv)?))
}

/// Encrypts with AES-128-GCM under a hex master key.
pub fn encrypt(plaintext: &[u8], key_hex: &str) -> Result<String> {
    let cipher = Aes128Gcm::new(&parse_key(key_hex)?.into());
    let iv = Nonce::<Aes128Gcm>::generate();
    let sealed = cipher.encrypt(&iv, plaintext).map_err(|_| Error::Other("encryption failed".into()))?;
    Ok(join(&sealed, &iv))
}

/// Decrypts and authenticates; fails on a wrong key or tampered data.
pub fn decrypt(message: &str, key_hex: &str) -> Result<Vec<u8>> {
    let cipher = Aes128Gcm::new(&parse_key(key_hex)?.into());
    let (sealed, iv) = split(message)?;
    let iv = Nonce::<Aes128Gcm>::try_from(&iv[..]).map_err(|_| Error::Other("encrypted message is malformed".into()))?;
    cipher
        .decrypt(&iv, sealed.as_ref())
        .map_err(|_| Error::Other("ActiveSupport::MessageEncryptor::InvalidMessage (wrong master key, or the file was modified)".into()))
}

/// AES-256-GCM with a raw 32-byte key, used for encrypted cookies. `aad` is
/// authenticated but not encrypted: a message only decrypts with the same one.
pub(crate) fn encrypt_256(plaintext: &[u8], key: &[u8; 32], aad: &[u8]) -> String {
    let cipher = Aes256Gcm::new(&(*key).into());
    let iv = Nonce::<Aes256Gcm>::generate();
    let sealed = cipher.encrypt(&iv, Payload { msg: plaintext, aad }).expect("AES-GCM encryption cannot fail for in-memory data");
    join(&sealed, &iv)
}

pub(crate) fn decrypt_256(message: &str, key: &[u8; 32], aad: &[u8]) -> Option<Vec<u8>> {
    let cipher = Aes256Gcm::new(&(*key).into());
    let (sealed, iv) = split(message).ok()?;
    let iv = Nonce::<Aes256Gcm>::try_from(&iv[..]).ok()?;
    cipher.decrypt(&iv, Payload { msg: &sealed, aad }).ok()
}

/// Rails' key generator: PBKDF2-HMAC-SHA256, 1000 iterations.
pub(crate) fn derive_key(secret: &[u8], salt: &str) -> [u8; 32] {
    let mut key = [0u8; 32];
    pbkdf2::pbkdf2_hmac::<sha2::Sha256>(secret, salt.as_bytes(), 1000, &mut key);
    key
}

/// Where an environment's credentials and key live: the per-environment pair
/// if it exists, else `config/credentials.yml.enc` + `config/master.key`.
pub fn paths(root: &Path, env: &str) -> (PathBuf, PathBuf) {
    let per_env = root.join(format!("config/credentials/{env}.yml.enc"));
    if per_env.exists() {
        (per_env, root.join(format!("config/credentials/{env}.key")))
    } else {
        (root.join("config/credentials.yml.enc"), root.join("config/master.key"))
    }
}

/// `NAILS_MASTER_KEY`, else the key file.
pub fn read_key(key_path: &Path) -> Option<String> {
    std::env::var("NAILS_MASTER_KEY").ok().or_else(|| std::fs::read_to_string(key_path).ok()).map(|k| k.trim().to_string())
}

/// Decrypts an environment's credentials to YAML text, if they exist.
pub fn read(root: &Path, env: &str) -> Result<Option<String>> {
    let (file, key_path) = paths(root, env);
    let Ok(message) = std::fs::read_to_string(&file) else {
        return Ok(None);
    };
    let key = read_key(&key_path)
        .ok_or_else(|| Error::Other(format!("Missing encryption key to decrypt {}. Set NAILS_MASTER_KEY or create {}.", file.display(), key_path.display())))?;
    let plain = decrypt(&message, &key)?;
    String::from_utf8(plain).map(Some).map_err(|_| Error::Other("credentials are not UTF-8".into()))
}

/// Encrypts YAML text into an environment's credentials file.
pub fn write(root: &Path, env: &str, yaml: &str) -> Result<()> {
    serde_yaml::from_str::<serde_yaml::Value>(yaml).map_err(|e| Error::Other(format!("credentials are not valid YAML: {e}")))?;
    let (file, key_path) = paths(root, env);
    let key = read_key(&key_path).ok_or_else(|| Error::Other(format!("Missing encryption key {}", key_path.display())))?;
    std::fs::write(file, encrypt(yaml.as_bytes(), &key)? + "\n")?;
    Ok(())
}

/// The decrypted credentials.
#[derive(Debug, Default)]
pub struct Credentials {
    yaml: serde_yaml::Value,
}

impl Credentials {
    pub fn parse(yaml: &str) -> Result<Self> {
        let yaml = serde_yaml::from_str(yaml).map_err(|e| Error::Other(format!("credentials are not valid YAML: {e}")))?;
        Ok(Self { yaml })
    }

    /// `credentials.dig(:aws, :access_key_id)`
    pub fn dig(&self, keys: &[&str]) -> Option<&serde_yaml::Value> {
        keys.iter().try_fold(&self.yaml, |node, key| node.get(*key))
    }

    /// `credentials.aws.access_key_id` is `credentials().get("aws.access_key_id")`.
    pub fn get(&self, dotted: &str) -> Option<String> {
        let keys: Vec<&str> = dotted.split('.').collect();
        match self.dig(&keys)? {
            serde_yaml::Value::String(s) => Some(s.clone()),
            serde_yaml::Value::Number(n) => Some(n.to_string()),
            serde_yaml::Value::Bool(b) => Some(b.to_string()),
            serde_yaml::Value::Null => None,
            other => serde_yaml::to_string(other).ok(),
        }
    }

    pub fn secret_key_base(&self) -> Option<String> {
        self.get("secret_key_base")
    }
}

static CREDENTIALS: OnceLock<Credentials> = OnceLock::new();

/// `Rails.application.credentials`. Empty when the app has none; panics with
/// Rails' message when the file exists but the key is missing or wrong.
pub fn credentials() -> &'static Credentials {
    CREDENTIALS.get_or_init(|| {
        let (root, env) = match crate::app::current() {
            Some(app) => (app.root.clone(), app.env.clone()),
            None => (std::env::current_dir().unwrap_or_default(), std::env::var("NAILS_ENV").unwrap_or_else(|_| "development".into())),
        };
        match read(&root, &env) {
            Ok(Some(yaml)) => Credentials::parse(&yaml).unwrap_or_else(|e| panic!("{e}")),
            Ok(None) => Credentials::default(),
            Err(e) => panic!("{e}"),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_and_tamper() {
        let key = generate_key();
        assert_eq!(key.len(), 32);
        let sealed = encrypt(b"aws:\n  key: abc\n", &key).unwrap();
        assert_eq!(sealed.split("--").count(), 3);
        assert_eq!(decrypt(&sealed, &key).unwrap(), b"aws:\n  key: abc\n");
        assert!(decrypt(&sealed, &generate_key()).is_err());
        let tampered = sealed.replacen(|c: char| c.is_ascii_alphabetic(), "Z", 1);
        assert!(tampered == sealed || decrypt(&tampered, &key).is_err());

        let creds = Credentials::parse("aws:\n  access_key_id: AKIA\nport: 25\n").unwrap();
        assert_eq!(creds.get("aws.access_key_id").as_deref(), Some("AKIA"));
        assert_eq!(creds.get("port").as_deref(), Some("25"));
        assert_eq!(creds.get("missing.key"), None);

        let k = [7u8; 32];
        let cookie = encrypt_256(b"{}", &k, b"a");
        assert_eq!(decrypt_256(&cookie, &k, b"a").as_deref(), Some(&b"{}"[..]));
        assert!(decrypt_256(&cookie, &[8u8; 32], b"a").is_none());
        assert!(decrypt_256(&cookie, &k, b"b").is_none());
    }
}

#[cfg(test)]
mod compatibility {
    //! Values written by earlier versions of Nails (and its crypto crates).
    //! Apps have credentials files and cookies in these formats, so they
    //! must keep decrypting and verifying after dependency upgrades.

    #[test]
    fn reads_what_earlier_versions_wrote() {
        let key = "000102030405060708090a0b0c0d0e0f";
        assert_eq!(super::decrypt("0+iHATnuy7cJQ6skaxKOig==--bC0NNKrtGxa9Rkuz--sMNSOQtOA4W2CeikvXIZPA==", key).unwrap(), b"aws:\n  key: abc\n");
        assert_eq!(hex::encode(super::derive_key(b"test-secret", "signed cookie")), "3b4752c92116f23a0db2637a55e520854d05266e130d7f8fec9c92ca73f1fb53");
        let cookie_key = super::derive_key(b"test-secret", "authenticated encrypted cookie");
        assert_eq!(super::decrypt_256("7KOZ5PsazhS8zhmUkGI=--n6iEF1TosyLAj+ot--cmcWJnMqJ/XcFUhS0Fg2Ig==", &cookie_key, b"").unwrap(), b"{\"user_id\":42}");
        assert_eq!(crate::session::sign("payload", b"secret"), "uC_LeRrOxXhZuYm0MKgmSIzi5Hn9-SMmvQoug3WkK6Q");
    }

    #[test]
    fn round_trips_with_fresh_keys() {
        let key = super::generate_key();
        assert_eq!(key.len(), 32);
        let sealed = super::encrypt(b"hello", &key).unwrap();
        assert_eq!(super::decrypt(&sealed, &key).unwrap(), b"hello");
        assert_ne!(super::encrypt(b"hello", &key).unwrap(), sealed, "a fresh nonce every time");
    }
}
