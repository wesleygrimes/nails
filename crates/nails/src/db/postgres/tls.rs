//! TLS for Postgres connections, honoring `sslmode` and `sslrootcert` the
//! way libpq does: `prefer` and `require` encrypt without checking the
//! server's certificate unless there's a root certificate to check it
//! against, `verify-ca` checks it, and `verify-full` checks the host name
//! too. Without `sslrootcert` (or with `sslrootcert=system`), certificates
//! are checked against the Mozilla roots in `webpki-roots`.

use std::sync::Arc;

use postgres::config::SslMode;
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{WebPkiSupportedAlgorithms, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{CertificateError, DigitallySignedStruct, RootCertStore, SignatureScheme};
use tokio_postgres_rustls::MakeRustlsConnect;

use super::error;
use crate::error::{Error, Result};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    Disable,
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

/// Parses `conninfo`, taking out the `sslmode` and `sslrootcert` that
/// `postgres::Config` can't read, and builds the TLS connector they ask for.
pub(super) fn config(conninfo: &str) -> Result<(postgres::Config, MakeRustlsConnect)> {
    let (rest, mode, rootcert) = split(conninfo)?;
    let mut config: postgres::Config = rest.parse().map_err(error)?;
    config.ssl_mode(match mode {
        Mode::Disable => SslMode::Disable,
        Mode::Prefer => SslMode::Prefer,
        Mode::Require | Mode::VerifyCa | Mode::VerifyFull => SslMode::Require,
    });
    Ok((config, connector(mode, rootcert.as_deref())?))
}

/// `conninfo` without `sslmode` and `sslrootcert`, and their values.
fn split(conninfo: &str) -> Result<(String, Mode, Option<String>)> {
    let mut mode = None;
    let mut rootcert = None;
    let mut take = |key: &str, value: String| {
        match key {
            "sslmode" => mode = Some(value),
            "sslrootcert" => rootcert = Some(value),
            _ => return true,
        }
        false
    };
    let rest = if conninfo.contains("://") {
        match conninfo.split_once('?') {
            Some((base, query)) => {
                let kept: Vec<&str> =
                    query.split('&').filter(|pair| form_urlencoded::parse(pair.as_bytes()).next().is_none_or(|(k, v)| take(&k, v.into_owned()))).collect();
                if kept.is_empty() { base.to_string() } else { format!("{base}?{}", kept.join("&")) }
            }
            None => conninfo.to_string(),
        }
    } else {
        pairs(conninfo)
            .into_iter()
            .filter_map(|(key, value)| take(key, value.clone()).then(|| format!("{key}='{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))))
            .collect::<Vec<_>>()
            .join(" ")
    };
    let mode = match mode.as_deref() {
        Some("disable") => Mode::Disable,
        None | Some("allow" | "prefer") => Mode::Prefer,
        Some("require") => Mode::Require,
        Some("verify-ca") => Mode::VerifyCa,
        Some("verify-full") => Mode::VerifyFull,
        Some(other) => return Err(Error::Other(format!("unknown sslmode {other:?} (expected disable, prefer, require, verify-ca or verify-full)"))),
    };
    Ok((rest, mode, rootcert))
}

/// Splits libpq `key=value` pairs, unquoting the values.
fn pairs(conninfo: &str) -> Vec<(&str, String)> {
    let mut out = vec![];
    let mut rest = conninfo.trim_start();
    while let Some((key, after)) = rest.split_once('=') {
        let after = after.trim_start();
        let mut value = String::new();
        let end = if let Some(quoted) = after.strip_prefix('\'') {
            let mut chars = quoted.char_indices();
            let mut end = after.len();
            while let Some((i, c)) = chars.next() {
                match c {
                    '\\' => value.extend(chars.next().map(|(_, c)| c)),
                    '\'' => {
                        end = i + 2;
                        break;
                    }
                    c => value.push(c),
                }
            }
            end
        } else {
            let end = after.find(char::is_whitespace).unwrap_or(after.len());
            value.push_str(&after[..end]);
            end
        };
        out.push((key.trim(), value));
        rest = after[end..].trim_start();
    }
    out
}

fn connector(mode: Mode, rootcert: Option<&str>) -> Result<MakeRustlsConnect> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let roots = match rootcert.filter(|_| mode != Mode::Disable) {
        Some("system") => Some(RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() }),
        Some(path) => Some(read_roots(path)?),
        None if matches!(mode, Mode::VerifyCa | Mode::VerifyFull) => Some(RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() }),
        None => None,
    };
    let webpki = match roots {
        Some(roots) => Some(
            WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider.clone()).build().map_err(|e| Error::Other(format!("Postgres TLS: {e}")))?,
        ),
        None => None,
    };
    let verifier = Verifier { webpki, check_host: mode == Mode::VerifyFull, algorithms: provider.signature_verification_algorithms };
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::Other(format!("Postgres TLS: {e}")))?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier))
        .with_no_client_auth();
    Ok(MakeRustlsConnect::new(config))
}

fn read_roots(path: &str) -> Result<RootCertStore> {
    let fail = |e: &dyn std::fmt::Display| Error::Other(format!("sslrootcert {path}: {e}"));
    let mut store = RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(path).map_err(|e| fail(&e))? {
        store.add(cert.map_err(|e| fail(&e))?).map_err(|e| fail(&e))?;
    }
    Ok(store)
}

#[derive(Debug)]
struct Verifier {
    /// `None` accepts any certificate.
    webpki: Option<Arc<WebPkiServerVerifier>>,
    check_host: bool,
    algorithms: WebPkiSupportedAlgorithms,
}

impl ServerCertVerifier for Verifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        let Some(webpki) = &self.webpki else {
            return Ok(ServerCertVerified::assertion());
        };
        match webpki.verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now) {
            Err(rustls::Error::InvalidCertificate(CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. })) if !self.check_host => {
                Ok(ServerCertVerified::assertion())
            }
            result => result,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, dss, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn takes_sslmode_out_of_urls() {
        let (rest, mode, rootcert) = split("postgres://u@db.example.com/app?sslmode=verify-full&sslrootcert=%2Fetc%2Fca.pem&application_name=x").unwrap();
        assert_eq!((rest.as_str(), mode, rootcert.as_deref()), ("postgres://u@db.example.com/app?application_name=x", Mode::VerifyFull, Some("/etc/ca.pem")));
        let (rest, mode, _) = split("postgres://u@db.example.com/app?sslmode=require").unwrap();
        assert_eq!((rest.as_str(), mode), ("postgres://u@db.example.com/app", Mode::Require));
        assert_eq!(split("postgresql://localhost/app").unwrap(), ("postgresql://localhost/app".into(), Mode::Prefer, None));
    }

    #[test]
    fn takes_sslmode_out_of_key_value_pairs() {
        let (rest, mode, rootcert) = split("dbname='blog' host=localhost sslmode='verify-ca' sslrootcert='/a b/it\\'s.pem'").unwrap();
        assert_eq!((rest.as_str(), mode, rootcert.as_deref()), ("dbname='blog' host='localhost'", Mode::VerifyCa, Some("/a b/it's.pem")));
        assert_eq!(split("dbname=blog sslmode = disable").unwrap().1, Mode::Disable);
        assert_eq!(split("dbname=blog sslmode=allow").unwrap().1, Mode::Prefer);
        assert!(split("dbname=blog sslmode=sometimes").is_err());
    }

    #[test]
    fn maps_modes_onto_the_driver() {
        let mode = |conninfo: &str| config(conninfo).unwrap().0.get_ssl_mode();
        assert_eq!(mode("dbname=blog"), SslMode::Prefer);
        assert_eq!(mode("dbname=blog sslmode=disable"), SslMode::Disable);
        assert_eq!(mode("dbname=blog sslmode=require"), SslMode::Require);
        assert_eq!(mode("postgres://localhost/blog?sslmode=verify-full"), SslMode::Require);
        assert!(config("dbname=blog sslmode=require sslrootcert=/nonexistent.pem").is_err());
        assert!(config("dbname=blog sslmode=disable sslrootcert=/nonexistent.pem").is_ok());
    }
}
