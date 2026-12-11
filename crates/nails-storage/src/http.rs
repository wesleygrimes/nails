//! Minimal synchronous HTTP/HTTPS client backed by `hyper` + `tokio-rustls`
//! for `S3Service` and `GcsService`, avoiding heavy cloud SDK dependency trees.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use http::header::{HeaderName, HeaderValue};
use http::{Method, Request, Uri};
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use nails::error::{Error, Result};
use nails::storage::StorageError;
use rustls::pki_types::ServerName;
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Clone, Debug)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpResponse {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }
}

fn runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("nails-storage HTTP runtime"))
}

fn tls_connector() -> TlsConnector {
    static CONFIG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    let cfg = CONFIG.get_or_init(|| {
        let mut root_store = rustls::RootCertStore::empty();
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let config = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()
            .expect("TLS protocol versions")
            .with_root_certificates(root_store)
            .with_no_client_auth();
        Arc::new(config)
    });
    TlsConnector::from(Arc::clone(cfg))
}

pub fn send(method: &str, url: &str, headers: &[(String, String)], body: Vec<u8>) -> Result<HttpResponse> {
    let method = Method::from_bytes(method.as_bytes()).map_err(|e| Error::Storage(StorageError::Error(format!("invalid HTTP method {method}: {e}"))))?;
    let uri: Uri = url.parse().map_err(|e| Error::Storage(StorageError::Error(format!("invalid URL {url}: {e}"))))?;
    let headers = headers.to_vec();
    let fut = send_async(method, uri, headers, body);
    if tokio::runtime::Handle::try_current().is_ok() {
        // Avoid nested `block_on` if called from within a tokio worker thread.
        std::thread::scope(|s| {
            s.spawn(move || runtime().block_on(fut)).join().map_err(|_| Error::Storage(StorageError::Error("HTTP request thread panicked".into())))?
        })
    } else {
        runtime().block_on(fut)
    }
}

async fn send_async(method: Method, uri: Uri, headers: Vec<(String, String)>, body: Vec<u8>) -> Result<HttpResponse> {
    let scheme = uri.scheme_str().unwrap_or("https");
    let host = uri.host().ok_or_else(|| Error::Storage(StorageError::Error(format!("URL missing host: {uri}"))))?.to_string();
    let port = uri.port_u16().unwrap_or(if scheme == "https" { 443 } else { 80 });
    let path_and_query = uri.path_and_query().map_or("/", http::uri::PathAndQuery::as_str);

    let mut req_builder = Request::builder().method(method).uri(path_and_query);
    let has_host = headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("host"));
    if !has_host {
        let host_header = if (scheme == "http" && port == 80) || (scheme == "https" && port == 443) { host.clone() } else { format!("{host}:{port}") };
        req_builder = req_builder.header("host", host_header);
    }
    let has_len = headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("content-length"));
    if !has_len {
        req_builder = req_builder.header("content-length", body.len().to_string());
    }
    for (k, v) in headers {
        let name = HeaderName::try_from(k.as_str()).map_err(|e| Error::Storage(StorageError::Error(format!("invalid header name {k}: {e}"))))?;
        let val = HeaderValue::try_from(v.as_str()).map_err(|e| Error::Storage(StorageError::Error(format!("invalid header value for {k}: {e}"))))?;
        req_builder = req_builder.header(name, val);
    }
    let req = req_builder.body(Full::new(Bytes::from(body))).map_err(|e| Error::Storage(StorageError::Error(format!("building request: {e}"))))?;

    let tcp = timeout(CONNECT_TIMEOUT, TcpStream::connect((host.as_str(), port)))
        .await
        .map_err(|_| Error::Storage(StorageError::Error(format!("timed out connecting to {host}:{port}"))))?
        .map_err(|e| Error::Storage(StorageError::Error(format!("connecting to {host}:{port}: {e}"))))?;

    let resp = timeout(REQUEST_TIMEOUT, async {
        let resp = if scheme == "https" {
            let server_name = ServerName::try_from(host.clone()).map_err(|e| Error::Storage(StorageError::Error(format!("invalid TLS host {host}: {e}"))))?;
            let tls =
                tls_connector().connect(server_name, tcp).await.map_err(|e| Error::Storage(StorageError::Error(format!("TLS handshake with {host}: {e}"))))?;
            let (mut sender, conn) =
                http1::handshake(TokioIo::new(tls)).await.map_err(|e| Error::Storage(StorageError::Error(format!("HTTP handshake: {e}"))))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            sender.send_request(req).await.map_err(|e| Error::Storage(StorageError::Error(format!("sending HTTPS request: {e}"))))?
        } else {
            let (mut sender, conn) =
                http1::handshake(TokioIo::new(tcp)).await.map_err(|e| Error::Storage(StorageError::Error(format!("HTTP handshake: {e}"))))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            sender.send_request(req).await.map_err(|e| Error::Storage(StorageError::Error(format!("sending HTTP request: {e}"))))?
        };

        let status = resp.status().as_u16();
        let resp_headers = resp.headers().iter().map(|(k, v)| (k.as_str().to_string(), v.to_str().unwrap_or("").to_string())).collect();
        let bytes =
            resp.into_body().collect().await.map_err(|e| Error::Storage(StorageError::Error(format!("reading response body: {e}"))))?.to_bytes().to_vec();
        Ok::<_, Error>(HttpResponse { status, headers: resp_headers, body: bytes })
    })
    .await
    .map_err(|_| Error::Storage(StorageError::Error(format!("HTTP request to {host}:{port} timed out"))))??;

    Ok(resp)
}
