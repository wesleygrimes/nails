//! Minimal synchronous HTTP/HTTPS client backed by `hyper` + `tokio-rustls`
//! with per-host HTTP/1.1 keep-alive connection pooling and timeouts, for
//! `S3Service` and `GcsService`, avoiding heavy cloud SDK dependency trees.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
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
const MAX_IDLE_PER_HOST: usize = 8;

type PoolKey = (String, String, u16);
type PooledSender = http1::SendRequest<Full<Bytes>>;

fn pool() -> &'static Mutex<HashMap<PoolKey, Vec<PooledSender>>> {
    static POOL: OnceLock<Mutex<HashMap<PoolKey, Vec<PooledSender>>>> = OnceLock::new();
    POOL.get_or_init(|| Mutex::new(HashMap::new()))
}

fn take_pooled(key: &PoolKey) -> Option<PooledSender> {
    let mut map = pool().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let list = map.get_mut(key)?;
    while let Some(sender) = list.pop() {
        if !sender.is_closed() {
            return Some(sender);
        }
    }
    None
}

fn return_pooled(key: PoolKey, sender: PooledSender) {
    if sender.is_closed() {
        return;
    }
    let mut map = pool().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let list = map.entry(key).or_default();
    if list.len() < MAX_IDLE_PER_HOST {
        list.push(sender);
    }
}

async fn connect_sender(scheme: &str, host: &str, port: u16) -> Result<PooledSender> {
    let tcp = timeout(CONNECT_TIMEOUT, TcpStream::connect((host, port)))
        .await
        .map_err(|_| Error::Storage(StorageError::Error(format!("timed out connecting to {host}:{port}"))))?
        .map_err(|e| Error::Storage(StorageError::Error(format!("connecting to {host}:{port}: {e}"))))?;

    if scheme == "https" {
        let server_name = ServerName::try_from(host.to_string()).map_err(|e| Error::Storage(StorageError::Error(format!("invalid TLS host {host}: {e}"))))?;
        let tls = timeout(CONNECT_TIMEOUT, tls_connector().connect(server_name, tcp))
            .await
            .map_err(|_| Error::Storage(StorageError::Error(format!("TLS handshake with {host} timed out"))))?
            .map_err(|e| Error::Storage(StorageError::Error(format!("TLS handshake with {host}: {e}"))))?;
        let (sender, conn) = http1::handshake(TokioIo::new(tls)).await.map_err(|e| Error::Storage(StorageError::Error(format!("HTTP handshake: {e}"))))?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        Ok(sender)
    } else {
        let (sender, conn) = http1::handshake(TokioIo::new(tcp)).await.map_err(|e| Error::Storage(StorageError::Error(format!("HTTP handshake: {e}"))))?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        Ok(sender)
    }
}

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

fn runtime() -> Result<&'static tokio::runtime::Runtime> {
    static RT: OnceLock<std::result::Result<tokio::runtime::Runtime, String>> = OnceLock::new();
    match RT.get_or_init(|| tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().map_err(|e| e.to_string())) {
        Ok(rt) => Ok(rt),
        Err(msg) => Err(Error::Storage(StorageError::Error(format!("nails-storage HTTP runtime init failed: {msg}")))),
    }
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
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    runtime()?.spawn(async move {
        let _ = tx.send(send_async(method, uri, headers, body).await);
    });
    rx.recv().map_err(|_| Error::Storage(StorageError::Error("HTTP request task cancelled".into())))?
}

fn build_request(
    method: &Method,
    scheme: &str,
    host: &str,
    port: u16,
    path_and_query: &str,
    headers: &[(String, String)],
    body: Bytes,
) -> Result<Request<Full<Bytes>>> {
    let mut req_builder = Request::builder().method(method.clone()).uri(path_and_query);
    let has_host = headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("host"));
    if !has_host {
        let host_header = if (scheme == "http" && port == 80) || (scheme == "https" && port == 443) { host.to_string() } else { format!("{host}:{port}") };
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
    req_builder.body(Full::new(body)).map_err(|e| Error::Storage(StorageError::Error(format!("building request: {e}"))))
}

async fn send_async(method: Method, uri: Uri, headers: Vec<(String, String)>, body: Vec<u8>) -> Result<HttpResponse> {
    let scheme = uri.scheme_str().unwrap_or("https").to_string();
    let host = uri.host().ok_or_else(|| Error::Storage(StorageError::Error(format!("URL missing host: {uri}"))))?.to_string();
    let port = uri.port_u16().unwrap_or(if scheme == "https" { 443 } else { 80 });
    let path_and_query = uri.path_and_query().map_or("/", http::uri::PathAndQuery::as_str).to_string();
    let body_bytes = Bytes::from(body);
    let pool_key = (scheme.clone(), host.clone(), port);

    // Try a pooled keep-alive connection first; if the peer closed it while idle, retry once on a fresh socket.
    let mut cached = take_pooled(&pool_key);
    let resp = timeout(REQUEST_TIMEOUT, async {
        let (sender, resp) = if let Some(mut pooled) = cached.take()
            && pooled.ready().await.is_ok()
        {
            let req = build_request(&method, &scheme, &host, port, &path_and_query, &headers, body_bytes.clone())?;
            if let Ok(r) = pooled.send_request(req).await {
                (pooled, r)
            } else {
                let mut fresh = connect_sender(&scheme, &host, port).await?;
                let req = build_request(&method, &scheme, &host, port, &path_and_query, &headers, body_bytes.clone())?;
                let r = fresh.send_request(req).await.map_err(|e| Error::Storage(StorageError::Error(format!("sending HTTP request: {e}"))))?;
                (fresh, r)
            }
        } else {
            let mut fresh = connect_sender(&scheme, &host, port).await?;
            let req = build_request(&method, &scheme, &host, port, &path_and_query, &headers, body_bytes.clone())?;
            let r = fresh.send_request(req).await.map_err(|e| Error::Storage(StorageError::Error(format!("sending HTTP request: {e}"))))?;
            (fresh, r)
        };

        let status = resp.status().as_u16();
        let resp_headers: Vec<(String, String)> = resp.headers().iter().map(|(k, v)| (k.as_str().to_string(), v.to_str().unwrap_or("").to_string())).collect();
        let close_requested = resp_headers.iter().any(|(k, v)| k.eq_ignore_ascii_case("connection") && v.eq_ignore_ascii_case("close"));
        let bytes =
            resp.into_body().collect().await.map_err(|e| Error::Storage(StorageError::Error(format!("reading response body: {e}"))))?.to_bytes().to_vec();
        if !close_requested && !sender.is_closed() {
            return_pooled(pool_key, sender);
        }
        Ok::<_, Error>(HttpResponse { status, headers: resp_headers, body: bytes })
    })
    .await
    .map_err(|_| Error::Storage(StorageError::Error(format!("HTTP request to {host}:{port} timed out"))))??;

    Ok(resp)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn reuses_keep_alive_connection_across_requests() {
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_bg = Arc::clone(&accepts);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            rt.block_on(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                tx.send(format!("http://{addr}")).unwrap();
                for _ in 0..4 {
                    let Ok((mut stream, _)) = listener.accept().await else { break };
                    accepts_bg.fetch_add(1, Ordering::SeqCst);
                    tokio::spawn(async move {
                        let mut buf = [0u8; 4096];
                        while let Ok(n) = stream.read(&mut buf).await {
                            if n == 0 {
                                break;
                            }
                            let resp = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok";
                            if stream.write_all(resp).await.is_err() {
                                break;
                            }
                        }
                    });
                }
            });
        });
        let base = rx.recv().unwrap();
        for _ in 0..3 {
            let resp = send("GET", &format!("{base}/ping"), &[], vec![]).unwrap();
            assert_eq!(resp.status, 200);
            assert_eq!(resp.body, b"ok");
        }
        // Calling from inside a separate Tokio runtime's spawn_blocking thread must not panic or fail
        let caller_rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let base_bg = base.clone();
        let resp = caller_rt
            .block_on(async move { tokio::task::spawn_blocking(move || send("GET", &format!("{base_bg}/ping"), &[], vec![])).await.unwrap() })
            .unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"ok");
        assert_eq!(accepts.load(Ordering::SeqCst), 1, "expected 4 sequential requests to reuse 1 TCP connection");
    }
}
