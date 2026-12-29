use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use http::Uri;
use http_body_util::combinators::BoxBody;
use hyper::client::conn::http2;
use hyper::{Request, Response};
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls::pki_types::ServerName;
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio_rustls::TlsConnector;

pub type GrpcBoxBody = BoxBody<Bytes, hyper::Error>;

/// Parsed upstream endpoint information.
#[derive(Debug, Clone)]
pub struct UpstreamTarget {
    pub raw_uri: String,
    pub scheme: String,
    pub authority: String,
    pub host: String,
    pub port: u16,
    pub use_tls: bool,
}

impl UpstreamTarget {
    pub fn parse(raw: &str) -> Result<Self, String> {
        let normalized = if raw.contains("://") {
            raw.to_owned()
        } else {
            format!("http://{raw}")
        };
        let uri: Uri = normalized
            .parse()
            .map_err(|e| format!("invalid upstream URI '{raw}': {e}"))?;
        let scheme = uri.scheme_str().unwrap_or("http").to_ascii_lowercase();
        let use_tls = match scheme.as_str() {
            "http" => false,
            "https" => true,
            other => return Err(format!("unsupported upstream scheme '{other}'")),
        };
        let authority = uri
            .authority()
            .ok_or_else(|| format!("upstream URI '{raw}' missing host"))?
            .clone();
        let host = authority.host().to_owned();
        let port = authority
            .port_u16()
            .unwrap_or(if use_tls { 443 } else { 80 });
        Ok(Self {
            raw_uri: normalized,
            scheme,
            authority: authority.to_string(),
            host,
            port,
            use_tls,
        })
    }

    pub fn build_request_uri(&self, path_and_query: &str) -> Result<Uri, http::Error> {
        let pq = if path_and_query.starts_with('/') {
            path_and_query.to_owned()
        } else {
            format!("/{path_and_query}")
        };
        Uri::builder()
            .scheme(self.scheme.as_str())
            .authority(self.authority.as_str())
            .path_and_query(pq)
            .build()
    }
}

/// Multiplexed HTTP/2 gRPC client supporting both cleartext `h2c` and TLS (`ALPN: h2`)
/// with automatic reconnection and optional connection striping.
#[derive(Clone)]
pub struct GrpcClient {
    target: Arc<UpstreamTarget>,
    tls: Option<Arc<TlsConnector>>,
    slots: Arc<Vec<Slot>>,
    next_slot: Arc<AtomicUsize>,
}

struct Slot {
    cached: std::sync::RwLock<Option<http2::SendRequest<GrpcBoxBody>>>,
    connect_lock: Mutex<()>,
}

impl GrpcClient {
    pub fn new(target: UpstreamTarget, pool_size: usize) -> Result<Self, String> {
        let tls = if target.use_tls {
            let mut root_store = rustls::RootCertStore::empty();
            root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            #[allow(deprecated)]
            let provider = rustls::crypto::ring::default_provider().into();
            let mut cfg = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|e| format!("TLS config error: {e}"))?
                .with_root_certificates(root_store)
                .with_no_client_auth();
            cfg.alpn_protocols = vec![b"h2".to_vec()];
            Some(Arc::new(TlsConnector::from(Arc::new(cfg))))
        } else {
            None
        };

        let count = pool_size.max(1);
        let mut slots = Vec::with_capacity(count);
        for _ in 0..count {
            slots.push(Slot {
                cached: std::sync::RwLock::new(None),
                connect_lock: Mutex::new(()),
            });
        }

        Ok(Self {
            target: Arc::new(target),
            tls,
            slots: Arc::new(slots),
            next_slot: Arc::new(AtomicUsize::new(0)),
        })
    }

    pub fn target(&self) -> &UpstreamTarget {
        &self.target
    }

    /// Sends an HTTP/2 request (unary or streaming) and returns the streaming response.
    pub async fn send_request(
        &self,
        req: Request<GrpcBoxBody>,
    ) -> Result<Response<hyper::body::Incoming>, String> {
        let slot_idx = self.next_slot.fetch_add(1, Ordering::Relaxed) % self.slots.len();
        let mut sender = self.get_or_connect(slot_idx).await?;
        sender
            .ready()
            .await
            .map_err(|e| format!("upstream HTTP/2 sender not ready: {e}"))?;
        sender
            .send_request(req)
            .await
            .map_err(|e| format!("upstream HTTP/2 request failed: {e}"))
    }

    async fn get_or_connect(
        &self,
        slot_idx: usize,
    ) -> Result<http2::SendRequest<GrpcBoxBody>, String> {
        let slot = &self.slots[slot_idx];
        if let Ok(guard) = slot.cached.read()
            && let Some(ref existing) = *guard
            && !existing.is_closed()
        {
            return Ok(existing.clone());
        }

        let _connecting = slot.connect_lock.lock().await;
        if let Ok(guard) = slot.cached.read()
            && let Some(ref existing) = *guard
            && !existing.is_closed()
        {
            return Ok(existing.clone());
        }

        let sender = self.connect_fresh().await?;
        if let Ok(mut guard) = slot.cached.write() {
            *guard = Some(sender.clone());
        }
        Ok(sender)
    }

    async fn connect_fresh(&self) -> Result<http2::SendRequest<GrpcBoxBody>, String> {
        let addr = format!("{}:{}", self.target.host, self.target.port);
        let stream = TcpStream::connect(&addr)
            .await
            .map_err(|e| format!("failed to connect to upstream {addr}: {e}"))?;
        let _ = stream.set_nodelay(true);

        let mut builder = http2::Builder::new(TokioExecutor::new());
        builder
            .initial_stream_window_size(2 * 1024 * 1024)
            .initial_connection_window_size(8 * 1024 * 1024)
            .adaptive_window(true);

        if let Some(ref connector) = self.tls {
            let server_name = ServerName::try_from(self.target.host.clone())
                .map_err(|e| format!("invalid TLS server name '{}': {e}", self.target.host))?;
            let tls_stream = connector
                .connect(server_name, stream)
                .await
                .map_err(|e| format!("TLS handshake failed for {addr}: {e}"))?;
            let (sender, conn) = builder
                .handshake(TokioIo::new(tls_stream))
                .await
                .map_err(|e| format!("HTTP/2 TLS handshake failed for {addr}: {e}"))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            Ok(sender)
        } else {
            let (sender, conn) = builder
                .handshake(TokioIo::new(stream))
                .await
                .map_err(|e| format!("HTTP/2 cleartext handshake failed for {addr}: {e}"))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            Ok(sender)
        }
    }
}
