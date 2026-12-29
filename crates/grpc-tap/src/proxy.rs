use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine;
use bytes::Bytes;
use grpc_analytics::RpcEvent;
use grpc_codec::{
    DEFAULT_MAX_FRAME_SIZE, DecodeMode, GrpcEncoding, GrpcFrameDecoder, GrpcStatus, ProtoRegistry,
    RpcType, grpc_status_from_http, parse_grpc_path, percent_decode_grpc_message,
};
use http::{HeaderMap, Request, Response};
use http_body::{Body, Frame};
use hyper::body::Incoming;
use hyper::server::conn::http2;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};

use crate::client::{GrpcBoxBody, GrpcClient, UpstreamTarget};
use crate::demo::grpc_error_response;
use crate::fault::{FaultConfig, FaultInjector};
use crate::redact::redact_event;
use crate::tls::{ListenerTlsConfig, UpstreamTlsConfig, build_tls_acceptor};

/// Maximum decompressed payload size inspected for JSON decoding (2 MiB).
const MAX_INSPECT_PAYLOAD_BYTES: usize = 2 * 1024 * 1024;
/// Maximum raw protobuf bytes retained in `req_b64` for replay (256 KiB).
const MAX_REPLAY_CAPTURE_BYTES: usize = 256 * 1024;
/// Maximum sample frames decoded into JSON per streaming direction.
const MAX_DECODED_STREAM_SAMPLES: usize = 8;

/// Configuration for the transparent gRPC HTTP/2 proxy.
#[derive(Debug, Clone)]
pub struct ProxyConfig {
    pub listen_addr: SocketAddr,
    pub upstream: UpstreamTarget,
    pub upstream_tls: UpstreamTlsConfig,
    pub listener_tls: Option<ListenerTlsConfig>,
    pub fault: FaultConfig,
    pub upstream_pool_size: usize,
    pub capture_payloads: bool,
    pub redact: bool,
}

/// Handle to a running `grpc-tap` proxy server.
pub struct ProxyHandle {
    pub listen_addr: SocketAddr,
    pub dropped_events: Arc<AtomicU64>,
    pub active_streams: Arc<AtomicU64>,
    shutdown: Option<oneshot::Sender<()>>,
}

impl ProxyHandle {
    pub fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
    }

    /// Stops accepting new connections and waits up to `timeout` for in-flight RPC streams to finish.
    pub async fn shutdown_and_drain(mut self, timeout: Duration) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        let deadline = Instant::now() + timeout;
        while self.active_streams.load(Ordering::Relaxed) > 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

struct ActiveStreamGuard(Arc<AtomicU64>);

impl ActiveStreamGuard {
    fn enter(counter: &Arc<AtomicU64>) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(Arc::clone(counter))
    }
}

impl Drop for ActiveStreamGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

struct RawRpcTelemetry {
    rpc_id: u64,
    timestamp_us: u64,
    latency_us: u64,
    service: String,
    method: String,
    status_code: u32,
    status_message: String,
    req_bytes: u64,
    resp_bytes: u64,
    req_messages: u64,
    resp_messages: u64,
    req_samples: Vec<Bytes>,
    resp_samples: Vec<Bytes>,
    req_first_raw: Option<Bytes>,
    req_encoding: GrpcEncoding,
    resp_encoding: GrpcEncoding,
    req_headers: Vec<(String, String)>,
    resp_headers: Vec<(String, String)>,
    resp_trailers: Vec<(String, String)>,
    injected_fault: Option<String>,
    capture_payloads: bool,
    redact: bool,
}

struct ProxyState {
    client: GrpcClient,
    fault: FaultInjector,
    raw_tx: mpsc::Sender<RawRpcTelemetry>,
    telemetry_tx: mpsc::Sender<RpcEvent>,
    dropped_events: Arc<AtomicU64>,
    active_streams: Arc<AtomicU64>,
    next_rpc_id: AtomicU64,
    capture_payloads: bool,
    redact: bool,
}

/// Starts the transparent HTTP/2 gRPC reverse proxy (cleartext `h2c` or TLS/mTLS `h2`).
pub async fn start_proxy(
    config: ProxyConfig,
    registry: Arc<RwLock<ProtoRegistry>>,
    telemetry_tx: mpsc::Sender<RpcEvent>,
) -> Result<ProxyHandle, String> {
    let client = GrpcClient::with_tls(
        config.upstream.clone(),
        config.upstream_pool_size,
        config.upstream_tls.clone(),
    )?;
    let acceptor = match config.listener_tls {
        Some(ref tls_cfg) => Some(build_tls_acceptor(tls_cfg)?),
        None => None,
    };

    let listener = TcpListener::bind(config.listen_addr)
        .await
        .map_err(|e| format!("failed to bind proxy on {}: {e}", config.listen_addr))?;
    let local_addr = listener
        .local_addr()
        .map_err(|e| format!("failed to read proxy local_addr: {e}"))?;

    let dropped_events = Arc::new(AtomicU64::new(0));
    let active_streams = Arc::new(AtomicU64::new(0));
    let (raw_tx, mut raw_rx) = mpsc::channel::<RawRpcTelemetry>(4096);

    // Offload Protobuf/JSON decoding, redaction, and base64 encoding off the hot HTTP/2 forwarding path.
    let decoder_registry = Arc::clone(&registry);
    let decoder_out = telemetry_tx.clone();
    let decoder_dropped = Arc::clone(&dropped_events);
    tokio::spawn(async move {
        while let Some(raw) = raw_rx.recv().await {
            let event = build_decoded_event(raw, &decoder_registry);
            if decoder_out.try_send(event).is_err() {
                decoder_dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    });

    let state = Arc::new(ProxyState {
        client,
        fault: FaultInjector::new(config.fault),
        raw_tx,
        telemetry_tx,
        dropped_events: Arc::clone(&dropped_events),
        active_streams: Arc::clone(&active_streams),
        next_rpc_id: AtomicU64::new(1),
        capture_payloads: config.capture_payloads,
        redact: config.redact,
    });

    let (tx, mut rx) = oneshot::channel::<()>();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut rx => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { continue };
                    let _ = stream.set_nodelay(true);
                    let state = Arc::clone(&state);
                    let acceptor = acceptor.clone();
                    tokio::spawn(async move {
                        let service = service_fn(move |req| {
                            let state = Arc::clone(&state);
                            async move {
                                Ok::<_, std::convert::Infallible>(
                                    handle_proxy_request(req, state).await,
                                )
                            }
                        });
                        let mut builder = http2::Builder::new(TokioExecutor::new());
                        builder
                            .initial_stream_window_size(2 * 1024 * 1024)
                            .initial_connection_window_size(8 * 1024 * 1024)
                            .adaptive_window(true);
                        if let Some(acceptor) = acceptor {
                            if let Ok(tls_stream) = acceptor.accept(stream).await {
                                let _ = builder.serve_connection(TokioIo::new(tls_stream), service).await;
                            }
                        } else {
                            let _ = builder.serve_connection(TokioIo::new(stream), service).await;
                        }
                    });
                }
            }
        }
    });

    Ok(ProxyHandle {
        listen_addr: local_addr,
        dropped_events,
        active_streams,
        shutdown: Some(tx),
    })
}

#[derive(Default)]
struct StreamCapture {
    bytes: u64,
    messages: u64,
    decoder: GrpcFrameDecoder,
    samples: Vec<Bytes>,
    first_raw_payload: Option<Bytes>,
}

impl StreamCapture {
    fn observe_chunk(&mut self, data: &[u8], encoding: &GrpcEncoding, capture_payloads: bool) {
        self.bytes = self.bytes.saturating_add(data.len() as u64);
        if !capture_payloads {
            // Still count gRPC frames cheaply without decompressing/decoding when disabled.
            self.decoder.push(data);
            if let Ok(frames) = self.decoder.drain_frames() {
                self.messages = self.messages.saturating_add(frames.len() as u64);
            }
            return;
        }

        self.decoder.push(data);
        if let Ok(frames) = self.decoder.drain_frames() {
            for gf in frames {
                self.messages = self.messages.saturating_add(1);
                if self.samples.len() < MAX_DECODED_STREAM_SAMPLES
                    && let Ok(plain) = gf.decompressed_payload(encoding, MAX_INSPECT_PAYLOAD_BYTES)
                {
                    if self.first_raw_payload.is_none() && plain.len() <= MAX_REPLAY_CAPTURE_BYTES {
                        self.first_raw_payload = Some(plain.clone());
                    }
                    self.samples.push(plain);
                }
            }
        }
    }
}

/// Transparent pass-through body for incoming client request frames (supports Unary,
/// Client Streaming, and Bidi Streaming with zero re-encoding and zero buffering).
struct RequestTapBody {
    inner: Incoming,
    encoding: GrpcEncoding,
    capture_payloads: bool,
    capture: Arc<Mutex<StreamCapture>>,
}

impl Body for RequestTapBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match Pin::new(&mut self.inner).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref()
                    && let Ok(mut guard) = self.capture.lock()
                {
                    guard.observe_chunk(data, &self.encoding, self.capture_payloads);
                }
                Poll::Ready(Some(Ok(frame)))
            }
            other => other,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
}

struct RpcTelemetryContext {
    rpc_id: u64,
    started_at: Instant,
    timestamp_us: u64,
    service: String,
    method: String,
    http_status: u16,
    header_grpc_status: Option<u32>,
    header_grpc_message: Option<String>,
    req_encoding: GrpcEncoding,
    resp_encoding: GrpcEncoding,
    req_headers: Vec<(String, String)>,
    resp_headers: Vec<(String, String)>,
    injected_fault: Option<String>,
    req_capture: Arc<Mutex<StreamCapture>>,
    state: Arc<ProxyState>,
    _stream_guard: ActiveStreamGuard,
}

/// Transparent pass-through body for upstream response frames & HTTP/2 trailers.
/// Emits a non-blocking `RpcEvent` upon stream completion or drop.
struct ResponseTapBody {
    inner: Incoming,
    resp_capture: StreamCapture,
    trailer_grpc_status: Option<u32>,
    trailer_grpc_message: Option<String>,
    resp_trailers: Vec<(String, String)>,
    ctx: Option<RpcTelemetryContext>,
}

impl ResponseTapBody {
    fn emit_telemetry(&mut self, aborted: bool) {
        let Some(ctx) = self.ctx.take() else {
            return;
        };

        let latency_us = ctx.started_at.elapsed().as_micros() as u64;
        let (req_bytes, req_messages, req_samples, req_first_raw) = {
            if let Ok(mut guard) = ctx.req_capture.lock() {
                (
                    guard.bytes,
                    guard.messages,
                    std::mem::take(&mut guard.samples),
                    guard.first_raw_payload.take(),
                )
            } else {
                (0, 0, Vec::new(), None)
            }
        };

        let resp_bytes = self.resp_capture.bytes;
        let resp_messages = self.resp_capture.messages;
        let resp_samples = std::mem::take(&mut self.resp_capture.samples);

        let status_code = self
            .trailer_grpc_status
            .or(ctx.header_grpc_status)
            .unwrap_or_else(|| {
                if aborted {
                    GrpcStatus::Cancelled.code()
                } else {
                    grpc_status_from_http(ctx.http_status).code()
                }
            });

        let status_message = self
            .trailer_grpc_message
            .take()
            .or(ctx.header_grpc_message)
            .unwrap_or_default();

        let raw = RawRpcTelemetry {
            rpc_id: ctx.rpc_id,
            timestamp_us: ctx.timestamp_us,
            latency_us,
            service: ctx.service,
            method: ctx.method,
            status_code,
            status_message,
            req_bytes,
            resp_bytes,
            req_messages,
            resp_messages,
            req_samples,
            resp_samples,
            req_first_raw,
            req_encoding: ctx.req_encoding,
            resp_encoding: ctx.resp_encoding,
            req_headers: ctx.req_headers,
            resp_headers: ctx.resp_headers,
            resp_trailers: std::mem::take(&mut self.resp_trailers),
            injected_fault: ctx.injected_fault,
            capture_payloads: ctx.state.capture_payloads,
            redact: ctx.state.redact,
        };

        if ctx.state.raw_tx.try_send(raw).is_err() {
            ctx.state.dropped_events.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn build_decoded_event(
    raw: RawRpcTelemetry,
    registry_lock: &Arc<RwLock<ProtoRegistry>>,
) -> RpcEvent {
    let (rpc_type, req_json, resp_json, decode_mode) = {
        let registry = registry_lock.read().ok();
        let rpc_type = registry
            .as_ref()
            .and_then(|r| r.resolve_rpc_type(&raw.service, &raw.method))
            .unwrap_or_else(|| RpcType::infer_from_counts(raw.req_messages, raw.resp_messages));

        if raw.capture_payloads {
            let mut mode_label = "none".to_owned();
            let req_val = decode_samples(
                registry.as_deref(),
                &raw.service,
                &raw.method,
                &raw.req_samples,
                true,
                &mut mode_label,
            );
            let resp_val = decode_samples(
                registry.as_deref(),
                &raw.service,
                &raw.method,
                &raw.resp_samples,
                false,
                &mut mode_label,
            );
            (rpc_type, req_val, resp_val, mode_label)
        } else {
            (rpc_type, None, None, "disabled".to_owned())
        }
    };

    let req_b64 = if raw.redact {
        None
    } else {
        raw.req_first_raw
            .map(|b| base64::engine::general_purpose::STANDARD.encode(b))
    };

    let mut event = RpcEvent {
        timestamp_us: raw.timestamp_us,
        rpc_id: raw.rpc_id,
        service: raw.service,
        method: raw.method,
        rpc_type,
        status_code: raw.status_code,
        status_message: raw.status_message,
        latency_us: raw.latency_us,
        req_bytes: raw.req_bytes,
        resp_bytes: raw.resp_bytes,
        req_messages: raw.req_messages,
        resp_messages: raw.resp_messages,
        req_json,
        resp_json,
        req_b64,
        req_encoding: raw.req_encoding.as_str().to_owned(),
        resp_encoding: raw.resp_encoding.as_str().to_owned(),
        req_headers: raw.req_headers,
        resp_headers: raw.resp_headers,
        resp_trailers: raw.resp_trailers,
        decode_mode,
        injected_fault: raw.injected_fault,
    };
    if raw.redact {
        redact_event(&mut event);
    }
    event
}

impl Body for ResponseTapBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match Pin::new(&mut self.inner).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    let (encoding, capture) = match &self.ctx {
                        Some(c) => (c.resp_encoding.clone(), c.state.capture_payloads),
                        None => (GrpcEncoding::Identity, false),
                    };
                    self.resp_capture.observe_chunk(data, &encoding, capture);
                }
                if let Some(trailers) = frame.trailers_ref() {
                    if let Some(st) = extract_grpc_status(trailers) {
                        self.trailer_grpc_status = Some(st);
                    }
                    if let Some(msg) = extract_grpc_message(trailers) {
                        self.trailer_grpc_message = Some(msg);
                    }
                    self.resp_trailers = capture_headers(trailers);
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(err))) => {
                self.emit_telemetry(true);
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => {
                self.emit_telemetry(false);
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
}

impl Drop for ResponseTapBody {
    fn drop(&mut self) {
        if self.ctx.is_some() {
            self.emit_telemetry(true);
        }
    }
}

async fn handle_proxy_request(
    req: Request<Incoming>,
    state: Arc<ProxyState>,
) -> Response<GrpcBoxBody> {
    let stream_guard = ActiveStreamGuard::enter(&state.active_streams);
    let started_at = Instant::now();
    let timestamp_us = now_epoch_us();
    let rpc_id = state.next_rpc_id.fetch_add(1, Ordering::Relaxed);

    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_owned())
        .unwrap_or_else(|| "/".to_owned());
    let path_only = req.uri().path().to_owned();

    let (service, method) = match parse_grpc_path(&path_only) {
        Some(p) => (p.service, p.method),
        None => ("<non-grpc>".to_owned(), path_only.clone()),
    };

    let req_encoding = req
        .headers()
        .get("grpc-encoding")
        .and_then(|v| v.to_str().ok())
        .map(GrpcEncoding::parse)
        .unwrap_or(GrpcEncoding::Identity);
    let req_headers = if state.capture_payloads {
        capture_headers(req.headers())
    } else {
        Vec::new()
    };

    // Fast-path L7 fault injection (zero work when disabled).
    let fault_decision = state.fault.evaluate(&path_only);
    if !fault_decision.delay.is_zero() {
        tokio::time::sleep(fault_decision.delay).await;
    }
    if let Some(abort_status) = fault_decision.abort_status {
        let msg = format!(
            "grpc-tap injected fault ({})",
            fault_decision.label.as_deref().unwrap_or("status")
        );
        let mut event = RpcEvent {
            timestamp_us,
            rpc_id,
            service,
            method,
            rpc_type: RpcType::Unary,
            status_code: abort_status.code(),
            status_message: msg.clone(),
            latency_us: started_at.elapsed().as_micros() as u64,
            req_bytes: 0,
            resp_bytes: 0,
            req_messages: 0,
            resp_messages: 0,
            req_json: None,
            resp_json: None,
            req_b64: None,
            req_encoding: req_encoding.as_str().to_owned(),
            resp_encoding: "identity".to_owned(),
            req_headers,
            resp_headers: Vec::new(),
            resp_trailers: vec![
                ("grpc-status".into(), abort_status.code().to_string()),
                ("grpc-message".into(), msg.clone()),
            ],
            decode_mode: "fault".to_owned(),
            injected_fault: fault_decision.label,
        };
        if state.redact {
            redact_event(&mut event);
        }
        if state.telemetry_tx.try_send(event).is_err() {
            state.dropped_events.fetch_add(1, Ordering::Relaxed);
        }
        return grpc_error_response(abort_status, &msg);
    }

    let (mut parts, incoming_body) = req.into_parts();
    match state.client.target().build_request_uri(&path_and_query) {
        Ok(uri) => parts.uri = uri,
        Err(e) => {
            return grpc_error_response(GrpcStatus::Internal, &format!("URI build error: {e}"));
        }
    }
    parts.version = http::Version::HTTP_2;
    // Remove hop-by-hop host header so HTTP/2 :authority is clean.
    parts.headers.remove(http::header::HOST);

    let req_capture = Arc::new(Mutex::new(StreamCapture {
        decoder: GrpcFrameDecoder::new(DEFAULT_MAX_FRAME_SIZE),
        ..Default::default()
    }));

    let tap_req_body = GrpcBoxBody::new(RequestTapBody {
        inner: incoming_body,
        encoding: req_encoding.clone(),
        capture_payloads: state.capture_payloads,
        capture: Arc::clone(&req_capture),
    });

    let upstream_req = Request::from_parts(parts, tap_req_body);

    match state.client.send_request(upstream_req).await {
        Ok(upstream_resp) => {
            let (resp_parts, resp_body) = upstream_resp.into_parts();
            let http_status = resp_parts.status.as_u16();
            let header_grpc_status = extract_grpc_status(&resp_parts.headers);
            let header_grpc_message = extract_grpc_message(&resp_parts.headers);
            let resp_encoding = resp_parts
                .headers
                .get("grpc-encoding")
                .and_then(|v| v.to_str().ok())
                .map(GrpcEncoding::parse)
                .unwrap_or(GrpcEncoding::Identity);
            let resp_headers = if state.capture_payloads {
                capture_headers(&resp_parts.headers)
            } else {
                Vec::new()
            };

            let tap_resp_body = ResponseTapBody {
                inner: resp_body,
                resp_capture: StreamCapture {
                    decoder: GrpcFrameDecoder::new(DEFAULT_MAX_FRAME_SIZE),
                    ..Default::default()
                },
                trailer_grpc_status: None,
                trailer_grpc_message: None,
                resp_trailers: Vec::new(),
                ctx: Some(RpcTelemetryContext {
                    rpc_id,
                    started_at,
                    timestamp_us,
                    service,
                    method,
                    http_status,
                    header_grpc_status,
                    header_grpc_message,
                    req_encoding,
                    resp_encoding,
                    req_headers,
                    resp_headers,
                    injected_fault: fault_decision.label,
                    req_capture,
                    state: Arc::clone(&state),
                    _stream_guard: stream_guard,
                }),
            };

            Response::from_parts(resp_parts, GrpcBoxBody::new(tap_resp_body))
        }
        Err(err) => {
            let mut event = RpcEvent {
                timestamp_us,
                rpc_id,
                service,
                method,
                rpc_type: RpcType::Unary,
                status_code: GrpcStatus::Unavailable.code(),
                status_message: err.clone(),
                latency_us: started_at.elapsed().as_micros() as u64,
                req_bytes: 0,
                resp_bytes: 0,
                req_messages: 0,
                resp_messages: 0,
                req_json: None,
                resp_json: None,
                req_b64: None,
                req_encoding: req_encoding.as_str().to_owned(),
                resp_encoding: "identity".to_owned(),
                req_headers,
                resp_headers: Vec::new(),
                resp_trailers: Vec::new(),
                decode_mode: "upstream_error".to_owned(),
                injected_fault: fault_decision.label,
            };
            if state.redact {
                redact_event(&mut event);
            }
            if state.telemetry_tx.try_send(event).is_err() {
                state.dropped_events.fetch_add(1, Ordering::Relaxed);
            }
            grpc_error_response(GrpcStatus::Unavailable, &err)
        }
    }
}

fn decode_samples(
    registry: Option<&ProtoRegistry>,
    service: &str,
    method: &str,
    samples: &[Bytes],
    is_request: bool,
    mode_out: &mut String,
) -> Option<Value> {
    if samples.is_empty() {
        return None;
    }

    let mut decoded_values = Vec::with_capacity(samples.len());
    for raw in samples {
        let decoded = match registry {
            Some(reg) if is_request => reg.decode_request(service, method, raw),
            Some(reg) => reg.decode_response(service, method, raw),
            None => ProtoRegistry::new().decode_request(service, method, raw),
        };
        let label = match &decoded.mode {
            DecodeMode::Schema { .. } => "schema",
            DecodeMode::Schemaless => "schemaless",
            DecodeMode::RawFallback { .. } => "raw",
        };
        if *mode_out == "none" || label == "schema" {
            *mode_out = label.to_owned();
        }
        decoded_values.push(decoded.json);
    }

    if decoded_values.len() == 1 {
        decoded_values.pop()
    } else {
        Some(Value::Array(decoded_values))
    }
}

fn extract_grpc_status(headers: &HeaderMap) -> Option<u32> {
    headers
        .get("grpc-status")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u32>().ok())
}

fn extract_grpc_message(headers: &HeaderMap) -> Option<String> {
    headers
        .get("grpc-message")
        .and_then(|v| v.to_str().ok())
        .map(percent_decode_grpc_message)
}

fn capture_headers(headers: &HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .take(32)
        .map(|(k, v)| {
            let val = v.to_str().unwrap_or("<binary>").to_owned();
            (k.as_str().to_owned(), val)
        })
        .collect()
}

pub fn now_epoch_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(0)
}
