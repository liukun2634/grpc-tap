use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use grpc_analytics::AnalyticsEngine;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

use crate::proxy::now_epoch_us;

/// Handle to a running Prometheus `/metrics` + `/healthz` HTTP server.
pub struct MetricsServerHandle {
    pub addr: SocketAddr,
    shutdown: Option<oneshot::Sender<()>>,
}

impl MetricsServerHandle {
    pub fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
    }
}

/// Renders Prometheus text exposition format (version 0.0.4) from current analytics state.
pub fn render_prometheus_metrics(
    engine: &Arc<Mutex<AnalyticsEngine>>,
    active_streams: &AtomicU64,
    dropped_events: &AtomicU64,
) -> String {
    let snap = engine
        .lock()
        .map(|e| e.snapshot(now_epoch_us()))
        .unwrap_or_else(|_| AnalyticsEngine::new(Default::default()).snapshot(now_epoch_us()));

    let active = active_streams.load(Ordering::Relaxed);
    let dropped = dropped_events
        .load(Ordering::Relaxed)
        .max(snap.dropped_events);

    let mut out = String::with_capacity(2048);

    let _ = writeln!(
        out,
        "# HELP grpctap_rpcs_total Total completed gRPC RPCs proxied by grpc-tap."
    );
    let _ = writeln!(out, "# TYPE grpctap_rpcs_total counter");
    let _ = writeln!(out, "grpctap_rpcs_total {}", snap.total_calls);

    let _ = writeln!(
        out,
        "# HELP grpctap_rpc_errors_total Total non-OK gRPC RPCs proxied by grpc-tap."
    );
    let _ = writeln!(out, "# TYPE grpctap_rpc_errors_total counter");
    let _ = writeln!(out, "grpctap_rpc_errors_total {}", snap.error_calls);

    let _ = writeln!(
        out,
        "# HELP grpctap_rpc_status_total Per-method gRPC status code counters."
    );
    let _ = writeln!(out, "# TYPE grpctap_rpc_status_total counter");
    for m in &snap.methods {
        let svc = escape_label(&m.service);
        let meth = escape_label(&m.method);
        for (status_label, count) in &m.status_counts {
            let code_name = status_label
                .split_whitespace()
                .next()
                .unwrap_or(status_label);
            let _ = writeln!(
                out,
                "grpctap_rpc_status_total{{service=\"{svc}\",method=\"{meth}\",code=\"{}\"}} {count}",
                escape_label(code_name)
            );
        }
    }

    let _ = writeln!(
        out,
        "# HELP grpctap_latency_microseconds End-to-end gRPC RPC latency in microseconds."
    );
    let _ = writeln!(out, "# TYPE grpctap_latency_microseconds summary");
    let _ = writeln!(
        out,
        "grpctap_latency_microseconds{{quantile=\"0.5\"}} {}",
        snap.latency.p50_us
    );
    let _ = writeln!(
        out,
        "grpctap_latency_microseconds{{quantile=\"0.95\"}} {}",
        snap.latency.p95_us
    );
    let _ = writeln!(
        out,
        "grpctap_latency_microseconds{{quantile=\"0.99\"}} {}",
        snap.latency.p99_us
    );
    let sum_us = (snap.latency.mean_us * snap.total_calls as f64).round() as u64;
    let _ = writeln!(out, "grpctap_latency_microseconds_sum {sum_us}");
    let _ = writeln!(
        out,
        "grpctap_latency_microseconds_count {}",
        snap.total_calls
    );

    let _ = writeln!(
        out,
        "# HELP grpctap_active_streams Currently in-flight HTTP/2 gRPC streams."
    );
    let _ = writeln!(out, "# TYPE grpctap_active_streams gauge");
    let _ = writeln!(out, "grpctap_active_streams {active}");

    let _ = writeln!(
        out,
        "# HELP grpctap_dropped_events_total Telemetry events dropped due to channel backpressure."
    );
    let _ = writeln!(out, "# TYPE grpctap_dropped_events_total counter");
    let _ = writeln!(out, "grpctap_dropped_events_total {dropped}");

    out
}

/// Starts a minimal, dependency-free HTTP/1.1 server for Prometheus `/metrics` and `/healthz`.
pub async fn start_metrics_server(
    listen_addr: SocketAddr,
    engine: Arc<Mutex<AnalyticsEngine>>,
    active_streams: Arc<AtomicU64>,
    dropped_events: Arc<AtomicU64>,
) -> Result<MetricsServerHandle, String> {
    let listener = TcpListener::bind(listen_addr)
        .await
        .map_err(|e| format!("failed to bind metrics server on {listen_addr}: {e}"))?;
    let local_addr = listener
        .local_addr()
        .map_err(|e| format!("failed to get metrics local_addr: {e}"))?;

    let (tx, mut rx) = oneshot::channel::<()>();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut rx => break,
                accepted = listener.accept() => {
                    let Ok((mut stream, _)) = accepted else { continue };
                    let engine = Arc::clone(&engine);
                    let active_streams = Arc::clone(&active_streams);
                    let dropped_events = Arc::clone(&dropped_events);
                    tokio::spawn(async move {
                        let mut buf = [0u8; 2048];
                        let n = match tokio::time::timeout(
                            std::time::Duration::from_secs(2),
                            stream.read(&mut buf),
                        ).await {
                            Ok(Ok(n)) if n > 0 => n,
                            _ => return,
                        };
                        let req_line = std::str::from_utf8(&buf[..n])
                            .unwrap_or("")
                            .lines()
                            .next()
                            .unwrap_or("");
                        let path = req_line.split_whitespace().nth(1).unwrap_or("/");

                        let (status, content_type, body) = match path {
                            "/metrics" => (
                                "200 OK",
                                "text/plain; version=0.0.4; charset=utf-8",
                                render_prometheus_metrics(&engine, &active_streams, &dropped_events),
                            ),
                            "/healthz" | "/readyz" => (
                                "200 OK",
                                "text/plain; charset=utf-8",
                                "ok\n".to_owned(),
                            ),
                            _ => (
                                "404 Not Found",
                                "text/plain; charset=utf-8",
                                "not found\n".to_owned(),
                            ),
                        };

                        let resp = format!(
                            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                        let _ = stream.shutdown().await;
                    });
                }
            }
        }
    });

    Ok(MetricsServerHandle {
        addr: local_addr,
        shutdown: Some(tx),
    })
}

fn escape_label(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}
