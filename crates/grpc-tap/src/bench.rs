use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Instant;

use bytes::Bytes;
use grpc_analytics::format_us;
use grpc_codec::{ProtoRegistry, encode_grpc_frame};
use hdrhistogram::Histogram;
use http::Request;
use http_body_util::{BodyExt, Full};
use prost::Message;
use tokio::sync::mpsc;

use crate::client::{GrpcBoxBody, GrpcClient, UpstreamTarget};
use crate::demo::{HelloRequest, demo_file_descriptor_set, start_demo_server};
use crate::fault::FaultConfig;
use crate::proxy::{ProxyConfig, start_proxy};

/// Benchmark metrics for a single Direct or Proxy run.
#[derive(Debug, Clone)]
pub struct BenchRunResult {
    pub label: String,
    pub total_requests: u64,
    pub errors: u64,
    pub elapsed_secs: f64,
    pub rps: f64,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub max_us: u64,
}

/// Combined benchmark report comparing Direct gRPC vs `grpc-tap` Proxy.
#[derive(Debug, Clone)]
pub struct BenchComparison {
    pub clients: usize,
    pub requests: u64,
    pub direct: BenchRunResult,
    pub proxy: Option<BenchRunResult>,
}

/// Executes a reproducible gRPC benchmark (optionally spinning up embedded demo + proxy).
pub async fn run_benchmark(
    target_uri: Option<String>,
    proxy_uri: Option<String>,
    clients: usize,
    requests: u64,
    demo_mode: bool,
) -> Result<BenchComparison, String> {
    let clients = clients.max(1);
    let requests = requests.max(1);

    let mut demo_handle = None;
    let mut proxy_handle = None;
    let mut drain_task = None;

    let (direct_url, proxy_url) = if demo_mode {
        let demo = start_demo_server(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let d_url = format!("http://{}", demo.addr);

        let mut reg = ProtoRegistry::new();
        let _ = reg.add_file_descriptor_set(demo_file_descriptor_set());
        let registry = Arc::new(RwLock::new(reg));

        let (tx, mut rx) = mpsc::channel(4096);
        let drainer = tokio::spawn(async move { while rx.recv().await.is_some() {} });

        let proxy = start_proxy(
            ProxyConfig {
                listen_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
                upstream: UpstreamTarget::parse(&d_url)?,
                upstream_tls: crate::tls::UpstreamTlsConfig::default(),
                listener_tls: None,
                fault: FaultConfig::default(),
                upstream_pool_size: clients.clamp(2, 8),
                capture_payloads: true,
                redact: false,
            },
            registry,
            tx,
        )
        .await?;
        let p_url = format!("http://{}", proxy.listen_addr);

        demo_handle = Some(demo);
        proxy_handle = Some(proxy);
        drain_task = Some(drainer);
        (d_url, Some(p_url))
    } else {
        let d_url = target_uri
            .ok_or_else(|| "either --target <URI> or --demo must be provided".to_owned())?;
        (d_url, proxy_uri)
    };

    let payload = HelloRequest {
        name: "benchmark-client".into(),
        count: 1,
    }
    .encode_to_vec();
    let frame = encode_grpc_frame(&payload, false)
        .map_err(|e| format!("failed to encode bench frame: {e}"))?;

    // Warmup
    let warmup_count = (requests / 20).clamp(100, 1000);
    let _ = execute_bench_load(
        "warmup",
        &direct_url,
        "/demo.greeter.Greeter/SayHello",
        frame.clone(),
        clients,
        warmup_count,
    )
    .await?;

    let direct = execute_bench_load(
        "Direct gRPC",
        &direct_url,
        "/demo.greeter.Greeter/SayHello",
        frame.clone(),
        clients,
        requests,
    )
    .await?;

    let proxy = if let Some(ref p_url) = proxy_url {
        let _ = execute_bench_load(
            "warmup-proxy",
            p_url,
            "/demo.greeter.Greeter/SayHello",
            frame.clone(),
            clients,
            warmup_count,
        )
        .await?;
        Some(
            execute_bench_load(
                "Via grpc-tap",
                p_url,
                "/demo.greeter.Greeter/SayHello",
                frame,
                clients,
                requests,
            )
            .await?,
        )
    } else {
        None
    };

    if let Some(p) = proxy_handle {
        p.shutdown();
    }
    if let Some(d) = demo_handle {
        d.shutdown();
    }
    if let Some(t) = drain_task {
        t.abort();
    }

    Ok(BenchComparison {
        clients,
        requests,
        direct,
        proxy,
    })
}

async fn execute_bench_load(
    label: &str,
    url: &str,
    path: &str,
    frame: Bytes,
    clients: usize,
    total_requests: u64,
) -> Result<BenchRunResult, String> {
    let target = UpstreamTarget::parse(url)?;
    let pool_size = clients.clamp(2, 8);
    let client = GrpcClient::new(target, pool_size)?;
    let uri = client
        .target()
        .build_request_uri(path)
        .map_err(|e| format!("invalid bench URI: {e}"))?;

    let issued = Arc::new(AtomicU64::new(0));
    let errors = Arc::new(AtomicU64::new(0));
    let started = Instant::now();

    let mut handles = Vec::with_capacity(clients);
    for _ in 0..clients {
        let client = client.clone();
        let uri = uri.clone();
        let frame = frame.clone();
        let issued = Arc::clone(&issued);
        let errors = Arc::clone(&errors);
        handles.push(tokio::spawn(async move {
            let mut local_hist =
                Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).expect("valid histogram");
            local_hist.auto(true);
            loop {
                if issued.fetch_add(1, Ordering::Relaxed) >= total_requests {
                    break;
                }

                let req_start = Instant::now();
                let req = Request::builder()
                    .method("POST")
                    .uri(uri.clone())
                    .version(http::Version::HTTP_2)
                    .header("content-type", "application/grpc")
                    .header("te", "trailers")
                    .body(GrpcBoxBody::new(
                        Full::new(frame.clone()).map_err(|never| match never {}),
                    ))
                    .expect("valid bench request");

                match client.send_request(req).await {
                    Ok(resp) => {
                        if resp.into_body().collect().await.is_ok() {
                            let us = req_start.elapsed().as_micros() as u64;
                            let _ = local_hist.record(us.max(1));
                        } else {
                            errors.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    Err(_) => {
                        errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            local_hist
        }));
    }

    let mut merged = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).expect("valid histogram");
    merged.auto(true);
    for h in handles {
        let local = h.await.map_err(|e| format!("bench worker failed: {e}"))?;
        let _ = merged.add(&local);
    }

    let elapsed_secs = started.elapsed().as_secs_f64().max(0.000_001);
    let err_count = errors.load(Ordering::Relaxed);
    let ok_count = total_requests.saturating_sub(err_count);

    Ok(BenchRunResult {
        label: label.to_owned(),
        total_requests,
        errors: err_count,
        elapsed_secs,
        rps: ok_count as f64 / elapsed_secs,
        p50_us: if merged.is_empty() {
            0
        } else {
            merged.value_at_quantile(0.50)
        },
        p95_us: if merged.is_empty() {
            0
        } else {
            merged.value_at_quantile(0.95)
        },
        p99_us: if merged.is_empty() {
            0
        } else {
            merged.value_at_quantile(0.99)
        },
        max_us: if merged.is_empty() { 0 } else { merged.max() },
    })
}

pub fn format_bench_comparison(c: &BenchComparison) -> String {
    use std::fmt::Write;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "=== grpc-tap Benchmark ({} clients, {} Unary RPCs) ===\n",
        c.clients, c.requests
    );
    let _ = writeln!(
        out,
        "{:<16} {:>12} {:>10} {:>10} {:>10} {:>10} {:>8}",
        "MODE", "RPS", "P50", "P95", "P99", "MAX", "ERRORS"
    );
    let _ = writeln!(out, "{}", "-".repeat(82));
    for r in std::iter::once(&c.direct).chain(c.proxy.iter()) {
        let _ = writeln!(
            out,
            "{:<16} {:>12.1} {:>10} {:>10} {:>10} {:>10} {:>8}",
            r.label,
            r.rps,
            format_us(r.p50_us),
            format_us(r.p95_us),
            format_us(r.p99_us),
            format_us(r.max_us),
            r.errors,
        );
    }
    if let Some(ref p) = c.proxy {
        let p50_delta = p.p50_us as i64 - c.direct.p50_us as i64;
        let p99_delta = p.p99_us as i64 - c.direct.p99_us as i64;
        let rps_ratio = if c.direct.rps > 0.0 {
            (p.rps / c.direct.rps) * 100.0
        } else {
            0.0
        };
        let _ = writeln!(
            out,
            "\nProxy Overhead:  P50 delta = {:+}µs | P99 delta = {:+}µs | Throughput retention = {:.1}%",
            p50_delta, p99_delta, rps_ratio
        );
    }
    out
}
