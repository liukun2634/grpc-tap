use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine;
use bytes::Bytes;
use grpc_analytics::{RpcEvent, format_us};
use grpc_codec::{GrpcEncoding, GrpcStatus, RpcType, encode_grpc_frame, grpc_status_from_http};
use hdrhistogram::Histogram;
use http::Request;
use http_body_util::{BodyExt, Full};
use tokio::sync::Semaphore;

use crate::client::{GrpcBoxBody, GrpcClient, UpstreamTarget};
use crate::recorder::load_jsonl_events;

/// Summary of replaying a recorded JSONL traffic file against a target gRPC server.
#[derive(Debug, Clone)]
pub struct ReplaySummary {
    pub total_records: usize,
    pub replayed: usize,
    pub skipped: usize,
    pub status_matches: usize,
    pub status_diffs: usize,
    pub transport_errors: usize,
    pub orig_p50_us: u64,
    pub orig_p99_us: u64,
    pub replay_p50_us: u64,
    pub replay_p99_us: u64,
    pub diffs: Vec<ReplayDiffRow>,
}

#[derive(Debug, Clone)]
pub struct ReplayDiffRow {
    pub rpc_id: u64,
    pub full_method: String,
    pub orig_status: u32,
    pub replay_status: u32,
    pub orig_latency_us: u64,
    pub replay_latency_us: u64,
}

type ReplayOutcome = (RpcEvent, Result<(u32, u64), String>);

/// Replays recorded Unary gRPC calls from `jsonl_path` against `target_uri`.
pub async fn run_replay(
    jsonl_path: &Path,
    target_uri: &str,
    speed: f64,
    concurrency: usize,
) -> Result<ReplaySummary, String> {
    let events = load_jsonl_events(jsonl_path)?;
    let total_records = events.len();
    let target = UpstreamTarget::parse(target_uri)?;
    let concurrency = concurrency.max(1);
    let client = GrpcClient::new(target, concurrency.min(8))?;

    let replayable: Vec<RpcEvent> = events
        .into_iter()
        .filter(|e| e.rpc_type == RpcType::Unary && e.req_b64.is_some())
        .collect();
    let skipped = total_records.saturating_sub(replayable.len());

    let mut orig_hist =
        Histogram::<u64>::new_with_bounds(1, 3_600_000_000, 3).expect("valid histogram");
    orig_hist.auto(true);
    let mut replay_hist =
        Histogram::<u64>::new_with_bounds(1, 3_600_000_000, 3).expect("valid histogram");
    replay_hist.auto(true);

    let mut results: Vec<ReplayOutcome> = Vec::with_capacity(replayable.len());

    if concurrency == 1 {
        let mut prev_ts: Option<u64> = None;
        for ev in replayable {
            if speed > 0.0
                && let Some(prev) = prev_ts
                && ev.timestamp_us > prev
            {
                let delta_us = ((ev.timestamp_us - prev) as f64 / speed) as u64;
                let capped = delta_us.min(2_000_000);
                if capped > 0 {
                    tokio::time::sleep(Duration::from_micros(capped)).await;
                }
            }
            prev_ts = Some(ev.timestamp_us);
            let res = replay_single(&client, &ev).await;
            results.push((ev, res));
        }
    } else {
        let sem = Arc::new(Semaphore::new(concurrency));
        let mut handles = Vec::with_capacity(replayable.len());
        for ev in replayable {
            let permit = sem
                .clone()
                .acquire_owned()
                .await
                .map_err(|e| format!("semaphore error: {e}"))?;
            let client = client.clone();
            handles.push(tokio::spawn(async move {
                let res = replay_single(&client, &ev).await;
                drop(permit);
                (ev, res)
            }));
        }
        for h in handles {
            let pair = h.await.map_err(|e| format!("replay task failed: {e}"))?;
            results.push(pair);
        }
    }

    let mut replayed = 0usize;
    let mut status_matches = 0usize;
    let mut status_diffs = 0usize;
    let mut transport_errors = 0usize;
    let mut diffs = Vec::new();

    for (ev, res) in results {
        let _ = orig_hist.record(ev.latency_us.max(1));
        match res {
            Ok((replay_status, replay_latency_us)) => {
                replayed += 1;
                let _ = replay_hist.record(replay_latency_us.max(1));
                if replay_status == ev.status_code {
                    status_matches += 1;
                } else {
                    status_diffs += 1;
                    diffs.push(ReplayDiffRow {
                        rpc_id: ev.rpc_id,
                        full_method: ev.full_method(),
                        orig_status: ev.status_code,
                        replay_status,
                        orig_latency_us: ev.latency_us,
                        replay_latency_us,
                    });
                }
            }
            Err(_) => {
                transport_errors += 1;
            }
        }
    }

    Ok(ReplaySummary {
        total_records,
        replayed,
        skipped,
        status_matches,
        status_diffs,
        transport_errors,
        orig_p50_us: if orig_hist.is_empty() {
            0
        } else {
            orig_hist.value_at_quantile(0.50)
        },
        orig_p99_us: if orig_hist.is_empty() {
            0
        } else {
            orig_hist.value_at_quantile(0.99)
        },
        replay_p50_us: if replay_hist.is_empty() {
            0
        } else {
            replay_hist.value_at_quantile(0.50)
        },
        replay_p99_us: if replay_hist.is_empty() {
            0
        } else {
            replay_hist.value_at_quantile(0.99)
        },
        diffs,
    })
}

async fn replay_single(client: &GrpcClient, ev: &RpcEvent) -> Result<(u32, u64), String> {
    let b64 = ev
        .req_b64
        .as_deref()
        .ok_or_else(|| "missing req_b64".to_owned())?;
    let payload = base64::engine::general_purpose::STANDARD
        .decode(b64)
        .map_err(|e| format!("invalid req_b64: {e}"))?;

    let use_gzip = matches!(GrpcEncoding::parse(&ev.req_encoding), GrpcEncoding::Gzip);
    let frame = encode_grpc_frame(&payload, use_gzip)
        .map_err(|e| format!("encode replay frame failed: {e}"))?;
    let path = format!("/{}/{}", ev.service, ev.method);
    let uri = client
        .target()
        .build_request_uri(&path)
        .map_err(|e| format!("invalid replay URI: {e}"))?;

    let mut builder = Request::builder()
        .method("POST")
        .uri(uri)
        .version(http::Version::HTTP_2)
        .header("content-type", "application/grpc")
        .header("te", "trailers");
    if use_gzip {
        builder = builder.header("grpc-encoding", "gzip");
    }
    for (k, v) in &ev.req_headers {
        let kl = k.to_ascii_lowercase();
        if matches!(
            kl.as_str(),
            "content-type" | "te" | "grpc-encoding" | "host" | "content-length" | "user-agent"
        ) {
            continue;
        }
        if !kl.starts_with(':') {
            builder = builder.header(k.as_str(), v.as_str());
        }
    }

    let req = builder
        .body(GrpcBoxBody::new(
            Full::new(Bytes::from(frame.to_vec())).map_err(|never| match never {}),
        ))
        .map_err(|e| format!("failed to build replay request: {e}"))?;

    let start = Instant::now();
    let resp = client.send_request(req).await?;
    let http_status = resp.status().as_u16();
    let mut grpc_status = resp
        .headers()
        .get("grpc-status")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u32>().ok());

    let collected = resp
        .into_body()
        .collect()
        .await
        .map_err(|e| format!("failed reading replay response: {e}"))?;
    if let Some(trailers) = collected.trailers()
        && let Some(st) = trailers
            .get("grpc-status")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u32>().ok())
    {
        grpc_status = Some(st);
    }

    let latency_us = start.elapsed().as_micros() as u64;
    let final_status = grpc_status.unwrap_or_else(|| grpc_status_from_http(http_status).code());
    Ok((final_status, latency_us))
}

pub fn format_replay_summary(s: &ReplaySummary) -> String {
    use std::fmt::Write;
    let mut out = String::new();
    let _ = writeln!(out, "=== grpc-tap Replay Summary ===");
    let _ = writeln!(
        out,
        "Records: {} total | {} replayed | {} skipped (streaming/no-payload) | {} transport errors",
        s.total_records, s.replayed, s.skipped, s.transport_errors
    );
    let _ = writeln!(
        out,
        "Status:  {} matched | {} differed",
        s.status_matches, s.status_diffs
    );
    let _ = writeln!(
        out,
        "Latency: Original P50={} P99={}  vs  Replayed P50={} P99={}",
        format_us(s.orig_p50_us),
        format_us(s.orig_p99_us),
        format_us(s.replay_p50_us),
        format_us(s.replay_p99_us),
    );
    if !s.diffs.is_empty() {
        let _ = writeln!(out, "\nStatus Diffs:");
        for d in s.diffs.iter().take(20) {
            let _ = writeln!(
                out,
                "  rpc#{} {} : {} ({}) -> {} ({}) | {} -> {}",
                d.rpc_id,
                d.full_method,
                GrpcStatus::from_code(d.orig_status),
                d.orig_status,
                GrpcStatus::from_code(d.replay_status),
                d.replay_status,
                format_us(d.orig_latency_us),
                format_us(d.replay_latency_us),
            );
        }
    }
    out
}
