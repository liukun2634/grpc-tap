use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, RwLock};

use clap::Parser;
use grpc_analytics::{AnalyticsConfig, AnalyticsEngine, render_json, render_markdown};
use grpc_codec::ProtoRegistry;
use tokio::sync::mpsc;
use tracing::{info, warn};

use grpc_tap::analyze::{analyze_file, render_analysis};
use grpc_tap::bench::{format_bench_comparison, run_benchmark};
use grpc_tap::cli::{Cli, Commands, ProxyArgs};
use grpc_tap::client::{GrpcClient, UpstreamTarget};
use grpc_tap::demo::{demo_file_descriptor_set, spawn_demo_traffic_generator, start_demo_server};
use grpc_tap::fault::FaultConfig;
use grpc_tap::proxy::{ProxyConfig, now_epoch_us, start_proxy};
use grpc_tap::recorder::JsonlRecorder;
use grpc_tap::reflection::fetch_reflection_descriptors;
use grpc_tap::replay::{format_replay_summary, run_replay};
use grpc_tap::tui::run_tui;

#[tokio::main]
async fn main() {
    let cli = Cli::parse();

    let init_logging = !matches!(&cli.command, Commands::Proxy(args) if args.tui);
    if init_logging {
        tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
            )
            .with_target(false)
            .init();
    }

    let result = match cli.command {
        Commands::Proxy(args) => run_proxy_cmd(*args).await,
        Commands::Demo(args) => run_demo_cmd(args.listen).await,
        Commands::Replay(args) => {
            match run_replay(&args.file, &args.target, args.speed, args.concurrency).await {
                Ok(summary) => {
                    println!("{}", format_replay_summary(&summary));
                    Ok(())
                }
                Err(e) => Err(e),
            }
        }
        Commands::Analyze(args) => {
            match analyze_file(&args.file, args.slow_ms, args.large_kb)
                .and_then(|snap| render_analysis(&snap, args.format.into()))
            {
                Ok(output) => {
                    println!("{output}");
                    Ok(())
                }
                Err(e) => Err(e),
            }
        }
        Commands::Bench(args) => {
            match run_benchmark(
                args.target,
                args.proxy,
                args.clients,
                args.requests,
                args.demo,
            )
            .await
            {
                Ok(comp) => {
                    println!("{}", format_bench_comparison(&comp));
                    Ok(())
                }
                Err(e) => Err(e),
            }
        }
    };

    if let Err(err) = result {
        eprintln!("error: {err}");
        std::process::exit(1);
    }
}

async fn run_demo_cmd(listen: SocketAddr) -> Result<(), String> {
    let handle = start_demo_server(listen).await?;
    info!(
        "grpc-tap demo server listening on http://{} (services: demo.greeter.Greeter, demo.orders.OrderService, grpc.reflection.v1.ServerReflection)",
        handle.addr
    );
    tokio::signal::ctrl_c()
        .await
        .map_err(|e| format!("failed to listen for ctrl-c: {e}"))?;
    handle.shutdown();
    Ok(())
}

async fn run_proxy_cmd(args: ProxyArgs) -> Result<(), String> {
    let mut demo_handle = None;
    let upstream_str = if args.demo {
        let demo = start_demo_server(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let url = format!("http://{}", demo.addr);
        demo_handle = Some(demo);
        url
    } else {
        args.upstream.clone()
    };

    let upstream = UpstreamTarget::parse(&upstream_str)?;

    let mut registry = ProtoRegistry::new();
    if args.demo {
        let _ = registry.add_file_descriptor_set(demo_file_descriptor_set());
    }
    for path in &args.descriptor_sets {
        let n = registry
            .load_descriptor_set_file(path)
            .map_err(|e| e.to_string())?;
        info!("loaded {} file descriptor(s) from {}", n, path.display());
    }
    if !args.proto_files.is_empty() {
        let n = registry
            .load_proto_files(&args.proto_files, &args.proto_includes)
            .map_err(|e| e.to_string())?;
        info!("compiled and loaded {} .proto file descriptor(s)", n);
    }
    if args.reflect {
        let refl_client = GrpcClient::new(upstream.clone(), 1)?;
        match fetch_reflection_descriptors(&refl_client, &mut registry).await {
            Ok(n) => info!("loaded {} descriptor(s) via gRPC Server Reflection", n),
            Err(e) => warn!("reflection fallback to schemaless mode: {e}"),
        }
    }

    let fault_status = match args.inject_status.as_deref() {
        Some(spec) => Some(FaultConfig::parse_status_spec(spec)?),
        None => None,
    };
    let fault = FaultConfig {
        latency_ms: args.inject_latency_ms,
        jitter_ms: args.inject_jitter_ms,
        status: fault_status,
        method_prefix: args.inject_method.clone(),
    };

    let engine = Arc::new(Mutex::new(AnalyticsEngine::new(AnalyticsConfig {
        slow_threshold_us: args.slow_ms.saturating_mul(1_000),
        large_payload_bytes: args.large_kb.saturating_mul(1024),
        ..Default::default()
    })));

    let mut recorder = match args.record.as_deref() {
        Some(path) => Some(JsonlRecorder::create(path)?),
        None => None,
    };

    let (tx, mut rx) = mpsc::channel(4096);
    let registry_arc = Arc::new(RwLock::new(registry));
    let proxy = start_proxy(
        ProxyConfig {
            listen_addr: args.listen,
            upstream: upstream.clone(),
            fault,
            upstream_pool_size: args.pool_size,
            capture_payloads: true,
        },
        Arc::clone(&registry_arc),
        tx,
    )
    .await?;

    let listen_label = format!("http://{}", proxy.listen_addr);
    let upstream_label = if args.demo {
        format!("embedded-demo ({})", upstream.raw_uri)
    } else {
        upstream.raw_uri.clone()
    };

    let dropped_counter = Arc::clone(&proxy.dropped_events);
    let engine_bg = Arc::clone(&engine);
    let headless_log = !args.tui;
    let telemetry_task = tokio::spawn(async move {
        let mut last_dropped = 0u64;
        while let Some(ev) = rx.recv().await {
            if let Some(ref mut rec) = recorder
                && let Err(e) = rec.write_event(&ev)
            {
                warn!("record write error: {e}");
            }
            if headless_log {
                info!(
                    rpc_id = ev.rpc_id,
                    method = %ev.full_method(),
                    rpc_type = %ev.rpc_type,
                    status = %ev.status(),
                    latency_us = ev.latency_us,
                    req_bytes = ev.req_bytes,
                    resp_bytes = ev.resp_bytes,
                    decode = %ev.decode_mode,
                    "grpc rpc"
                );
            }
            let cur_dropped = dropped_counter.load(Ordering::Relaxed);
            let delta = cur_dropped.saturating_sub(last_dropped);
            last_dropped = cur_dropped;
            if let Ok(mut guard) = engine_bg.lock() {
                if delta > 0 {
                    guard.record_dropped(delta);
                }
                guard.record(ev);
            }
        }
        if let Some(ref mut rec) = recorder {
            let _ = rec.flush();
        }
    });

    let traffic_task = if args.demo_traffic || (args.demo && args.tui) {
        Some(spawn_demo_traffic_generator(listen_label.clone()))
    } else {
        None
    };

    if args.tui {
        let tui_engine = Arc::clone(&engine);
        let l_lbl = listen_label.clone();
        let u_lbl = upstream_label.clone();
        tokio::task::spawn_blocking(move || run_tui(tui_engine, l_lbl, u_lbl))
            .await
            .map_err(|e| format!("TUI thread panicked: {e}"))??;
    } else {
        let svc_count = registry_arc.read().map(|r| r.service_count()).unwrap_or(0);
        info!(
            "grpc-tap proxy listening on {} -> {} (loaded {} schema service(s); schemaless fallback active)",
            listen_label, upstream_label, svc_count
        );
        tokio::signal::ctrl_c()
            .await
            .map_err(|e| format!("failed to listen for ctrl-c: {e}"))?;
    }

    if let Some(t) = traffic_task {
        t.abort();
    }
    proxy.shutdown();
    if let Some(d) = demo_handle {
        d.shutdown();
    }
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), telemetry_task).await;

    // Emit headless reports if requested
    if args.report_json.is_some() || args.report_md.is_some() {
        let snap = engine
            .lock()
            .map(|e| e.snapshot(now_epoch_us()))
            .map_err(|_| "analytics lock poisoned".to_owned())?;
        if let Some(ref path) = args.report_json {
            let content = render_json(&snap).map_err(|e| format!("JSON report error: {e}"))?;
            std::fs::write(path, content)
                .map_err(|e| format!("failed to write {}: {e}", path.display()))?;
            info!("wrote JSON report to {}", path.display());
        }
        if let Some(ref path) = args.report_md {
            let content = render_markdown(&snap);
            std::fs::write(path, content)
                .map_err(|e| format!("failed to write {}: {e}", path.display()))?;
            info!("wrote Markdown report to {}", path.display());
        }
    }

    Ok(())
}
