# Changelog

All notable changes to `grpc-tap` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.0] - 2026-12-29

### Added
- **Full TLS & mTLS over HTTP/2 (`h2` ALPN)** powered by `rustls`:
  - Upstream TLS flags: `--upstream-ca`, `--upstream-insecure`, `--upstream-sni`, `--upstream-cert`, `--upstream-key`.
  - Listener TLS & mTLS flags: `--tls-cert`, `--tls-key`, `--tls-client-ca`.
- **Prometheus `/metrics` & Kubernetes `/healthz` / `/readyz` endpoint** (`--metrics-listen <addr>`):
  - Exposes `grpctap_rpcs_total`, `grpctap_rpc_errors_total`, `grpctap_rpc_status_total{service,method,code}`, `grpctap_latency_microseconds`, `grpctap_active_streams`, and `grpctap_dropped_events_total`.
- **Sensitive Data Redaction (`--redact`)**: redacts `authorization`, `cookie`, `x-api-key`, `token`, `password`, `secret`, and `credential` across HTTP/2 headers, trailers, and decoded JSON fields, and strips `req_b64`.
- **Gzipped JSONL Capture & Stdin Support**: `--record capture.jsonl.gz` auto-compresses with gzip; `analyze` and `replay` auto-decompress `.jsonl.gz` and accept `-` for stdin.
- **CI Regression Gate (`grpc-tap diff <baseline.json> <current.json>`)**: compares two JSON analytics reports against `--max-p99-increase-pct`, `--max-error-rate-increase`, and newly introduced non-OK status codes with non-zero exit on regression.
- **Graceful Shutdown & Stream Drain** (`Ctrl+C` / `SIGTERM`, `--drain-timeout-secs`): tracks in-flight HTTP/2 streams and drains cleanly before flushing recordings and reports.
- **Safety & Deployment**: `#![forbid(unsafe_code)]` across all crates, distroless non-root `Dockerfile`, Kubernetes sidecar manifest (`deploy/k8s-sidecar.yaml`), visual SVG previews (`docs/hero-banner.svg`, `docs/tui-preview.svg`), `CONTRIBUTING.md`, and `SECURITY.md`.

### Changed
- **Binary Size Slimming (-58.6%)**: trimmed dependency feature flags and enabled `opt-level = "z"`, `lto = "fat"`, `panic = "abort"`, and `strip = true`, shrinking the static release binary from **8.19 MB → 3.39 MB** while increasing proxy benchmark throughput from `11,045 RPS → 13,062 RPS` and lowering P99 overhead from `+1.09 ms → +0.86 ms`.

## [0.1.0] - 2026-12-29

### Added
- Initial 3-crate Rust 2024 workspace (`grpc-codec`, `grpc-analytics`, `grpc-tap`).
- Transparent HTTP/2 gRPC proxy supporting Unary, Server Streaming, Client Streaming, and Bidirectional Streaming with gzip frame support.
- Dynamic Protobuf decoding via `.binpb`, pure-Rust `.proto` (`protox`), gRPC Server Reflection (`v1`/`v1alpha`), and zero-schema wire fallback.
- Bounded-memory `HdrHistogram` analytics, 5-tab Ratatui TUI, L7 fault injection, JSONL record/replay/analyze, embedded demo server, and reproducible `bench --demo`.
