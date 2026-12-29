<p align="center">
  <img src="docs/hero-banner.svg" alt="grpc-tap v1.0.0 — Single-binary Rust gRPC / HTTP/2 diagnostic proxy" width="100%" />
</p>

<p align="center">
  <a href="https://github.com/liukun2634/grpc-tap/actions/workflows/ci.yml"><img src="https://github.com/liukun2634/grpc-tap/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <a href="https://github.com/liukun2634/grpc-tap/releases"><img src="https://img.shields.io/github/v/release/liukun2634/grpc-tap?color=22d3ee" alt="Release" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="License: MIT" /></a>
  <img src="https://img.shields.io/badge/rust-1.85%2B%20(2024%20edition)-orange.svg" alt="Rust 1.85+" />
  <img src="https://img.shields.io/badge/unsafe-forbidden-brightgreen.svg" alt="forbid unsafe_code" />
</p>

**`grpc-tap`** is a **3.39 MB** single-binary Rust gRPC / HTTP/2 transparent diagnostic proxy, live Protobuf decoder (schema + zero-schema!), traffic recorder/replayer, L7 fault injector, Prometheus exporter, CI regression gate, and real-time Ratatui TUI.

Point any gRPC client at `grpc-tap` instead of upstream — no Envoy YAML, no `protoc` install, no Docker required. Inspect **Unary**, **Server Streaming**, **Client Streaming**, and **Bidirectional Streaming** RPCs as live JSON over cleartext `h2c` or full **TLS / mTLS** (`h2` ALPN) with sub-millisecond P99 overhead.

---

## 5-Second Quickstart (Zero External Dependencies)

### Install

```bash
# Prebuilt binaries (Linux x86_64/aarch64, macOS arm64/x86_64, Windows x86_64)
# Download from https://github.com/liukun2634/grpc-tap/releases/latest

# Or build from source (Rust 1.85+)
cargo install --git https://github.com/liukun2634/grpc-tap grpc-tap
```

### Try the Live Demo TUI Instantly

Launch the embedded zero-dependency gRPC server (Unary + Server/Client/Bidi Streaming + Server Reflection + synthetic traffic) with the interactive 5-tab dashboard:

```bash
grpc-tap proxy --demo --tui
```

<p align="center">
  <img src="docs/tui-preview.svg" alt="grpc-tap Ratatui 5-Tab Live TUI Preview" width="100%" />
</p>

**TUI Keybindings**:
- `Tab` / `1`–`5`: switch tabs (**Overview**, **Methods & Status**, **Live RPC Stream**, **Slow & Errors**, **Large Payloads**)
- `↑` / `↓` (`j` / `k`): select an RPC
- `Enter`: toggle split-pane **Decoded Protobuf JSON, Headers & HTTP/2 Trailers Inspector**
- `/` : live filter by service / method / status / message
- `Space`: pause/resume live stream · `e` (Tab 4): toggle Slow vs Error RPCs
- `r`: reset metrics · `q` / `Ctrl-C`: graceful drain & exit

---

## Architecture

`grpc-tap` enforces `#![forbid(unsafe_code)]` across every crate and isolates pure Sans-IO protocol parsing and bounded-memory analytics from the async HTTP/2 runtime. Protobuf decoding, redaction, and serialization run off the hot forwarding path so original wire bytes stream untouched.

```mermaid
flowchart LR
    Client["gRPC Client<br/>(h2c / TLS / mTLS)"] --> TapReq["RequestTapBody<br/>(zero-copy pass-through)"]
    TapReq -->|"h2c / TLS / mTLS<br/>original wire bytes"| Upstream["Upstream gRPC Server"]
    Upstream -->|"DATA + HTTP/2 Trailers"| TapResp["ResponseTapBody<br/>(zero-copy pass-through)"]
    TapResp --> Client

    TapReq -.->|"non-blocking try_send<br/>(never stalls RPCs)"| Decoder["Background Protobuf Decoder<br/>prost-reflect / protox / Reflection<br/>+ Schemaless Fallback + --redact"]
    TapResp -.->|"non-blocking try_send"| Decoder

    Decoder --> Analytics["grpc-analytics<br/>HdrHistogram P50/P95/P99<br/>60s QPS & P99 Sparklines<br/>Bounded Ring Buffers"]
    Decoder --> Recorder["JSONL / .jsonl.gz Recorder<br/>(--record)"]

    Analytics --> TUI["Ratatui 5-Tab TUI<br/>(--tui)"]
    Analytics --> Prom["Prometheus /metrics<br/>& /healthz (--metrics-listen)"]
    Analytics --> Reports["JSON / Markdown Reports<br/>& CI Diff Gate (grpc-tap diff)"]
```

### Workspace Layout

| Crate | Async / Tokio | Responsibility |
| --- | :---: | --- |
| `crates/grpc-codec` | **Zero `tokio`** (Pure Sans-IO) | Incremental gRPC 5-byte frame scanner (bounded `gzip`/`deflate` decompression), `:path`/`grpc-status`/`grpc-message`/`grpc-timeout`/`content-type` parsers, `prost-reflect` + `protox` dynamic schema registry, and pure wire-format **schemaless Protobuf decoder**. |
| `crates/grpc-analytics` | **Zero `tokio`** (Pure Rust) | Bounded-memory per-`Service/Method` `HdrHistogram` microsecond latency percentiles, status-code distribution, 60-second rolling QPS & P99 sparklines, bounded ring buffers (live, slow, error, large), and JSON/Markdown/table renderers. |
| `crates/grpc-tap` | `tokio` + `hyper` HTTP/2 | Single-binary CLI: transparent HTTP/2 proxy (`h2c` + TLS/mTLS), Server Reflection (`v1`/`v1alpha`), Prometheus `/metrics`, `--redact`, L7 fault injector, `.jsonl`/`.jsonl.gz` record/replay/analyze, CI `diff` gate, demo server, benchmark, and Ratatui TUI. |

---

## Features

- **All 4 gRPC Streaming Modes**: Full-duplex, non-buffering HTTP/2 forwarding for **Unary**, **Server Streaming**, **Client Streaming**, and **Bidirectional Streaming** RPCs, preserving headers, `gzip` frames, and HTTP/2 trailers (`grpc-status`, `grpc-message`).
- **Full TLS & mTLS (`rustls`)**: Terminate TLS/mTLS on the proxy listener (`--tls-cert`, `--tls-key`, `--tls-client-ca`) and connect to `https://` upstreams with custom CA, SNI override, insecure dev mode, or client certs (`--upstream-ca`, `--upstream-sni`, `--upstream-insecure`, `--upstream-cert`, `--upstream-key`).
- **4-Tier Live Protobuf Decoding**:
  1. **Compiled descriptors**: `--descriptor-set service.binpb` (repeatable)
  2. **Direct `.proto` files**: `--proto api.proto --proto-include ./proto` (pure Rust via `protox` — zero `protoc` dependency)
  3. **gRPC Server Reflection**: `--reflect` auto-loads schemas from upstream `grpc.reflection.v1` / `v1alpha`
  4. **Zero-schema fallback**: decodes *any* unknown gRPC service out of the box (`{"field_1": ..., "field_2": ...}` with nested message, repeated field, and UTF-8 heuristics).
- **Production Observability & Safety**:
  - **Prometheus `/metrics` & `/healthz`** (`--metrics-listen 0.0.0.0:9090`): exports `grpctap_rpcs_total`, `grpctap_rpc_errors_total`, `grpctap_rpc_status_total`, `grpctap_latency_microseconds`, `grpctap_active_streams`, `grpctap_dropped_events_total`.
  - **Sensitive Data Redaction (`--redact`)**: scrubs `authorization`, `cookie`, `x-api-key`, `token`, `password`, `secret`, `credential` from headers, trailers, and JSON fields, and strips `req_b64`.
  - **Graceful Shutdown & Drain**: handles `Ctrl+C` / `SIGTERM`, stops accepting new connections, drains in-flight streams (`--drain-timeout-secs`), and flushes recordings/reports cleanly.
- **L7 Fault Injection**: Inject fixed latency (`--inject-latency-ms`), random jitter (`--inject-jitter-ms`), and probabilistic gRPC status codes (`--inject-status UNAVAILABLE:0.1`) scoped by method prefix (`--inject-method`), with zero overhead when disabled.
- **Record, Replay, Offline Analyze & CI Regression Gate**:
  - Auto-compressed `--record capture.jsonl.gz` and auto-decompressed `analyze` / `replay` (plus stdin `-`).
  - `grpc-tap diff baseline.json current.json` fails CI (exit code `1`) on P99 latency regressions, error-rate increases, or newly introduced non-OK status codes.

---

## CLI Usage

### 1. Transparent Proxy + Live TUI

```bash
# Zero-schema mode (works immediately on any gRPC service)
grpc-tap proxy --listen 127.0.0.1:50052 --upstream http://127.0.0.1:50051 --tui

# Auto-load schemas via Server Reflection + redact secrets + expose Prometheus /metrics
grpc-tap proxy \
  --listen 127.0.0.1:50052 \
  --upstream http://127.0.0.1:50051 \
  --reflect --redact \
  --metrics-listen 127.0.0.1:9090 \
  --tui

# Load .binpb descriptors or raw .proto files directly (no protoc needed)
grpc-tap proxy --listen 127.0.0.1:50052 --upstream https://api.example.com:443 \
  --descriptor-set service.binpb --proto ./proto/orders.proto --tui
```

### 2. Full TLS & mTLS Proxy

```bash
grpc-tap proxy \
  --listen 0.0.0.0:50052 \
  --tls-cert ./certs/server.pem \
  --tls-key ./certs/server.key \
  --tls-client-ca ./certs/client-ca.pem \
  --upstream https://orders.internal:443 \
  --upstream-ca ./certs/upstream-ca.pem \
  --upstream-sni orders.internal \
  --reflect --redact
```

### 3. Record `.jsonl.gz`, Replay, Analyze & CI Diff Gate

```bash
# Capture gzipped traffic and emit a JSON report on graceful shutdown
grpc-tap proxy --listen 127.0.0.1:50052 --upstream http://127.0.0.1:50051 \
  --reflect --record capture.jsonl.gz --report-json current.json --report-md report.md

# Replay recorded Unary RPCs against staging at 2x speed with 4 workers
grpc-tap replay capture.jsonl.gz --target http://127.0.0.1:50051 --speed 2.0 --concurrency 4

# Analyze a .jsonl.gz capture or stdin pipe offline (table | json | markdown)
grpc-tap analyze capture.jsonl.gz --format markdown > summary.md
zcat capture.jsonl.gz | grpc-tap analyze - --format table

# CI Regression Gate: exit 1 if P99 increases >15%, error rate +0.5pp, or new error codes appear
grpc-tap diff baseline.json current.json \
  --max-p99-increase-pct 15 \
  --max-error-rate-increase 0.5 \
  --format markdown
```

### 4. L7 Chaos / Fault Injection

```bash
grpc-tap proxy \
  --listen 127.0.0.1:50052 \
  --upstream http://127.0.0.1:50051 \
  --inject-latency-ms 40 \
  --inject-jitter-ms 20 \
  --inject-status UNAVAILABLE:0.15 \
  --inject-method demo.orders.OrderService/ \
  --tui
```

### 5. Docker & Kubernetes Sidecar

```bash
# Build distroless non-root image (~25 MB total)
docker build -t grpc-tap:v1.0.0 .
docker run --rm -p 50052:50052 -p 9090:9090 grpc-tap:v1.0.0 \
  proxy --listen 0.0.0.0:50052 --upstream http://host.docker.internal:50051 --reflect --redact --metrics-listen 0.0.0.0:9090
```

See [`deploy/k8s-sidecar.yaml`](deploy/k8s-sidecar.yaml) for a production Kubernetes Deployment sidecar with Prometheus scrape annotations, `/healthz` + `/readyz` probes, read-only root filesystem, and dropped Linux capabilities.

---

## Binary Size & Performance

### Binary Slimming (`v0.1.0` → `v1.0.0`)

Trimming default dependency features (`tokio`, `hyper`, `hyper-util`, `clap`, `ratatui`, `flate2`, `hdrhistogram`, `tracing-subscriber`) and enabling `opt-level = "z"`, `lto = "fat"`, `codegen-units = 1`, `panic = "abort"`, and `strip = true` cut the static release binary by **58.6%** while simultaneously improving proxy throughput and latency:

| Release | Profile & Features | Binary Size | Proxy RPS (16c / 20k) | Proxy P99 Overhead |
| --- | --- | ---: | ---: | ---: |
| `v0.1.0` | `opt-level = 3`, `lto = "thin"`, `tokio/full` | `8.19 MB` (8,587,264 B) | `11,044.9 RPS` | `+1.09 ms` |
| **`v1.0.0`** | **`opt-level = "z"`, `lto = "fat"`, `panic = "abort"`, trimmed features** | **`3.39 MB`** (3,552,768 B, **-58.6%**) | **`13,061.9 RPS`** (**+18.3%**) | **`+0.86 ms`** (**-21.2%**) |

### Verified `v1.0.0` Benchmark (`grpc-tap bench --demo --clients 16 --requests 20000`)

Measured on Windows 11 x86_64 loopback (Rust 1.100.1, release build `3.39 MB`, **full live Protobuf schema decoding & telemetry capture enabled**):

| Mode | Throughput (RPS) | P50 Latency | P95 Latency | P99 Latency | Max Latency | Errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Direct gRPC** | **30,770.2** | `489µs` | `835µs` | `1.05ms` | `2.59ms` | 0 |
| **Via `grpc-tap`** | **13,061.9** | `1.20ms` | `1.68ms` | `1.91ms` | `3.35ms` | 0 |
| **Proxy Overhead** | — | **`+714µs`** | **`+845µs`** | **`+857µs`** | — | **0** |

Reproduce on your own machine:

```bash
cargo build --release --bin grpc-tap
./target/release/grpc-tap bench --demo --clients 16 --requests 20000
```

---

## Comparison

| Capability | `grpc-tap` | Wireshark | `grpcurl` | Envoy Tap |
| --- | :---: | :---: | :---: | :---: |
| Single static binary, zero config | **Yes** (`3.39 MB`) | Desktop GUI / libpcap | **Yes** (client only) | Heavy YAML + sidecar |
| Transparent live proxy (all 4 streaming modes) | **Yes** | Passive capture | No (manual requests) | Yes |
| Full TLS & mTLS (`h2` ALPN) | **Yes** (`rustls`) | Requires keylog | Client only | Complex YAML |
| Zero-schema Protobuf decoding out of the box | **Yes** | Limited wire tree | No (requires schema) | Raw bytes only |
| Direct `.proto`, `.binpb`, and Server Reflection | **Yes** (no `protoc`) | Manual `.proto` config | Yes | No |
| Interactive TUI w/ QPS & P99 sparklines | **Yes** (Ratatui) | GUI packet list | No | No |
| Prometheus `/metrics`, `--redact` & CI `diff` gate | **Yes** | No | No | Partial |
| Built-in `.jsonl.gz` record, replay & L7 fault injection | **Yes** | PCAP only | No | Capture only |

---

## The `*-tap` Family

Lightweight, single-binary, `#![forbid(unsafe_code)]` Rust protocol developer tools sharing the Sans-IO + Tokio + Ratatui engineering bar:

| Project | Protocol / Domain | Highlights |
| --- | --- | --- |
| [**`resp-tap`**](https://github.com/liukun2634/resp-tap) | Redis / Valkey (RESP2/RESP3) | Transparent diagnostic proxy, hot-key / big-key detector, live TUI, record/replay & CI gate |
| [**`grpc-tap`**](https://github.com/liukun2634/grpc-tap) *(this repo)* | gRPC / HTTP/2 & Protobuf | Transparent proxy for all 4 streaming modes, schema + zero-schema decoder, TLS/mTLS, fault injection, Prometheus & TUI |
| [**`mocktap`**](https://github.com/liukun2634/mocktap) | OpenAPI 3.x & JSON REST | Single-binary Rust mock + contract-validation proxy + stateful JSON server |

---

## Development & Verification

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --release --bin grpc-tap
```

See [CHANGELOG.md](CHANGELOG.md), [CONTRIBUTING.md](CONTRIBUTING.md), and [SECURITY.md](SECURITY.md).

## License

MIT — see [LICENSE](LICENSE).
