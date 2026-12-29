# grpc-tap

[![CI](https://github.com/liukun2634/grpc-tap/actions/workflows/ci.yml/badge.svg)](https://github.com/liukun2634/grpc-tap/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.85%2B%20(2024%20edition)-orange.svg)](https://www.rust-lang.org)

**A single-binary Rust gRPC / HTTP/2 transparent diagnostic proxy, live Protobuf decoder (schema + zero-schema!), traffic recorder/replayer, L7 fault injector, and real-time Ratatui TUI.**

Point your gRPC client at `grpc-tap` instead of upstream — no sidecar YAML, no `protoc` install, no Docker required. Inspect Unary, Server Streaming, Client Streaming, and Bidirectional Streaming RPCs as live JSON with microsecond P50/P95/P99 latency histograms, HTTP/2 trailers (`grpc-status`, `grpc-message`), and optional chaos/fault injection.

---

## 5-Second Quickstart (Zero External Dependencies)

Try the full live TUI immediately with the embedded demo gRPC server (Unary + Server/Client/Bidi Streaming + Reflection + synthetic traffic):

```bash
cargo install --path crates/grpc-tap
grpc-tap proxy --demo --tui
```

Keys inside the TUI:
- `Tab` / `1`–`5`: switch tabs (**Overview**, **Methods & Status**, **Live RPC Stream**, **Slow & Errors**, **Large Payloads**)
- `↑` / `↓` (`j` / `k`): select an RPC
- `Enter`: toggle split-pane **Decoded JSON, Headers & HTTP/2 Trailers Inspector**
- `/` : live filter by service/method/status/message
- `Space`: pause/resume live updates
- `e` (in Slow & Errors tab): toggle Slow RPCs vs Error RPCs
- `r`: reset metrics · `q` / `Ctrl-C`: quit cleanly

---

## Architecture

`grpc-tap` separates pure Sans-IO protocol parsing and bounded-memory analytics from the async HTTP/2 proxy runtime. Protobuf reflection and JSON serialization run off the hot forwarding path so wire bytes flow untouched with minimal latency overhead.

```mermaid
flowchart LR
    Client["gRPC Client<br/>(HTTP/2)"] -->|"h2c"| TapReq["RequestTapBody<br/>(zero-copy pass-through)"]
    TapReq -->|"h2c / TLS ALPN h2<br/>original wire bytes"| Upstream["Upstream gRPC Server"]
    Upstream -->|"DATA + HTTP/2 Trailers"| TapResp["ResponseTapBody<br/>(zero-copy pass-through)"]
    TapResp --> Client

    TapReq -.->|"non-blocking try_send<br/>(never stalls RPCs)"| Decoder["Background Protobuf Decoder<br/>prost-reflect / protox / Reflection<br/>+ Schemaless Wire Fallback"]
    TapResp -.->|"non-blocking try_send"| Decoder

    Decoder --> Analytics["grpc-analytics<br/>HdrHistogram P50/P95/P99<br/>60s QPS & P99 Sparklines<br/>Bounded Ring Buffers"]
    Decoder --> Recorder["JSONL Recorder<br/>(--record traffic.jsonl)"]

    Analytics --> TUI["Ratatui 5-Tab TUI<br/>(--tui)"]
    Analytics --> Reports["JSON / Markdown Reports<br/>(--report-json / --report-md)"]
```

### Workspace Layout

| Crate | Async / Tokio | Responsibility |
| --- | :---: | --- |
| `crates/grpc-codec` | **Zero `tokio`** (Pure Sans-IO) | Incremental gRPC 5-byte frame scanner (`gzip`/`deflate` bounded decompression), `:path`/`grpc-status`/`grpc-message`/`grpc-timeout`/`content-type` parsers, `prost-reflect` + `protox` dynamic schema registry, and pure wire-format **schemaless Protobuf decoder**. |
| `crates/grpc-analytics` | **Zero `tokio`** (Pure Rust) | Bounded-memory per-`Service/Method` `HdrHistogram` microsecond latency percentiles, status-code distribution, 60-second rolling QPS & P99 sparklines, bounded ring buffers (live, slow, error, large), and JSON/Markdown/table renderers. |
| `crates/grpc-tap` | `tokio` + `hyper` HTTP/2 | Single-binary CLI: transparent HTTP/2 proxy (`h2c` + TLS), gRPC Server Reflection (`v1`/`v1alpha`) auto-loader, embedded demo server, L7 fault injector, JSONL recorder/replayer, offline analyzer, built-in benchmark, and Ratatui TUI. |

---

## Features

- **All 4 gRPC Streaming Modes**: Full-duplex, non-buffering HTTP/2 forwarding for **Unary**, **Server Streaming**, **Client Streaming**, and **Bidirectional Streaming** RPCs, faithfully preserving headers, `gzip` framing, and HTTP/2 trailers (`grpc-status`, `grpc-message`).
- **3-Tier Live Protobuf Decoding**:
  1. **Compiled descriptors**: `--descriptor-set service.binpb` (repeatable)
  2. **Pure-Rust `.proto` compilation**: `--proto api.proto` (powered by `protox` — no `protoc` binary needed)
  3. **gRPC Server Reflection**: `--reflect` auto-discovers descriptors from upstream `grpc.reflection.v1` / `v1alpha`
  4. **Zero-schema fallback**: works out-of-the-box on *any* unknown gRPC service using a pure wire-format decoder (`{"field_1": ..., "field_2": ...}` with nested message, repeated field, and printable UTF-8 heuristics).
- **L7 gRPC Fault Injection**: Inject fixed latency (`--inject-latency-ms`), random jitter (`--inject-jitter-ms`), and probabilistic gRPC status errors (`--inject-status UNAVAILABLE:0.1`) scoped by method prefix (`--inject-method`) — with zero overhead when disabled.
- **Record, Replay & Offline Analyze**: Capture traffic to JSONL (`--record`), replay Unary calls with original wire bytes & metadata (`grpc-tap replay`) with Original vs Replayed latency & status diffs, and generate CLI/JSON/Markdown reports (`grpc-tap analyze`).
- **Bounded Memory & Non-Blocking Telemetry**: Capped method cardinality (`<other>/<overflow>`), bounded ring buffers, and `try_send` telemetry channels ensure `grpc-tap` never OOMs or stalls production traffic under bursts (tracking `dropped_events`).

---

## CLI Usage

### 1. Transparent Proxy + Live TUI

```bash
# Zero-schema mode (works immediately on any gRPC service)
grpc-tap proxy --listen 127.0.0.1:50052 --upstream http://127.0.0.1:50051 --tui

# Auto-load schemas from upstream Server Reflection
grpc-tap proxy --listen 127.0.0.1:50052 --upstream http://127.0.0.1:50051 --reflect --tui

# Load compiled FileDescriptorSet (.binpb) or raw .proto files directly
grpc-tap proxy --listen 127.0.0.1:50052 --upstream https://api.example.com:443 \
  --descriptor-set service.binpb --proto ./proto/orders.proto --tui
```

### 2. Record Traffic & Headless CI Reports

```bash
grpc-tap proxy \
  --listen 127.0.0.1:50052 \
  --upstream http://127.0.0.1:50051 \
  --reflect \
  --record traffic.jsonl \
  --slow-ms 50 \
  --report-json report.json \
  --report-md report.md
```

### 3. L7 Chaos / Fault Injection

```bash
# Inject 40ms + 0..20ms jitter and 15% UNAVAILABLE errors on OrderService only
grpc-tap proxy \
  --listen 127.0.0.1:50052 \
  --upstream http://127.0.0.1:50051 \
  --inject-latency-ms 40 \
  --inject-jitter-ms 20 \
  --inject-status UNAVAILABLE:0.15 \
  --inject-method demo.orders.OrderService/ \
  --tui
```

### 4. Replay & Offline Analysis

```bash
# Replay recorded Unary RPCs at 2x speed with 4 concurrent workers
grpc-tap replay traffic.jsonl --target http://127.0.0.1:50051 --speed 2.0 --concurrency 4

# Analyze a recorded capture offline (table | json | markdown)
grpc-tap analyze traffic.jsonl --format table
grpc-tap analyze traffic.jsonl --format markdown > summary.md
```

### 5. Standalone Demo Server & Reproducible Benchmark

```bash
# Run the embedded demo gRPC server standalone (Unary, Server/Client/Bidi Streaming + Reflection)
grpc-tap demo --listen 127.0.0.1:50051

# Benchmark Direct gRPC vs grpc-tap Proxy (spins up embedded demo + proxy automatically)
grpc-tap bench --demo --clients 16 --requests 20000
```

---

## Verified Benchmark

Measured with `grpc-tap bench --demo --clients 16 --requests 20000` (release build, full live Protobuf schema decoding & telemetry capture **enabled** on Windows 11 x86_64 loopback, Rust 1.100.1, release binary size **8.19 MB**):

| Mode | Throughput (RPS) | P50 Latency | P95 Latency | P99 Latency | Max Latency | Errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Direct gRPC** | **27,456.5** | `545µs` | `960µs` | `1.28ms` | `3.64ms` | 0 |
| **Via `grpc-tap`** | **11,044.9** | `1.41ms` | `2.02ms` | `2.37ms` | `6.27ms` | 0 |
| **Proxy Overhead** | — | `+867µs` | `+1.06ms` | `+1.09ms` | — | 0 |

Reproduce on your own machine in seconds:

```bash
cargo build --release --bin grpc-tap
./target/release/grpc-tap bench --demo --clients 16 --requests 20000
```

---

## Comparison

| Capability | `grpc-tap` | Wireshark | `grpcurl` | Envoy Tap |
| --- | :---: | :---: | :---: | :---: |
| Single static binary, zero config | **Yes** (~8 MB) | Desktop GUI / libpcap | **Yes** (client only) | Heavy YAML + sidecar |
| Transparent live proxy (all 4 streaming modes) | **Yes** | Passive capture | No (manual requests) | Yes |
| Zero-schema Protobuf decoding out of the box | **Yes** | Limited wire tree | No (requires schema) | Raw bytes only |
| Direct `.proto`, `.binpb`, and Server Reflection | **Yes** (no `protoc`) | Manual `.proto` config | Yes | No |
| Interactive TUI w/ QPS & P99 sparklines | **Yes** (Ratatui) | GUI packet list | No | No |
| L7 gRPC fault injection (latency/jitter/status) | **Yes** | No | No | Complex YAML |
| Built-in JSONL record, replay & diff | **Yes** | PCAP only | No | Capture only |

---

## Development & Verification

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --release --bin grpc-tap
```

## License

MIT — see [LICENSE](LICENSE).
