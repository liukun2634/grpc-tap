# Contributing to grpc-tap

Thank you for considering contributing to `grpc-tap`!

## Workspace Architecture

- `crates/grpc-codec` — Pure Sans-IO library (**zero `tokio`**): gRPC framing, metadata parsing, dynamic Protobuf schema decoding (`prost-reflect` + `protox`), and schemaless wire-format fallback.
- `crates/grpc-analytics` — Pure Rust analytics (**zero `tokio`**): bounded `HdrHistogram` metrics, ring buffers, rolling sparklines, and JSON/Markdown/table report rendering.
- `crates/grpc-tap` — Async Tokio + Hyper HTTP/2 CLI binary (`proxy`, `demo`, `replay`, `analyze`, `diff`, `bench`) and Ratatui TUI.

All crates enforce `#![forbid(unsafe_code)]`.

## Local Development Checks

Before opening a pull request, please ensure all checks pass cleanly:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --release --bin grpc-tap
```

## Pull Request Guidelines

- Keep `grpc-codec` and `grpc-analytics` free of async runtime dependencies (`tokio`, `hyper`).
- Add focused unit, `proptest`, or end-to-end integration tests for new features and bug fixes.
- Avoid pulling large default dependency features; check release binary size and `grpc-tap bench --demo` when touching hot-path code.
