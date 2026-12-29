# Multi-stage distroless non-root build for grpc-tap
FROM rust:1.85-slim-bookworm AS builder

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release --locked --bin grpc-tap

FROM gcr.io/distroless/cc-debian12:nonroot

COPY --from=builder /src/target/release/grpc-tap /usr/local/bin/grpc-tap

# 50052: gRPC HTTP/2 proxy listener | 9090: optional Prometheus /metrics + /healthz
EXPOSE 50052 9090

USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/grpc-tap"]
CMD ["proxy", "--listen", "0.0.0.0:50052", "--upstream", "http://127.0.0.1:50051", "--metrics-listen", "0.0.0.0:9090"]
