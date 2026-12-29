# Security Policy

## Supported Versions

| Version | Supported |
| --- | :---: |
| `1.0.x` | Yes |
| `< 1.0.0` | No |

## Safety Hardening in `grpc-tap`

- **Memory Safety**: Every crate enforces `#![forbid(unsafe_code)]`.
- **Decompression Bomb Protection**: All `gzip` / `deflate` gRPC frame decompression is strictly length-bounded (`MAX_INSPECT_PAYLOAD_BYTES`).
- **Bounded Memory**: Method cardinality and event ring buffers are capped to prevent unbounded heap growth under traffic bursts or cardinality attacks.
- **Secret Redaction**: Pass `--redact` in shared/staging/production environments to scrub sensitive headers (`authorization`, `cookie`, `x-api-key`, `token`, `password`, `secret`, `credential`) and disable raw `req_b64` capture.
- **Non-Root Distroless Container**: The official `Dockerfile` runs as `nonroot:nonroot` on `gcr.io/distroless/cc-debian12:nonroot`.

## Reporting a Vulnerability

Please report security issues privately by opening a GitHub Security Advisory at:
https://github.com/liukun2634/grpc-tap/security/advisories/new

Do not disclose unpatched vulnerabilities in public issues. We aim to acknowledge reports within 48 hours.
