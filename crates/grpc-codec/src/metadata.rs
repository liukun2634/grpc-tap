use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Parsed gRPC HTTP/2 `:path` (`/{package.Service}/{Method}`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct GrpcPath {
    pub service: String,
    pub method: String,
}

impl GrpcPath {
    /// Returns the canonical `Service/Method` display string (without leading slash).
    pub fn full_method(&self) -> String {
        format!("{}/{}", self.service, self.method)
    }
}

impl fmt::Display for GrpcPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "/{}/{}", self.service, self.method)
    }
}

/// Parses a gRPC HTTP/2 `:path` such as `/demo.greeter.Greeter/SayHello`.
pub fn parse_grpc_path(path: &str) -> Option<GrpcPath> {
    let clean = path.split('?').next().unwrap_or(path);
    let rest = clean.strip_prefix('/')?;
    let mut parts = rest.split('/');
    let service = parts.next()?;
    let method = parts.next()?;
    if parts.next().is_some() || service.is_empty() || method.is_empty() {
        return None;
    }
    Some(GrpcPath {
        service: service.to_owned(),
        method: method.to_owned(),
    })
}

/// Canonical gRPC status codes (0..=16).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u32)]
pub enum GrpcStatus {
    Ok = 0,
    Cancelled = 1,
    Unknown = 2,
    InvalidArgument = 3,
    DeadlineExceeded = 4,
    NotFound = 5,
    AlreadyExists = 6,
    PermissionDenied = 7,
    ResourceExhausted = 8,
    FailedPrecondition = 9,
    Aborted = 10,
    OutOfRange = 11,
    Unimplemented = 12,
    Internal = 13,
    Unavailable = 14,
    DataLoss = 15,
    Unauthenticated = 16,
}

impl GrpcStatus {
    pub fn from_code(code: u32) -> Self {
        match code {
            0 => Self::Ok,
            1 => Self::Cancelled,
            2 => Self::Unknown,
            3 => Self::InvalidArgument,
            4 => Self::DeadlineExceeded,
            5 => Self::NotFound,
            6 => Self::AlreadyExists,
            7 => Self::PermissionDenied,
            8 => Self::ResourceExhausted,
            9 => Self::FailedPrecondition,
            10 => Self::Aborted,
            11 => Self::OutOfRange,
            12 => Self::Unimplemented,
            13 => Self::Internal,
            14 => Self::Unavailable,
            15 => Self::DataLoss,
            16 => Self::Unauthenticated,
            _ => Self::Unknown,
        }
    }

    pub fn parse_header(val: &str) -> Option<Self> {
        let trimmed = val.trim();
        if let Ok(code) = trimmed.parse::<u32>() {
            return Some(Self::from_code(code));
        }
        Self::from_name(trimmed)
    }

    pub fn from_name(name: &str) -> Option<Self> {
        match name.trim().to_ascii_uppercase().as_str() {
            "OK" => Some(Self::Ok),
            "CANCELLED" | "CANCELED" => Some(Self::Cancelled),
            "UNKNOWN" => Some(Self::Unknown),
            "INVALID_ARGUMENT" => Some(Self::InvalidArgument),
            "DEADLINE_EXCEEDED" => Some(Self::DeadlineExceeded),
            "NOT_FOUND" => Some(Self::NotFound),
            "ALREADY_EXISTS" => Some(Self::AlreadyExists),
            "PERMISSION_DENIED" => Some(Self::PermissionDenied),
            "RESOURCE_EXHAUSTED" => Some(Self::ResourceExhausted),
            "FAILED_PRECONDITION" => Some(Self::FailedPrecondition),
            "ABORTED" => Some(Self::Aborted),
            "OUT_OF_RANGE" => Some(Self::OutOfRange),
            "UNIMPLEMENTED" => Some(Self::Unimplemented),
            "INTERNAL" => Some(Self::Internal),
            "UNAVAILABLE" => Some(Self::Unavailable),
            "DATA_LOSS" => Some(Self::DataLoss),
            "UNAUTHENTICATED" => Some(Self::Unauthenticated),
            _ => None,
        }
    }

    pub const fn code(self) -> u32 {
        self as u32
    }

    pub const fn is_ok(self) -> bool {
        matches!(self, Self::Ok)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "OK",
            Self::Cancelled => "CANCELLED",
            Self::Unknown => "UNKNOWN",
            Self::InvalidArgument => "INVALID_ARGUMENT",
            Self::DeadlineExceeded => "DEADLINE_EXCEEDED",
            Self::NotFound => "NOT_FOUND",
            Self::AlreadyExists => "ALREADY_EXISTS",
            Self::PermissionDenied => "PERMISSION_DENIED",
            Self::ResourceExhausted => "RESOURCE_EXHAUSTED",
            Self::FailedPrecondition => "FAILED_PRECONDITION",
            Self::Aborted => "ABORTED",
            Self::OutOfRange => "OUT_OF_RANGE",
            Self::Unimplemented => "UNIMPLEMENTED",
            Self::Internal => "INTERNAL",
            Self::Unavailable => "UNAVAILABLE",
            Self::DataLoss => "DATA_LOSS",
            Self::Unauthenticated => "UNAUTHENTICATED",
        }
    }
}

impl fmt::Display for GrpcStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Maps an HTTP status code to a gRPC status code per the gRPC over HTTP/2 spec
/// when no `grpc-status` trailer/header is present.
pub fn grpc_status_from_http(http_status: u16) -> GrpcStatus {
    match http_status {
        200 => GrpcStatus::Ok,
        400 => GrpcStatus::Internal,
        401 => GrpcStatus::Unauthenticated,
        403 => GrpcStatus::PermissionDenied,
        404 => GrpcStatus::Unimplemented,
        429 | 502 | 503 | 504 => GrpcStatus::Unavailable,
        _ => GrpcStatus::Unknown,
    }
}

/// Percent-decodes a `grpc-message` trailer value per the gRPC HTTP/2 specification.
pub fn percent_decode_grpc_message(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Percent-encodes a `grpc-message` trailer value per the gRPC HTTP/2 specification.
pub fn percent_encode_grpc_message(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        if (0x20..=0x7e).contains(&b) && b != b'%' {
            out.push(b as char);
        } else {
            use std::fmt::Write;
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Parses a `grpc-timeout` header value (e.g., `500m`, `10S`, `1H`, `250u`, `1000n`).
pub fn parse_grpc_timeout(val: &str) -> Option<Duration> {
    let s = val.trim();
    if s.len() < 2 {
        return None;
    }
    let (num_str, unit) = s.split_at(s.len() - 1);
    if num_str.len() > 8 {
        return None;
    }
    let n: u64 = num_str.parse().ok()?;
    match unit {
        "H" => Some(Duration::from_secs(n.saturating_mul(3600))),
        "M" => Some(Duration::from_secs(n.saturating_mul(60))),
        "S" => Some(Duration::from_secs(n)),
        "m" => Some(Duration::from_millis(n)),
        "u" => Some(Duration::from_micros(n)),
        "n" => Some(Duration::from_nanos(n)),
        _ => None,
    }
}

/// Parsed `grpc-encoding` header value.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum GrpcEncoding {
    #[default]
    Identity,
    Gzip,
    Deflate,
    Unknown(String),
}

impl GrpcEncoding {
    pub fn parse(val: &str) -> Self {
        match val.trim().to_ascii_lowercase().as_str() {
            "" | "identity" => Self::Identity,
            "gzip" => Self::Gzip,
            "deflate" => Self::Deflate,
            other => Self::Unknown(other.to_owned()),
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Identity => "identity",
            Self::Gzip => "gzip",
            Self::Deflate => "deflate",
            Self::Unknown(s) => s.as_str(),
        }
    }
}

/// Parsed gRPC `content-type` header.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum GrpcContentType {
    Grpc,
    GrpcProto,
    GrpcWeb,
    GrpcWebProto,
    GrpcWebText,
    Other(String),
}

pub fn parse_content_type(val: &str) -> Option<GrpcContentType> {
    let media = val.split(';').next()?.trim().to_ascii_lowercase();
    if !media.starts_with("application/grpc") {
        return None;
    }
    let ct = match media.as_str() {
        "application/grpc" => GrpcContentType::Grpc,
        "application/grpc+proto" => GrpcContentType::GrpcProto,
        "application/grpc-web" => GrpcContentType::GrpcWeb,
        "application/grpc-web+proto" => GrpcContentType::GrpcWebProto,
        "application/grpc-web-text" | "application/grpc-web-text+proto" => {
            GrpcContentType::GrpcWebText
        }
        _ => GrpcContentType::Other(media),
    };
    Some(ct)
}

pub fn is_grpc_content_type(val: &str) -> bool {
    parse_content_type(val).is_some()
}

/// gRPC streaming modality.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RpcType {
    Unary,
    ServerStreaming,
    ClientStreaming,
    BidiStreaming,
}

impl RpcType {
    pub const fn from_descriptor(client_streaming: bool, server_streaming: bool) -> Self {
        match (client_streaming, server_streaming) {
            (false, false) => Self::Unary,
            (false, true) => Self::ServerStreaming,
            (true, false) => Self::ClientStreaming,
            (true, true) => Self::BidiStreaming,
        }
    }

    pub const fn infer_from_counts(req_messages: u64, resp_messages: u64) -> Self {
        match (req_messages > 1, resp_messages > 1) {
            (false, false) => Self::Unary,
            (false, true) => Self::ServerStreaming,
            (true, false) => Self::ClientStreaming,
            (true, true) => Self::BidiStreaming,
        }
    }

    pub const fn short_label(self) -> &'static str {
        match self {
            Self::Unary => "unary",
            Self::ServerStreaming => "server-stream",
            Self::ClientStreaming => "client-stream",
            Self::BidiStreaming => "bidi-stream",
        }
    }
}

impl fmt::Display for RpcType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.short_label())
    }
}
