use thiserror::Error;

#[derive(Debug, Error)]
pub enum CodecError {
    #[error("invalid gRPC compression flag: 0x{0:02x} (expected 0 or 1)")]
    InvalidCompressionFlag(u8),

    #[error("gRPC frame length {length} exceeds maximum allowed {max}")]
    FrameTooLarge { length: usize, max: usize },

    #[error("decompressed payload exceeds maximum allowed size of {max} bytes")]
    DecompressedTooLarge { max: usize },

    #[error("unsupported gRPC compression encoding: {0}")]
    UnsupportedEncoding(String),

    #[error("compression/decompression I/O error: {0}")]
    CompressionIo(#[from] std::io::Error),

    #[error("descriptor error: {0}")]
    Descriptor(String),

    #[error("protobuf wire decode error: {0}")]
    ProtobufDecode(String),

    #[error("protobuf JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),
}
