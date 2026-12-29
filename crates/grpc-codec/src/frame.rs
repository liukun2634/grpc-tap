use std::io::{Read, Write};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use flate2::Compression;
use flate2::read::{GzDecoder, ZlibDecoder};
use flate2::write::GzEncoder;

use crate::error::CodecError;
use crate::metadata::GrpcEncoding;

/// Fixed 5-byte gRPC Length-Prefixed-Message header size:
/// 1 byte compressed flag + 4 bytes big-endian unsigned length.
pub const GRPC_FRAME_HEADER_LEN: usize = 5;

/// Default maximum gRPC frame payload size (16 MiB).
pub const DEFAULT_MAX_FRAME_SIZE: usize = 16 * 1024 * 1024;

/// A single scanned gRPC Length-Prefixed Message frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrpcFrame {
    pub compressed: bool,
    pub payload: Bytes,
}

impl GrpcFrame {
    /// Returns the uncompressed message bytes, decompressing if `compressed` is true.
    pub fn decompressed_payload(
        &self,
        encoding: &GrpcEncoding,
        max_decompressed_size: usize,
    ) -> Result<Bytes, CodecError> {
        if !self.compressed {
            return Ok(self.payload.clone());
        }
        decompress_payload(&self.payload, encoding, max_decompressed_size)
    }
}

/// Result of attempting to scan one gRPC frame from a byte slice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrameScanStatus {
    Incomplete,
    Complete { frame: GrpcFrame, consumed: usize },
}

/// Pure Sans-IO scanner for a single gRPC Length-Prefixed Message frame.
pub fn scan_grpc_frame(buf: &[u8], max_frame_size: usize) -> Result<FrameScanStatus, CodecError> {
    if buf.len() < GRPC_FRAME_HEADER_LEN {
        return Ok(FrameScanStatus::Incomplete);
    }

    let flag = buf[0];
    if flag > 1 {
        return Err(CodecError::InvalidCompressionFlag(flag));
    }
    let compressed = flag == 1;

    let length = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
    if length > max_frame_size {
        return Err(CodecError::FrameTooLarge {
            length,
            max: max_frame_size,
        });
    }

    let total = GRPC_FRAME_HEADER_LEN
        .checked_add(length)
        .ok_or(CodecError::FrameTooLarge {
            length,
            max: max_frame_size,
        })?;

    if buf.len() < total {
        return Ok(FrameScanStatus::Incomplete);
    }

    let payload = Bytes::copy_from_slice(&buf[GRPC_FRAME_HEADER_LEN..total]);
    Ok(FrameScanStatus::Complete {
        frame: GrpcFrame {
            compressed,
            payload,
        },
        consumed: total,
    })
}

/// Encodes a Protobuf payload into a 5-byte length-prefixed gRPC frame.
/// When `compress_gzip` is true, the payload is gzip-compressed and the flag byte is set to `1`.
pub fn encode_grpc_frame(payload: &[u8], compress_gzip: bool) -> Result<Bytes, CodecError> {
    let body = if compress_gzip {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(payload)?;
        encoder.finish()?
    } else {
        payload.to_vec()
    };

    let len_u32 = u32::try_from(body.len()).map_err(|_| CodecError::FrameTooLarge {
        length: body.len(),
        max: u32::MAX as usize,
    })?;

    let mut out = BytesMut::with_capacity(GRPC_FRAME_HEADER_LEN + body.len());
    out.put_u8(u8::from(compress_gzip));
    out.put_u32(len_u32);
    out.put_slice(&body);
    Ok(out.freeze())
}

/// Decompresses a gRPC frame payload using the specified `grpc-encoding`,
/// enforcing a strict maximum output size to prevent decompression bombs.
pub fn decompress_payload(
    payload: &[u8],
    encoding: &GrpcEncoding,
    max_decompressed_size: usize,
) -> Result<Bytes, CodecError> {
    match encoding {
        GrpcEncoding::Identity => Ok(Bytes::copy_from_slice(payload)),
        GrpcEncoding::Gzip => {
            let decoder = GzDecoder::new(payload);
            read_bounded(decoder, max_decompressed_size)
        }
        GrpcEncoding::Deflate => {
            let decoder = ZlibDecoder::new(payload);
            read_bounded(decoder, max_decompressed_size)
        }
        GrpcEncoding::Unknown(name) => Err(CodecError::UnsupportedEncoding(name.clone())),
    }
}

fn read_bounded<R: Read>(reader: R, max_size: usize) -> Result<Bytes, CodecError> {
    let limit = (max_size as u64).saturating_add(1);
    let mut out = Vec::new();
    reader.take(limit).read_to_end(&mut out)?;
    if out.len() > max_size {
        return Err(CodecError::DecompressedTooLarge { max: max_size });
    }
    Ok(Bytes::from(out))
}

/// Incremental streaming decoder that accumulates arbitrary HTTP/2 DATA chunks
/// and yields complete gRPC frames without losing partial boundaries.
#[derive(Debug)]
pub struct GrpcFrameDecoder {
    buf: BytesMut,
    max_frame_size: usize,
}

impl Default for GrpcFrameDecoder {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_FRAME_SIZE)
    }
}

impl GrpcFrameDecoder {
    pub fn new(max_frame_size: usize) -> Self {
        Self {
            buf: BytesMut::new(),
            max_frame_size,
        }
    }

    /// Appends an HTTP/2 DATA chunk into the internal buffer.
    pub fn push(&mut self, chunk: &[u8]) {
        if !chunk.is_empty() {
            self.buf.extend_from_slice(chunk);
        }
    }

    /// Attempts to decode the next complete gRPC frame from the buffer.
    pub fn next_frame(&mut self) -> Result<Option<GrpcFrame>, CodecError> {
        match scan_grpc_frame(&self.buf, self.max_frame_size)? {
            FrameScanStatus::Incomplete => Ok(None),
            FrameScanStatus::Complete { frame, consumed } => {
                self.buf.advance(consumed);
                Ok(Some(frame))
            }
        }
    }

    /// Drains all currently complete frames from the buffer.
    pub fn drain_frames(&mut self) -> Result<Vec<GrpcFrame>, CodecError> {
        let mut frames = Vec::new();
        while let Some(frame) = self.next_frame()? {
            frames.push(frame);
        }
        Ok(frames)
    }

    /// Returns the number of buffered, unconsumed bytes remaining.
    pub fn buffered_len(&self) -> usize {
        self.buf.len()
    }
}
