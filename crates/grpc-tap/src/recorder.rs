use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::path::Path;

use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use grpc_analytics::RpcEvent;

enum RecordSink {
    Plain(BufWriter<File>),
    Gzip(BufWriter<GzEncoder<File>>),
}

impl Write for RecordSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(w) => w.write(buf),
            Self::Gzip(w) => w.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(w) => w.flush(),
            Self::Gzip(w) => w.flush(),
        }
    }
}

/// Streaming JSONL traffic recorder with automatic `.jsonl.gz` gzip compression.
pub struct JsonlRecorder {
    sink: Option<RecordSink>,
    written: u64,
}

impl JsonlRecorder {
    pub fn create(path: &Path) -> Result<Self, String> {
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)
            .map_err(|e| format!("failed to open record file {}: {e}", path.display()))?;

        let is_gzip = path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("gz"));

        let sink = if is_gzip {
            RecordSink::Gzip(BufWriter::new(GzEncoder::new(file, Compression::default())))
        } else {
            RecordSink::Plain(BufWriter::new(file))
        };

        Ok(Self {
            sink: Some(sink),
            written: 0,
        })
    }

    pub fn write_event(&mut self, event: &RpcEvent) -> Result<(), String> {
        let sink = self
            .sink
            .as_mut()
            .ok_or_else(|| "recorder already closed".to_owned())?;
        serde_json::to_writer(&mut *sink, event)
            .map_err(|e| format!("failed to serialize event: {e}"))?;
        sink.write_all(b"\n")
            .map_err(|e| format!("failed to write newline: {e}"))?;
        self.written += 1;
        #[allow(clippy::manual_is_multiple_of)]
        if self.written % 32 == 0 {
            let _ = sink.flush();
        }
        Ok(())
    }

    pub fn flush(&mut self) -> Result<(), String> {
        if let Some(ref mut sink) = self.sink {
            sink.flush()
                .map_err(|e| format!("failed to flush record file: {e}"))?;
        }
        Ok(())
    }

    /// Finalizes and flushes the output stream (including the gzip trailer for `.gz` files).
    pub fn finish(&mut self) -> Result<(), String> {
        if let Some(sink) = self.sink.take() {
            match sink {
                RecordSink::Plain(mut w) => {
                    w.flush()
                        .map_err(|e| format!("failed to flush record file: {e}"))?;
                }
                RecordSink::Gzip(mut w) => {
                    w.flush()
                        .map_err(|e| format!("failed to flush gzip buffer: {e}"))?;
                    let encoder = w
                        .into_inner()
                        .map_err(|e| format!("failed to finalize gzip writer: {e}"))?;
                    encoder
                        .finish()
                        .map_err(|e| format!("failed to write gzip trailer: {e}"))?;
                }
            }
        }
        Ok(())
    }

    pub fn written_count(&self) -> u64 {
        self.written
    }
}

impl Drop for JsonlRecorder {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

/// Loads recorded `RpcEvent` lines from a `.jsonl` file, a `.jsonl.gz` gzipped capture,
/// or stdin when `path` is `"-"`.
pub fn load_jsonl_events(path: &Path) -> Result<Vec<RpcEvent>, String> {
    if path == Path::new("-") {
        let stdin = io::stdin();
        let locked = stdin.lock();
        return parse_reader_auto_gzip(locked);
    }

    let file = File::open(path)
        .map_err(|e| format!("failed to open capture file {}: {e}", path.display()))?;
    parse_reader_auto_gzip(file)
}

fn parse_reader_auto_gzip<R: Read>(reader: R) -> Result<Vec<RpcEvent>, String> {
    let mut buf_reader = BufReader::new(reader);
    let prefix = buf_reader
        .fill_buf()
        .map_err(|e| format!("failed to peek capture stream: {e}"))?;
    let is_gzip = prefix.len() >= 2 && prefix[0] == 0x1f && prefix[1] == 0x8b;

    if is_gzip {
        let gz = BufReader::new(GzDecoder::new(buf_reader));
        read_lines(gz)
    } else {
        read_lines(buf_reader)
    }
}

fn read_lines<R: BufRead>(reader: R) -> Result<Vec<RpcEvent>, String> {
    let mut events = Vec::new();
    for (idx, line) in reader.lines().enumerate() {
        let line = line.map_err(|e| format!("I/O error on line {}: {e}", idx + 1))?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let ev: RpcEvent = serde_json::from_str(trimmed)
            .map_err(|e| format!("JSON parse error on line {}: {e}", idx + 1))?;
        events.push(ev);
    }
    Ok(events)
}
