use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::Path;

use grpc_analytics::RpcEvent;

/// Streaming JSONL traffic recorder.
pub struct JsonlRecorder {
    writer: BufWriter<File>,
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
        Ok(Self {
            writer: BufWriter::new(file),
            written: 0,
        })
    }

    pub fn write_event(&mut self, event: &RpcEvent) -> Result<(), String> {
        serde_json::to_writer(&mut self.writer, event)
            .map_err(|e| format!("failed to serialize event: {e}"))?;
        self.writer
            .write_all(b"\n")
            .map_err(|e| format!("failed to write newline: {e}"))?;
        self.written += 1;
        #[allow(clippy::manual_is_multiple_of)]
        if self.written % 32 == 0 {
            let _ = self.writer.flush();
        }
        Ok(())
    }

    pub fn flush(&mut self) -> Result<(), String> {
        self.writer
            .flush()
            .map_err(|e| format!("failed to flush record file: {e}"))
    }

    pub fn written_count(&self) -> u64 {
        self.written
    }
}

/// Loads all recorded `RpcEvent` lines from a JSONL capture file.
pub fn load_jsonl_events(path: &Path) -> Result<Vec<RpcEvent>, String> {
    let file = File::open(path)
        .map_err(|e| format!("failed to open capture file {}: {e}", path.display()))?;
    let reader = BufReader::new(file);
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
