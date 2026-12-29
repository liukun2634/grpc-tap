use std::path::Path;

use grpc_analytics::{
    AnalyticsConfig, AnalyticsEngine, AnalyticsSnapshot, render_json, render_markdown, render_table,
};

use crate::recorder::load_jsonl_events;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnalyzeFormat {
    Table,
    Json,
    Markdown,
}

/// Loads a recorded JSONL traffic capture and produces an analytics snapshot.
pub fn analyze_file(path: &Path, slow_ms: u64, large_kb: u64) -> Result<AnalyticsSnapshot, String> {
    let events = load_jsonl_events(path)?;
    let mut engine = AnalyticsEngine::new(AnalyticsConfig {
        slow_threshold_us: slow_ms.saturating_mul(1_000),
        large_payload_bytes: large_kb.saturating_mul(1024),
        ..Default::default()
    });
    let mut max_ts = 0u64;
    for ev in events {
        max_ts = max_ts.max(ev.timestamp_us);
        engine.record(ev);
    }
    Ok(engine.snapshot(max_ts))
}

/// Renders an analyzed snapshot in the chosen output format.
pub fn render_analysis(
    snapshot: &AnalyticsSnapshot,
    format: AnalyzeFormat,
) -> Result<String, String> {
    match format {
        AnalyzeFormat::Table => Ok(render_table(snapshot)),
        AnalyzeFormat::Json => render_json(snapshot).map_err(|e| format!("JSON render error: {e}")),
        AnalyzeFormat::Markdown => Ok(render_markdown(snapshot)),
    }
}
