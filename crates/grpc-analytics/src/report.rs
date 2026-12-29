use std::fmt::Write;

use crate::engine::AnalyticsSnapshot;

/// Renders an `AnalyticsSnapshot` as pretty-printed JSON.
pub fn render_json(snapshot: &AnalyticsSnapshot) -> Result<String, serde_json::Error> {
    serde_json::to_string_pretty(snapshot)
}

/// Renders an `AnalyticsSnapshot` as a concise GitHub-flavored Markdown report.
pub fn render_markdown(snapshot: &AnalyticsSnapshot) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# grpc-tap Traffic Report\n");
    let _ = writeln!(out, "## Summary\n");
    let _ = writeln!(out, "| Metric | Value |");
    let _ = writeln!(out, "| --- | --- |");
    let _ = writeln!(out, "| Total RPCs | {} |", snapshot.total_calls);
    let _ = writeln!(
        out,
        "| Errors | {} ({:.2}%) |",
        snapshot.error_calls, snapshot.error_rate_pct
    );
    let _ = writeln!(out, "| Overall QPS | {:.2} |", snapshot.overall_qps);
    let _ = writeln!(
        out,
        "| Latency P50 / P95 / P99 / Max | {} / {} / {} / {} |",
        format_us(snapshot.latency.p50_us),
        format_us(snapshot.latency.p95_us),
        format_us(snapshot.latency.p99_us),
        format_us(snapshot.latency.max_us),
    );
    let _ = writeln!(
        out,
        "| Traffic (Req / Resp) | {} / {} |",
        format_bytes(snapshot.total_req_bytes),
        format_bytes(snapshot.total_resp_bytes)
    );
    let _ = writeln!(
        out,
        "| Messages (Req / Resp) | {} / {} |",
        snapshot.total_req_messages, snapshot.total_resp_messages
    );
    let _ = writeln!(
        out,
        "| Dropped Telemetry Events | {} |",
        snapshot.dropped_events
    );

    if !snapshot.status_counts.is_empty() {
        let _ = writeln!(out, "\n## gRPC Status Distribution\n");
        let _ = writeln!(out, "| Status | Count |");
        let _ = writeln!(out, "| --- | ---: |");
        for (status, count) in &snapshot.status_counts {
            let _ = writeln!(out, "| {status} | {count} |");
        }
    }

    if !snapshot.methods.is_empty() {
        let _ = writeln!(out, "\n## Per-Method Breakdown\n");
        let _ = writeln!(
            out,
            "| Method | Type | Calls | Errors | P50 | P95 | P99 | Max | Req/Resp Bytes |"
        );
        let _ = writeln!(
            out,
            "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
        );
        for m in &snapshot.methods {
            let _ = writeln!(
                out,
                "| `{}` | {} | {} | {} ({:.1}%) | {} | {} | {} | {} | {} / {} |",
                m.full_method,
                m.rpc_type,
                m.total_calls,
                m.error_calls,
                m.error_rate_pct,
                format_us(m.latency.p50_us),
                format_us(m.latency.p95_us),
                format_us(m.latency.p99_us),
                format_us(m.latency.max_us),
                format_bytes(m.req_bytes),
                format_bytes(m.resp_bytes),
            );
        }
    }

    if !snapshot.slow_events.is_empty() {
        let _ = writeln!(
            out,
            "\n## Slow RPCs (>= {})\n",
            format_us(snapshot.slow_threshold_us)
        );
        let _ = writeln!(out, "| RPC ID | Method | Status | Latency | Bytes |");
        let _ = writeln!(out, "| ---: | --- | --- | ---: | ---: |");
        for ev in snapshot.slow_events.iter().rev().take(20) {
            let _ = writeln!(
                out,
                "| {} | `{}` | {} | {} | {} |",
                ev.rpc_id,
                ev.full_method(),
                ev.status(),
                format_us(ev.latency_us),
                format_bytes(ev.total_bytes()),
            );
        }
    }

    if !snapshot.error_events.is_empty() {
        let _ = writeln!(out, "\n## Recent Errors\n");
        let _ = writeln!(out, "| RPC ID | Method | Status | Message | Latency |");
        let _ = writeln!(out, "| ---: | --- | --- | --- | ---: |");
        for ev in snapshot.error_events.iter().rev().take(20) {
            let msg = ev.status_message.replace('|', "\\|");
            let _ = writeln!(
                out,
                "| {} | `{}` | {} | {} | {} |",
                ev.rpc_id,
                ev.full_method(),
                ev.status(),
                msg,
                format_us(ev.latency_us),
            );
        }
    }

    out
}

/// Renders an `AnalyticsSnapshot` as an aligned plain-text CLI table.
pub fn render_table(snapshot: &AnalyticsSnapshot) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "Total RPCs: {} | Errors: {} ({:.2}%) | QPS: {:.2} | P50: {} | P95: {} | P99: {} | Max: {}",
        snapshot.total_calls,
        snapshot.error_calls,
        snapshot.error_rate_pct,
        snapshot.overall_qps,
        format_us(snapshot.latency.p50_us),
        format_us(snapshot.latency.p95_us),
        format_us(snapshot.latency.p99_us),
        format_us(snapshot.latency.max_us),
    );
    let _ = writeln!(
        out,
        "Traffic: Req {} ({} msgs) / Resp {} ({} msgs) | Dropped: {}\n",
        format_bytes(snapshot.total_req_bytes),
        snapshot.total_req_messages,
        format_bytes(snapshot.total_resp_bytes),
        snapshot.total_resp_messages,
        snapshot.dropped_events,
    );

    if !snapshot.methods.is_empty() {
        let _ = writeln!(
            out,
            "{:<42} {:<13} {:>8} {:>8} {:>10} {:>10} {:>10} {:>10}",
            "METHOD", "TYPE", "CALLS", "ERRORS", "P50", "P95", "P99", "BYTES"
        );
        let _ = writeln!(out, "{}", "-".repeat(118));
        for m in &snapshot.methods {
            let name = truncate_str(&m.full_method, 42);
            let _ = writeln!(
                out,
                "{:<42} {:<13} {:>8} {:>8} {:>10} {:>10} {:>10} {:>10}",
                name,
                m.rpc_type.short_label(),
                m.total_calls,
                m.error_calls,
                format_us(m.latency.p50_us),
                format_us(m.latency.p95_us),
                format_us(m.latency.p99_us),
                format_bytes(m.req_bytes.saturating_add(m.resp_bytes)),
            );
        }
    }

    if !snapshot.status_counts.is_empty() {
        let _ = writeln!(out, "\nStatus Codes:");
        for (status, count) in &snapshot.status_counts {
            let _ = writeln!(out, "  {:<28} {}", status, count);
        }
    }

    out
}

/// Formats microseconds into human-readable latency (`420µs`, `12.4ms`, `1.25s`).
pub fn format_us(us: u64) -> String {
    if us < 1_000 {
        format!("{us}µs")
    } else if us < 1_000_000 {
        format!("{:.2}ms", us as f64 / 1_000.0)
    } else {
        format!("{:.2}s", us as f64 / 1_000_000.0)
    }
}

/// Formats byte counts into human-readable units.
pub fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = 1024.0 * 1024.0;
    const GB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b < KB {
        format!("{bytes}B")
    } else if b < MB {
        format!("{:.1}KB", b / KB)
    } else if b < GB {
        format!("{:.2}MB", b / MB)
    } else {
        format!("{:.2}GB", b / GB)
    }
}

fn truncate_str(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_owned();
    }
    let keep = max_chars.saturating_sub(1);
    let prefix: String = s.chars().take(keep).collect();
    format!("{prefix}…")
}
