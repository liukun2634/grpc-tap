use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;

use grpc_analytics::{AnalyticsSnapshot, format_us};
use serde::Serialize;

use crate::analyze::AnalyzeFormat;

/// Thresholds for the CI regression gate (`grpc-tap diff`).
#[derive(Debug, Clone)]
pub struct DiffThresholds {
    pub max_p99_increase_pct: f64,
    pub max_error_rate_increase: f64,
    pub fail_on_new_errors: bool,
}

impl Default for DiffThresholds {
    fn default() -> Self {
        Self {
            max_p99_increase_pct: 20.0,
            max_error_rate_increase: 1.0,
            fail_on_new_errors: true,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct MethodDiff {
    pub full_method: String,
    pub base_calls: u64,
    pub curr_calls: u64,
    pub base_p99_us: u64,
    pub curr_p99_us: u64,
    pub p99_change_pct: f64,
    pub base_error_rate_pct: f64,
    pub curr_error_rate_pct: f64,
    pub error_rate_delta_pp: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct DiffReport {
    pub passed: bool,
    pub violations: Vec<String>,
    pub base_total_calls: u64,
    pub curr_total_calls: u64,
    pub base_p99_us: u64,
    pub curr_p99_us: u64,
    pub p99_change_pct: f64,
    pub base_error_rate_pct: f64,
    pub curr_error_rate_pct: f64,
    pub error_rate_delta_pp: f64,
    pub new_error_codes: Vec<(String, u64)>,
    pub methods: Vec<MethodDiff>,
}

/// Loads two JSON report files (`--report-json` or `analyze --format json`) and diffs them.
pub fn diff_report_files(
    baseline_path: &Path,
    current_path: &Path,
    thresholds: &DiffThresholds,
) -> Result<DiffReport, String> {
    let base_raw = std::fs::read_to_string(baseline_path)
        .map_err(|e| format!("failed to read baseline {}: {e}", baseline_path.display()))?;
    let curr_raw = std::fs::read_to_string(current_path)
        .map_err(|e| format!("failed to read current {}: {e}", current_path.display()))?;
    let base: AnalyticsSnapshot = serde_json::from_str(&base_raw)
        .map_err(|e| format!("invalid baseline JSON {}: {e}", baseline_path.display()))?;
    let curr: AnalyticsSnapshot = serde_json::from_str(&curr_raw)
        .map_err(|e| format!("invalid current JSON {}: {e}", current_path.display()))?;
    Ok(compare_snapshots(&base, &curr, thresholds))
}

/// Compares two `AnalyticsSnapshot` instances against regression thresholds.
pub fn compare_snapshots(
    base: &AnalyticsSnapshot,
    curr: &AnalyticsSnapshot,
    thresholds: &DiffThresholds,
) -> DiffReport {
    let mut violations = Vec::new();

    let p99_change_pct = pct_change(base.latency.p99_us, curr.latency.p99_us);
    if base.latency.p99_us > 0 && p99_change_pct > thresholds.max_p99_increase_pct {
        violations.push(format!(
            "global P99 latency regressed by +{p99_change_pct:.1}% ({} -> {}, limit +{:.1}%)",
            format_us(base.latency.p99_us),
            format_us(curr.latency.p99_us),
            thresholds.max_p99_increase_pct
        ));
    }

    let error_rate_delta_pp = curr.error_rate_pct - base.error_rate_pct;
    if error_rate_delta_pp > thresholds.max_error_rate_increase {
        violations.push(format!(
            "global error rate increased by +{error_rate_delta_pp:.2}pp ({:.2}% -> {:.2}%, limit +{:.2}pp)",
            base.error_rate_pct, curr.error_rate_pct, thresholds.max_error_rate_increase
        ));
    }

    let mut new_error_codes = Vec::new();
    for (status, &count) in &curr.status_counts {
        if count > 0 && !status.starts_with("OK ") && !base.status_counts.contains_key(status) {
            new_error_codes.push((status.clone(), count));
        }
    }
    if thresholds.fail_on_new_errors && !new_error_codes.is_empty() {
        let names: Vec<String> = new_error_codes
            .iter()
            .map(|(k, c)| format!("{k}={c}"))
            .collect();
        violations.push(format!(
            "new non-OK gRPC status code(s) appeared: {}",
            names.join(", ")
        ));
    }

    // Per-method breakdown
    let base_map: BTreeMap<&str, _> = base
        .methods
        .iter()
        .map(|m| (m.full_method.as_str(), m))
        .collect();
    let curr_map: BTreeMap<&str, _> = curr
        .methods
        .iter()
        .map(|m| (m.full_method.as_str(), m))
        .collect();

    let mut all_keys: Vec<&str> = base_map.keys().chain(curr_map.keys()).copied().collect();
    all_keys.sort_unstable();
    all_keys.dedup();

    let mut methods = Vec::with_capacity(all_keys.len());
    for key in all_keys {
        let bm = base_map.get(key).copied();
        let cm = curr_map.get(key).copied();
        let base_calls = bm.map_or(0, |m| m.total_calls);
        let curr_calls = cm.map_or(0, |m| m.total_calls);
        let base_p99 = bm.map_or(0, |m| m.latency.p99_us);
        let curr_p99 = cm.map_or(0, |m| m.latency.p99_us);
        let mp99_pct = pct_change(base_p99, curr_p99);
        let base_err = bm.map_or(0.0, |m| m.error_rate_pct);
        let curr_err = cm.map_or(0.0, |m| m.error_rate_pct);
        let merr_delta = curr_err - base_err;

        if base_p99 > 0 && curr_calls > 0 && mp99_pct > thresholds.max_p99_increase_pct {
            violations.push(format!(
                "method {key} P99 regressed by +{mp99_pct:.1}% ({} -> {}, limit +{:.1}%)",
                format_us(base_p99),
                format_us(curr_p99),
                thresholds.max_p99_increase_pct
            ));
        }
        if curr_calls > 0 && merr_delta > thresholds.max_error_rate_increase {
            violations.push(format!(
                "method {key} error rate increased by +{merr_delta:.2}pp ({base_err:.2}% -> {curr_err:.2}%)",
            ));
        }

        methods.push(MethodDiff {
            full_method: key.to_owned(),
            base_calls,
            curr_calls,
            base_p99_us: base_p99,
            curr_p99_us: curr_p99,
            p99_change_pct: mp99_pct,
            base_error_rate_pct: base_err,
            curr_error_rate_pct: curr_err,
            error_rate_delta_pp: merr_delta,
        });
    }

    DiffReport {
        passed: violations.is_empty(),
        violations,
        base_total_calls: base.total_calls,
        curr_total_calls: curr.total_calls,
        base_p99_us: base.latency.p99_us,
        curr_p99_us: curr.latency.p99_us,
        p99_change_pct,
        base_error_rate_pct: base.error_rate_pct,
        curr_error_rate_pct: curr.error_rate_pct,
        error_rate_delta_pp,
        new_error_codes,
        methods,
    }
}

pub fn render_diff_report(report: &DiffReport, format: AnalyzeFormat) -> Result<String, String> {
    match format {
        AnalyzeFormat::Json => {
            serde_json::to_string_pretty(report).map_err(|e| format!("JSON render error: {e}"))
        }
        AnalyzeFormat::Markdown => Ok(render_diff_markdown(report)),
        AnalyzeFormat::Table => Ok(render_diff_table(report)),
    }
}

fn render_diff_table(r: &DiffReport) -> String {
    let mut out = String::new();
    let verdict = if r.passed { "PASS" } else { "FAIL" };
    let _ = writeln!(out, "=== grpc-tap CI Regression Diff [{verdict}] ===");
    let _ = writeln!(
        out,
        "Total RPCs: {} -> {} | P99: {} -> {} ({:+.1}%) | Error Rate: {:.2}% -> {:.2}% ({:+.2}pp)",
        r.base_total_calls,
        r.curr_total_calls,
        format_us(r.base_p99_us),
        format_us(r.curr_p99_us),
        r.p99_change_pct,
        r.base_error_rate_pct,
        r.curr_error_rate_pct,
        r.error_rate_delta_pp,
    );

    if !r.methods.is_empty() {
        let _ = writeln!(
            out,
            "\n{:<42} {:>10} {:>10} {:>9} {:>14}",
            "METHOD", "BASE P99", "CURR P99", "DELTA", "ERR RATE"
        );
        let _ = writeln!(out, "{}", "-".repeat(90));
        for m in &r.methods {
            let _ = writeln!(
                out,
                "{:<42} {:>10} {:>10} {:>+8.1}% {:>6.1}%->{:>5.1}%",
                m.full_method,
                format_us(m.base_p99_us),
                format_us(m.curr_p99_us),
                m.p99_change_pct,
                m.base_error_rate_pct,
                m.curr_error_rate_pct,
            );
        }
    }

    if !r.violations.is_empty() {
        let _ = writeln!(out, "\nRegressions Detected:");
        for v in &r.violations {
            let _ = writeln!(out, "  - {v}");
        }
    }
    out
}

fn render_diff_markdown(r: &DiffReport) -> String {
    let mut out = String::new();
    let verdict = if r.passed { "PASS" } else { "FAIL" };
    let _ = writeln!(out, "# grpc-tap Regression Diff ({verdict})\n");
    let _ = writeln!(out, "| Metric | Baseline | Current | Delta |");
    let _ = writeln!(out, "| --- | ---: | ---: | ---: |");
    let _ = writeln!(
        out,
        "| Total RPCs | {} | {} | {:+} |",
        r.base_total_calls,
        r.curr_total_calls,
        r.curr_total_calls as i64 - r.base_total_calls as i64
    );
    let _ = writeln!(
        out,
        "| Global P99 | {} | {} | {:+.1}% |",
        format_us(r.base_p99_us),
        format_us(r.curr_p99_us),
        r.p99_change_pct
    );
    let _ = writeln!(
        out,
        "| Error Rate | {:.2}% | {:.2}% | {:+.2}pp |",
        r.base_error_rate_pct, r.curr_error_rate_pct, r.error_rate_delta_pp
    );
    if !r.violations.is_empty() {
        let _ = writeln!(out, "\n## Violations\n");
        for v in &r.violations {
            let _ = writeln!(out, "- {v}");
        }
    }
    out
}

fn pct_change(base: u64, curr: u64) -> f64 {
    if base == 0 {
        return 0.0;
    }
    ((curr as f64 - base as f64) / base as f64) * 100.0
}
