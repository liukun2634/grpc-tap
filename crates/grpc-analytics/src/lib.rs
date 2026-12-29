#![forbid(unsafe_code)]

//! Pure Rust bounded-memory analytics engine for gRPC traffic.

pub mod engine;
pub mod report;

pub use engine::{
    AnalyticsConfig, AnalyticsEngine, AnalyticsSnapshot, LatencySummary, MethodSnapshot, RpcEvent,
    SPARKLINE_WINDOW_SECS,
};
pub use report::{format_bytes, format_us, render_json, render_markdown, render_table};

#[cfg(test)]
mod tests {
    use super::*;
    use grpc_codec::RpcType;

    fn make_event(
        id: u64,
        ts_sec: u64,
        method: &str,
        status_code: u32,
        latency_us: u64,
        bytes: u64,
    ) -> RpcEvent {
        RpcEvent {
            timestamp_us: ts_sec * 1_000_000,
            rpc_id: id,
            service: "demo.Orders".into(),
            method: method.into(),
            rpc_type: RpcType::Unary,
            status_code,
            status_message: if status_code == 0 {
                String::new()
            } else {
                "boom".into()
            },
            latency_us,
            req_bytes: bytes / 2,
            resp_bytes: bytes - bytes / 2,
            req_messages: 1,
            resp_messages: 1,
            req_json: None,
            resp_json: None,
            req_b64: None,
            req_encoding: "identity".into(),
            resp_encoding: "identity".into(),
            req_headers: Vec::new(),
            resp_headers: Vec::new(),
            resp_trailers: Vec::new(),
            decode_mode: "schema".into(),
            injected_fault: None,
        }
    }

    #[test]
    fn percentiles_and_status_aggregation_are_accurate() {
        let mut engine = AnalyticsEngine::new(AnalyticsConfig {
            slow_threshold_us: 800,
            large_payload_bytes: 500,
            ..Default::default()
        });

        for i in 1..=100u64 {
            let status = if i % 10 == 0 { 14 } else { 0 };
            engine.record(make_event(
                i,
                1_700_000_000 + (i % 5),
                "CreateOrder",
                status,
                i * 10,
                100,
            ));
        }

        let snap = engine.snapshot(1_700_000_005 * 1_000_000);
        assert_eq!(snap.total_calls, 100);
        assert_eq!(snap.error_calls, 10);
        assert!((snap.error_rate_pct - 10.0).abs() < 0.01);
        // P50 around 500us, P95 around 950us, P99 around 990us
        assert!((480..=520).contains(&snap.latency.p50_us));
        assert!((930..=970).contains(&snap.latency.p95_us));
        assert!((980..=1000).contains(&snap.latency.p99_us));
        assert_eq!(snap.status_counts.get("OK (0)"), Some(&90));
        assert_eq!(snap.status_counts.get("UNAVAILABLE (14)"), Some(&10));
        assert_eq!(snap.error_events.len(), 10);
        assert_eq!(snap.slow_events.len(), 21); // 800..=1000
        assert_eq!(snap.qps_sparkline.len(), SPARKLINE_WINDOW_SECS);
        assert_eq!(snap.p99_sparkline_us.len(), SPARKLINE_WINDOW_SECS);
    }

    #[test]
    fn memory_bounds_enforced_for_methods_and_ring_buffers() {
        let mut engine = AnalyticsEngine::new(AnalyticsConfig {
            slow_threshold_us: 10,
            large_payload_bytes: 10,
            max_methods: 3,
            max_live_events: 5,
            max_slow_events: 4,
            max_error_events: 3,
            max_large_events: 2,
        });

        for i in 0..20u64 {
            engine.record(make_event(i, 1_700_000_000, &format!("M{i}"), 13, 500, 500));
        }

        let snap = engine.snapshot(1_700_000_001 * 1_000_000);
        // 3 tracked methods + 1 overflow bucket
        assert_eq!(snap.methods.len(), 4);
        assert_eq!(snap.live_events.len(), 5);
        assert_eq!(snap.slow_events.len(), 4);
        assert_eq!(snap.error_events.len(), 3);
        assert_eq!(snap.large_events.len(), 2);
        // Oldest entries evicted, newest retained
        assert_eq!(snap.live_events.last().unwrap().rpc_id, 19);
    }

    #[test]
    fn reports_render_without_error() {
        let mut engine = AnalyticsEngine::new(AnalyticsConfig::default());
        engine.record(make_event(1, 1_700_000_000, "GetOrder", 0, 1250, 256));
        let snap = engine.snapshot(1_700_000_001 * 1_000_000);

        let json = render_json(&snap).unwrap();
        assert!(json.contains("demo.Orders/GetOrder"));
        let md = render_markdown(&snap);
        assert!(md.contains("# grpc-tap Traffic Report"));
        assert!(md.contains("demo.Orders/GetOrder"));
        let table = render_table(&snap);
        assert!(table.contains("demo.Orders/GetOrder"));
    }
}
