use std::collections::{BTreeMap, HashMap, VecDeque};

use grpc_codec::{GrpcStatus, RpcType};
use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Number of seconds in the rolling QPS / P99 sparkline window.
pub const SPARKLINE_WINDOW_SECS: usize = 60;

/// Maximum latency recorded directly before clamping (1 hour in microseconds).
const HIST_MAX_US: u64 = 3_600_000_000;

/// A single completed gRPC RPC telemetry event.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcEvent {
    pub timestamp_us: u64,
    pub rpc_id: u64,
    pub service: String,
    pub method: String,
    pub rpc_type: RpcType,
    pub status_code: u32,
    pub status_message: String,
    pub latency_us: u64,
    pub req_bytes: u64,
    pub resp_bytes: u64,
    pub req_messages: u64,
    pub resp_messages: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub req_json: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resp_json: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub req_b64: Option<String>,
    #[serde(default)]
    pub req_encoding: String,
    #[serde(default)]
    pub resp_encoding: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub req_headers: Vec<(String, String)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resp_headers: Vec<(String, String)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resp_trailers: Vec<(String, String)>,
    #[serde(default)]
    pub decode_mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub injected_fault: Option<String>,
}

impl RpcEvent {
    pub fn full_method(&self) -> String {
        format!("{}/{}", self.service, self.method)
    }

    pub fn status(&self) -> GrpcStatus {
        GrpcStatus::from_code(self.status_code)
    }

    pub fn is_error(&self) -> bool {
        self.status_code != 0
    }

    pub fn total_bytes(&self) -> u64 {
        self.req_bytes.saturating_add(self.resp_bytes)
    }
}

/// Configuration controlling bounded memory limits and anomaly thresholds.
#[derive(Debug, Clone)]
pub struct AnalyticsConfig {
    pub slow_threshold_us: u64,
    pub large_payload_bytes: u64,
    pub max_methods: usize,
    pub max_live_events: usize,
    pub max_slow_events: usize,
    pub max_error_events: usize,
    pub max_large_events: usize,
}

impl Default for AnalyticsConfig {
    fn default() -> Self {
        Self {
            slow_threshold_us: 100_000,     // 100 ms
            large_payload_bytes: 64 * 1024, // 64 KiB
            max_methods: 1024,
            max_live_events: 500,
            max_slow_events: 200,
            max_error_events: 200,
            max_large_events: 200,
        }
    }
}

/// Latency percentile summary in microseconds.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LatencySummary {
    pub min_us: u64,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub max_us: u64,
    pub mean_us: f64,
}

impl LatencySummary {
    fn from_histogram(h: &Histogram<u64>) -> Self {
        if h.is_empty() {
            return Self::default();
        }
        Self {
            min_us: h.min(),
            p50_us: h.value_at_quantile(0.50),
            p95_us: h.value_at_quantile(0.95),
            p99_us: h.value_at_quantile(0.99),
            max_us: h.max(),
            mean_us: h.mean(),
        }
    }
}

/// Snapshot of metrics for a single `Service/Method`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MethodSnapshot {
    pub service: String,
    pub method: String,
    pub full_method: String,
    pub rpc_type: RpcType,
    pub total_calls: u64,
    pub error_calls: u64,
    pub error_rate_pct: f64,
    pub qps: f64,
    pub req_bytes: u64,
    pub resp_bytes: u64,
    pub req_messages: u64,
    pub resp_messages: u64,
    pub latency: LatencySummary,
    pub status_counts: BTreeMap<String, u64>,
}

/// Immutable point-in-time snapshot of all analytics state for TUI rendering and reports.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AnalyticsSnapshot {
    pub generated_at_us: u64,
    pub uptime_secs: f64,
    pub total_calls: u64,
    pub error_calls: u64,
    pub error_rate_pct: f64,
    pub overall_qps: f64,
    pub recent_qps: f64,
    pub total_req_bytes: u64,
    pub total_resp_bytes: u64,
    pub total_req_messages: u64,
    pub total_resp_messages: u64,
    pub dropped_events: u64,
    pub slow_threshold_us: u64,
    pub large_payload_bytes: u64,
    pub latency: LatencySummary,
    pub status_counts: BTreeMap<String, u64>,
    pub methods: Vec<MethodSnapshot>,
    /// 60-element QPS history (oldest -> newest, 1 bucket per second).
    pub qps_sparkline: Vec<u64>,
    /// 60-element P99 latency history in microseconds (oldest -> newest, 1 bucket per second).
    pub p99_sparkline_us: Vec<u64>,
    pub live_events: Vec<RpcEvent>,
    pub slow_events: Vec<RpcEvent>,
    pub error_events: Vec<RpcEvent>,
    pub large_events: Vec<RpcEvent>,
}

struct MethodState {
    service: String,
    method: String,
    rpc_type: RpcType,
    total_calls: u64,
    error_calls: u64,
    req_bytes: u64,
    resp_bytes: u64,
    req_messages: u64,
    resp_messages: u64,
    status_counts: BTreeMap<u32, u64>,
    histogram: Histogram<u64>,
}

impl MethodState {
    fn new(service: String, method: String, rpc_type: RpcType) -> Self {
        Self {
            service,
            method,
            rpc_type,
            total_calls: 0,
            error_calls: 0,
            req_bytes: 0,
            resp_bytes: 0,
            req_messages: 0,
            resp_messages: 0,
            status_counts: BTreeMap::new(),
            histogram: new_histogram(),
        }
    }

    fn record(&mut self, event: &RpcEvent) {
        self.total_calls += 1;
        if event.is_error() {
            self.error_calls += 1;
        }
        // Upgrade from Unary if streaming is observed later.
        if self.rpc_type == RpcType::Unary && event.rpc_type != RpcType::Unary {
            self.rpc_type = event.rpc_type;
        }
        self.req_bytes = self.req_bytes.saturating_add(event.req_bytes);
        self.resp_bytes = self.resp_bytes.saturating_add(event.resp_bytes);
        self.req_messages = self.req_messages.saturating_add(event.req_messages);
        self.resp_messages = self.resp_messages.saturating_add(event.resp_messages);
        *self.status_counts.entry(event.status_code).or_insert(0) += 1;
        let _ = self.histogram.record(event.latency_us.min(HIST_MAX_US));
    }
}

struct SecondBucket {
    epoch_sec: u64,
    count: u64,
    histogram: Histogram<u64>,
}

impl SecondBucket {
    fn empty() -> Self {
        Self {
            epoch_sec: 0,
            count: 0,
            histogram: new_histogram(),
        }
    }

    fn reset(&mut self, epoch_sec: u64) {
        self.epoch_sec = epoch_sec;
        self.count = 0;
        self.histogram.reset();
    }
}

fn new_histogram() -> Histogram<u64> {
    let mut h =
        Histogram::<u64>::new_with_bounds(1, HIST_MAX_US, 3).expect("valid histogram bounds");
    h.auto(true);
    h
}

/// Bounded-memory gRPC analytics engine.
pub struct AnalyticsEngine {
    config: AnalyticsConfig,
    first_event_us: Option<u64>,
    last_event_us: Option<u64>,
    total_calls: u64,
    error_calls: u64,
    total_req_bytes: u64,
    total_resp_bytes: u64,
    total_req_messages: u64,
    total_resp_messages: u64,
    dropped_events: u64,
    global_histogram: Histogram<u64>,
    status_counts: BTreeMap<u32, u64>,
    methods: HashMap<String, MethodState>,
    buckets: Vec<SecondBucket>,
    live_events: VecDeque<RpcEvent>,
    slow_events: VecDeque<RpcEvent>,
    error_events: VecDeque<RpcEvent>,
    large_events: VecDeque<RpcEvent>,
}

impl AnalyticsEngine {
    pub fn new(config: AnalyticsConfig) -> Self {
        let mut buckets = Vec::with_capacity(SPARKLINE_WINDOW_SECS);
        for _ in 0..SPARKLINE_WINDOW_SECS {
            buckets.push(SecondBucket::empty());
        }
        Self {
            config,
            first_event_us: None,
            last_event_us: None,
            total_calls: 0,
            error_calls: 0,
            total_req_bytes: 0,
            total_resp_bytes: 0,
            total_req_messages: 0,
            total_resp_messages: 0,
            dropped_events: 0,
            global_histogram: new_histogram(),
            status_counts: BTreeMap::new(),
            methods: HashMap::new(),
            buckets,
            live_events: VecDeque::new(),
            slow_events: VecDeque::new(),
            error_events: VecDeque::new(),
            large_events: VecDeque::new(),
        }
    }

    pub fn config(&self) -> &AnalyticsConfig {
        &self.config
    }

    pub fn record_dropped(&mut self, count: u64) {
        self.dropped_events = self.dropped_events.saturating_add(count);
    }

    pub fn record(&mut self, event: RpcEvent) {
        match self.first_event_us {
            None => self.first_event_us = Some(event.timestamp_us),
            Some(prev) if event.timestamp_us < prev => {
                self.first_event_us = Some(event.timestamp_us);
            }
            _ => {}
        }
        match self.last_event_us {
            None => self.last_event_us = Some(event.timestamp_us),
            Some(prev) if event.timestamp_us > prev => {
                self.last_event_us = Some(event.timestamp_us);
            }
            _ => {}
        }

        self.total_calls += 1;
        if event.is_error() {
            self.error_calls += 1;
        }
        self.total_req_bytes = self.total_req_bytes.saturating_add(event.req_bytes);
        self.total_resp_bytes = self.total_resp_bytes.saturating_add(event.resp_bytes);
        self.total_req_messages = self.total_req_messages.saturating_add(event.req_messages);
        self.total_resp_messages = self.total_resp_messages.saturating_add(event.resp_messages);
        *self.status_counts.entry(event.status_code).or_insert(0) += 1;
        let _ = self
            .global_histogram
            .record(event.latency_us.min(HIST_MAX_US));

        // Update 60-second rolling time-series bucket.
        let sec = event.timestamp_us / 1_000_000;
        let idx = (sec as usize) % SPARKLINE_WINDOW_SECS;
        let bucket = &mut self.buckets[idx];
        if bucket.epoch_sec != sec {
            bucket.reset(sec);
        }
        bucket.count += 1;
        let _ = bucket.histogram.record(event.latency_us.min(HIST_MAX_US));

        // Bounded per-method aggregation.
        let key = event.full_method();
        if self.methods.contains_key(&key) {
            if let Some(m) = self.methods.get_mut(&key) {
                m.record(&event);
            }
        } else if self.methods.len() < self.config.max_methods {
            let mut state =
                MethodState::new(event.service.clone(), event.method.clone(), event.rpc_type);
            state.record(&event);
            self.methods.insert(key, state);
        } else {
            let overflow = self
                .methods
                .entry("<other>/<overflow>".into())
                .or_insert_with(|| {
                    MethodState::new("<other>".into(), "<overflow>".into(), RpcType::Unary)
                });
            overflow.record(&event);
        }

        // Bounded ring buffers.
        if event.latency_us >= self.config.slow_threshold_us {
            push_bounded(
                &mut self.slow_events,
                event.clone(),
                self.config.max_slow_events,
            );
        }
        if event.is_error() {
            push_bounded(
                &mut self.error_events,
                event.clone(),
                self.config.max_error_events,
            );
        }
        if event.total_bytes() >= self.config.large_payload_bytes {
            push_bounded(
                &mut self.large_events,
                event.clone(),
                self.config.max_large_events,
            );
        }
        push_bounded(&mut self.live_events, event, self.config.max_live_events);
    }

    pub fn reset(&mut self) {
        self.first_event_us = None;
        self.last_event_us = None;
        self.total_calls = 0;
        self.error_calls = 0;
        self.total_req_bytes = 0;
        self.total_resp_bytes = 0;
        self.total_req_messages = 0;
        self.total_resp_messages = 0;
        self.dropped_events = 0;
        self.global_histogram.reset();
        self.status_counts.clear();
        self.methods.clear();
        for b in &mut self.buckets {
            b.reset(0);
        }
        self.live_events.clear();
        self.slow_events.clear();
        self.error_events.clear();
        self.large_events.clear();
    }

    pub fn snapshot(&self, now_us: u64) -> AnalyticsSnapshot {
        let effective_end_us = match self.last_event_us {
            Some(last) if now_us == 0 => last,
            Some(last) => now_us.max(last),
            None => now_us,
        };

        let uptime_secs = match self.first_event_us {
            Some(first) if effective_end_us > first => {
                (effective_end_us - first) as f64 / 1_000_000.0
            }
            Some(_) => 0.001,
            None => 0.0,
        };

        let overall_qps = if uptime_secs > 0.0 {
            self.total_calls as f64 / uptime_secs
        } else {
            0.0
        };

        let error_rate_pct = if self.total_calls > 0 {
            (self.error_calls as f64 / self.total_calls as f64) * 100.0
        } else {
            0.0
        };

        let end_sec = effective_end_us / 1_000_000;
        let start_sec = end_sec.saturating_sub((SPARKLINE_WINDOW_SECS as u64) - 1);
        let mut qps_sparkline = Vec::with_capacity(SPARKLINE_WINDOW_SECS);
        let mut p99_sparkline_us = Vec::with_capacity(SPARKLINE_WINDOW_SECS);
        let mut last_5s_count: u64 = 0;

        for s in start_sec..=end_sec {
            let bucket = &self.buckets[(s as usize) % SPARKLINE_WINDOW_SECS];
            if bucket.epoch_sec == s && s > 0 {
                qps_sparkline.push(bucket.count);
                let p99 = if bucket.histogram.is_empty() {
                    0
                } else {
                    bucket.histogram.value_at_quantile(0.99)
                };
                p99_sparkline_us.push(p99);
                if end_sec.saturating_sub(s) < 5 {
                    last_5s_count += bucket.count;
                }
            } else {
                qps_sparkline.push(0);
                p99_sparkline_us.push(0);
            }
        }
        // Pad to exact 60 points when end_sec < 59 (e.g., synthetic unit-test timestamps).
        while qps_sparkline.len() < SPARKLINE_WINDOW_SECS {
            qps_sparkline.insert(0, 0);
            p99_sparkline_us.insert(0, 0);
        }

        let recent_qps = last_5s_count as f64 / 5.0;

        let mut methods: Vec<MethodSnapshot> = self
            .methods
            .values()
            .map(|m| {
                let err_pct = if m.total_calls > 0 {
                    (m.error_calls as f64 / m.total_calls as f64) * 100.0
                } else {
                    0.0
                };
                let mqps = if uptime_secs > 0.0 {
                    m.total_calls as f64 / uptime_secs
                } else {
                    0.0
                };
                MethodSnapshot {
                    service: m.service.clone(),
                    method: m.method.clone(),
                    full_method: format!("{}/{}", m.service, m.method),
                    rpc_type: m.rpc_type,
                    total_calls: m.total_calls,
                    error_calls: m.error_calls,
                    error_rate_pct: err_pct,
                    qps: mqps,
                    req_bytes: m.req_bytes,
                    resp_bytes: m.resp_bytes,
                    req_messages: m.req_messages,
                    resp_messages: m.resp_messages,
                    latency: LatencySummary::from_histogram(&m.histogram),
                    status_counts: status_map_to_named(&m.status_counts),
                }
            })
            .collect();
        methods.sort_by(|a, b| {
            b.total_calls
                .cmp(&a.total_calls)
                .then_with(|| a.full_method.cmp(&b.full_method))
        });

        AnalyticsSnapshot {
            generated_at_us: effective_end_us,
            uptime_secs,
            total_calls: self.total_calls,
            error_calls: self.error_calls,
            error_rate_pct,
            overall_qps,
            recent_qps,
            total_req_bytes: self.total_req_bytes,
            total_resp_bytes: self.total_resp_bytes,
            total_req_messages: self.total_req_messages,
            total_resp_messages: self.total_resp_messages,
            dropped_events: self.dropped_events,
            slow_threshold_us: self.config.slow_threshold_us,
            large_payload_bytes: self.config.large_payload_bytes,
            latency: LatencySummary::from_histogram(&self.global_histogram),
            status_counts: status_map_to_named(&self.status_counts),
            methods,
            qps_sparkline,
            p99_sparkline_us,
            live_events: self.live_events.iter().cloned().collect(),
            slow_events: self.slow_events.iter().cloned().collect(),
            error_events: self.error_events.iter().cloned().collect(),
            large_events: self.large_events.iter().cloned().collect(),
        }
    }
}

fn push_bounded<T>(deque: &mut VecDeque<T>, item: T, max_len: usize) {
    if max_len == 0 {
        return;
    }
    while deque.len() >= max_len {
        deque.pop_front();
    }
    deque.push_back(item);
}

fn status_map_to_named(raw: &BTreeMap<u32, u64>) -> BTreeMap<String, u64> {
    raw.iter()
        .map(|(&code, &count)| {
            let status = GrpcStatus::from_code(code);
            (format!("{} ({code})", status.as_str()), count)
        })
        .collect()
}
