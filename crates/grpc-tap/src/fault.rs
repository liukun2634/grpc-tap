use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use grpc_codec::GrpcStatus;

/// Configuration for optional L7 gRPC fault injection.
#[derive(Debug, Clone, Default)]
pub struct FaultConfig {
    pub latency_ms: u64,
    pub jitter_ms: u64,
    pub status: Option<(GrpcStatus, f64)>,
    pub method_prefix: Option<String>,
}

impl FaultConfig {
    pub fn is_enabled(&self) -> bool {
        self.latency_ms > 0 || self.jitter_ms > 0 || self.status.is_some()
    }

    /// Parses `--inject-status <CODE_OR_NAME>:<RATE>` (e.g. `UNAVAILABLE:0.1` or `14:0.25`).
    pub fn parse_status_spec(spec: &str) -> Result<(GrpcStatus, f64), String> {
        let (code_str, rate_str) = spec
            .split_once(':')
            .ok_or_else(|| format!("invalid --inject-status '{spec}', expected <status>:<rate>"))?;
        let status = GrpcStatus::parse_header(code_str)
            .ok_or_else(|| format!("unknown gRPC status '{code_str}'"))?;
        let rate: f64 = rate_str
            .parse()
            .map_err(|_| format!("invalid fault rate '{rate_str}', expected 0.0..=1.0"))?;
        if !(0.0..=1.0).contains(&rate) {
            return Err(format!("fault rate {rate} out of range 0.0..=1.0"));
        }
        Ok((status, rate))
    }
}

/// Evaluated fault action for a single incoming RPC.
#[derive(Debug, Clone, Default)]
pub struct FaultDecision {
    pub delay: Duration,
    pub abort_status: Option<GrpcStatus>,
    pub label: Option<String>,
}

/// Lock-free L7 fault injector with zero overhead when disabled.
pub struct FaultInjector {
    config: FaultConfig,
    rng_state: AtomicU64,
}

impl FaultInjector {
    pub fn new(config: FaultConfig) -> Self {
        let seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x9e37_79b9_7f4a_7c15)
            | 1;
        Self {
            config,
            rng_state: AtomicU64::new(seed),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.config.is_enabled()
    }

    /// Evaluates whether a fault should apply to the given RPC path (e.g. `/svc/Method`).
    pub fn evaluate(&self, path: &str) -> FaultDecision {
        if !self.config.is_enabled() {
            return FaultDecision::default();
        }

        if let Some(ref prefix) = self.config.method_prefix {
            let trimmed_path = path.trim_start_matches('/');
            let trimmed_prefix = prefix.trim_start_matches('/');
            if !trimmed_path.starts_with(trimmed_prefix) {
                return FaultDecision::default();
            }
        }

        let mut delay_ms = self.config.latency_ms;
        if self.config.jitter_ms > 0 {
            let jitter = self.next_u64() % (self.config.jitter_ms.saturating_add(1));
            delay_ms = delay_ms.saturating_add(jitter);
        }

        let mut abort_status = None;
        if let Some((status, rate)) = self.config.status
            && (rate >= 1.0 || self.next_f64() < rate)
        {
            abort_status = Some(status);
        }

        let label = match (delay_ms > 0, abort_status) {
            (false, None) => None,
            (true, None) => Some(format!("delay:{delay_ms}ms")),
            (false, Some(st)) => Some(format!("status:{}", st.as_str())),
            (true, Some(st)) => Some(format!("delay:{delay_ms}ms+status:{}", st.as_str())),
        };

        FaultDecision {
            delay: Duration::from_millis(delay_ms),
            abort_status,
            label,
        }
    }

    fn next_u64(&self) -> u64 {
        loop {
            let cur = self.rng_state.load(Ordering::Relaxed);
            let mut x = cur;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            let next = x.wrapping_mul(0x2545_f491_4f6c_dd1d);
            if self
                .rng_state
                .compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                return next;
            }
        }
    }

    fn next_f64(&self) -> f64 {
        (self.next_u64() >> 11) as f64 / ((1u64 << 53) as f64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_status_spec_and_filters_by_prefix() {
        let (st, rate) = FaultConfig::parse_status_spec("UNAVAILABLE:1.0").unwrap();
        assert_eq!(st, GrpcStatus::Unavailable);
        assert!((rate - 1.0).abs() < f64::EPSILON);

        let injector = FaultInjector::new(FaultConfig {
            latency_ms: 25,
            jitter_ms: 0,
            status: Some((GrpcStatus::Unavailable, 1.0)),
            method_prefix: Some("demo.orders.OrderService/".into()),
        });

        let miss = injector.evaluate("/demo.greeter.Greeter/SayHello");
        assert!(miss.abort_status.is_none());
        assert_eq!(miss.delay, Duration::ZERO);

        let hit = injector.evaluate("/demo.orders.OrderService/CreateOrder");
        assert_eq!(hit.abort_status, Some(GrpcStatus::Unavailable));
        assert_eq!(hit.delay, Duration::from_millis(25));
        assert!(hit.label.is_some());
    }
}
