use grpc_analytics::RpcEvent;
use serde_json::Value;

pub const REDACTED_PLACEHOLDER: &str = "[REDACTED]";

const SENSITIVE_KEY_TOKENS: [&str; 10] = [
    "authorization",
    "cookie",
    "api-key",
    "api_key",
    "apikey",
    "token",
    "password",
    "passwd",
    "secret",
    "credential",
];

/// Returns true if a metadata key or JSON field name looks sensitive.
pub fn is_sensitive_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    SENSITIVE_KEY_TOKENS.iter().any(|tok| lower.contains(tok))
}

/// Redacts sensitive headers/trailers, JSON payload fields, and strips raw base64 capture
/// so secrets are never written to TUI memory, JSONL recordings, or reports.
pub fn redact_event(event: &mut RpcEvent) {
    redact_headers(&mut event.req_headers);
    redact_headers(&mut event.resp_headers);
    redact_headers(&mut event.resp_trailers);

    if let Some(ref mut v) = event.req_json {
        redact_json_value(v);
    }
    if let Some(ref mut v) = event.resp_json {
        redact_json_value(v);
    }
    // Strip raw wire bytes when redacting so secrets cannot be recovered from req_b64.
    event.req_b64 = None;
}

pub fn redact_headers(headers: &mut [(String, String)]) {
    for (k, v) in headers.iter_mut() {
        if is_sensitive_key(k) {
            *v = REDACTED_PLACEHOLDER.to_owned();
        }
    }
}

pub fn redact_json_value(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                if is_sensitive_key(k) {
                    *v = Value::String(REDACTED_PLACEHOLDER.to_owned());
                } else {
                    redact_json_value(v);
                }
            }
        }
        Value::Array(items) => {
            for item in items.iter_mut() {
                redact_json_value(item);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use grpc_codec::RpcType;
    use serde_json::json;

    #[test]
    fn redacts_sensitive_headers_and_nested_json_fields() {
        let mut ev = RpcEvent {
            timestamp_us: 1,
            rpc_id: 1,
            service: "auth.AuthService".into(),
            method: "Login".into(),
            rpc_type: RpcType::Unary,
            status_code: 0,
            status_message: String::new(),
            latency_us: 100,
            req_bytes: 10,
            resp_bytes: 10,
            req_messages: 1,
            resp_messages: 1,
            req_json: Some(json!({
                "username": "alice",
                "password": "super-secret-password",
                "nested": {
                    "access_token": "tok_12345",
                    "role": "admin"
                }
            })),
            resp_json: Some(json!({
                "client_secret": "sec_999",
                "ok": true
            })),
            req_b64: Some("c2VjcmV0".into()),
            req_encoding: "identity".into(),
            resp_encoding: "identity".into(),
            req_headers: vec![
                ("authorization".into(), "Bearer eyJ...".into()),
                ("x-api-key".into(), "sk-live-123".into()),
                ("x-request-id".into(), "req-42".into()),
            ],
            resp_headers: vec![("set-cookie".into(), "sid=abc".into())],
            resp_trailers: vec![("grpc-status".into(), "0".into())],
            decode_mode: "schema".into(),
            injected_fault: None,
        };

        redact_event(&mut ev);

        assert!(ev.req_b64.is_none());
        assert_eq!(ev.req_headers[0].1, REDACTED_PLACEHOLDER);
        assert_eq!(ev.req_headers[1].1, REDACTED_PLACEHOLDER);
        assert_eq!(ev.req_headers[2].1, "req-42");
        assert_eq!(ev.resp_headers[0].1, REDACTED_PLACEHOLDER);
        assert_eq!(
            ev.req_json,
            Some(json!({
                "username": "alice",
                "password": "[REDACTED]",
                "nested": {
                    "access_token": "[REDACTED]",
                    "role": "admin"
                }
            }))
        );
        assert_eq!(
            ev.resp_json,
            Some(json!({
                "client_secret": "[REDACTED]",
                "ok": true
            }))
        );
    }
}
