use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use grpc_analytics::RpcEvent;
use grpc_codec::{
    DEFAULT_MAX_FRAME_SIZE, GrpcEncoding, GrpcFrameDecoder, GrpcStatus, ProtoRegistry, RpcType,
    encode_grpc_frame,
};
use grpc_tap::analyze::{AnalyzeFormat, analyze_file, render_analysis};
use grpc_tap::bench::run_benchmark;
use grpc_tap::client::{GrpcBoxBody, GrpcClient, UpstreamTarget};
use grpc_tap::demo::{
    ChannelBody, ChatMessage, CreateOrderRequest, GreetingSummary, HelloReply, HelloRequest,
    demo_file_descriptor_set, start_demo_server,
};
use grpc_tap::fault::FaultConfig;
use grpc_tap::proxy::{ProxyConfig, start_proxy};
use grpc_tap::recorder::JsonlRecorder;
use grpc_tap::reflection::fetch_reflection_descriptors;
use grpc_tap::replay::run_replay;
use http::Request;
use http_body::Frame;
use http_body_util::{BodyExt, Full};
use prost::Message;
use serde_json::json;
use tokio::sync::mpsc;

async fn recv_event(rx: &mut mpsc::Receiver<RpcEvent>) -> RpcEvent {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("timed out waiting for telemetry event")
        .expect("telemetry channel closed")
}

#[tokio::test]
async fn proxy_handles_unary_streaming_bidi_and_gzip_with_schema_decoding() {
    let demo = start_demo_server(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap();
    let upstream_url = format!("http://{}", demo.addr);

    let mut reg = ProtoRegistry::new();
    reg.add_file_descriptor_set(demo_file_descriptor_set())
        .unwrap();
    let registry = Arc::new(RwLock::new(reg));

    let (tx, mut rx) = mpsc::channel(64);
    let proxy = start_proxy(
        ProxyConfig {
            listen_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            upstream: UpstreamTarget::parse(&upstream_url).unwrap(),
            upstream_tls: grpc_tap::tls::UpstreamTlsConfig::default(),
            listener_tls: None,
            fault: FaultConfig::default(),
            upstream_pool_size: 2,
            capture_payloads: true,
            redact: false,
        },
        registry,
        tx,
    )
    .await
    .unwrap();

    let client = GrpcClient::new(
        UpstreamTarget::parse(&format!("http://{}", proxy.listen_addr)).unwrap(),
        2,
    )
    .unwrap();

    // 1. Unary RPC
    {
        let payload = HelloRequest {
            name: "Rustacean".into(),
            count: 3,
        }
        .encode_to_vec();
        let frame = encode_grpc_frame(&payload, false).unwrap();
        let req = Request::builder()
            .method("POST")
            .uri(
                client
                    .target()
                    .build_request_uri("/demo.greeter.Greeter/SayHello")
                    .unwrap(),
            )
            .version(http::Version::HTTP_2)
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(GrpcBoxBody::new(
                Full::new(frame).map_err(|never| match never {}),
            ))
            .unwrap();
        let resp = client.send_request(req).await.unwrap();
        let collected = resp.into_body().collect().await.unwrap();
        assert_eq!(
            collected
                .trailers()
                .and_then(|t| t.get("grpc-status"))
                .and_then(|v| v.to_str().ok()),
            Some("0")
        );
        let mut dec = GrpcFrameDecoder::default();
        dec.push(&collected.to_bytes());
        let gf = dec.next_frame().unwrap().unwrap();
        let reply = HelloReply::decode(gf.payload).unwrap();
        assert_eq!(reply.message, "Hello, Rustacean!");

        let ev = recv_event(&mut rx).await;
        assert_eq!(ev.full_method(), "demo.greeter.Greeter/SayHello");
        assert_eq!(ev.rpc_type, RpcType::Unary);
        assert_eq!(ev.status_code, 0);
        assert_eq!(ev.decode_mode, "schema");
        assert_eq!(ev.req_json, Some(json!({"name": "Rustacean", "count": 3})));
        assert_eq!(
            ev.resp_json,
            Some(json!({"message": "Hello, Rustacean!", "seq": 3}))
        );
    }

    // 2. Server Streaming RPC
    {
        let payload = HelloRequest {
            name: "StreamUser".into(),
            count: 4,
        }
        .encode_to_vec();
        let frame = encode_grpc_frame(&payload, false).unwrap();
        let req = Request::builder()
            .method("POST")
            .uri(
                client
                    .target()
                    .build_request_uri("/demo.greeter.Greeter/SayHelloStream")
                    .unwrap(),
            )
            .version(http::Version::HTTP_2)
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(GrpcBoxBody::new(
                Full::new(frame).map_err(|never| match never {}),
            ))
            .unwrap();
        let resp = client.send_request(req).await.unwrap();
        let collected = resp.into_body().collect().await.unwrap();
        let mut dec = GrpcFrameDecoder::default();
        dec.push(&collected.to_bytes());
        let frames = dec.drain_frames().unwrap();
        assert_eq!(frames.len(), 4);

        let ev = recv_event(&mut rx).await;
        assert_eq!(ev.rpc_type, RpcType::ServerStreaming);
        assert_eq!(ev.req_messages, 1);
        assert_eq!(ev.resp_messages, 4);
        assert_eq!(ev.status_code, 0);
    }

    // 3. Client Streaming RPC
    {
        let (req_tx, req_rx) = mpsc::channel(8);
        for name in ["Alpha", "Beta", "Gamma"] {
            let p = HelloRequest {
                name: name.into(),
                count: 1,
            }
            .encode_to_vec();
            req_tx
                .send(Frame::data(encode_grpc_frame(&p, false).unwrap()))
                .await
                .unwrap();
        }
        drop(req_tx);

        let req = Request::builder()
            .method("POST")
            .uri(
                client
                    .target()
                    .build_request_uri("/demo.greeter.Greeter/RecordGreetings")
                    .unwrap(),
            )
            .version(http::Version::HTTP_2)
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(ChannelBody::into_boxed(req_rx))
            .unwrap();
        let resp = client.send_request(req).await.unwrap();
        let collected = resp.into_body().collect().await.unwrap();
        let mut dec = GrpcFrameDecoder::default();
        dec.push(&collected.to_bytes());
        let summary = GreetingSummary::decode(dec.next_frame().unwrap().unwrap().payload).unwrap();
        assert_eq!(summary.total_greetings, 3);
        assert_eq!(summary.combined_names, "Alpha, Beta, Gamma");

        let ev = recv_event(&mut rx).await;
        assert_eq!(ev.rpc_type, RpcType::ClientStreaming);
        assert_eq!(ev.req_messages, 3);
        assert_eq!(ev.resp_messages, 1);
        assert_eq!(ev.status_code, 0);
    }

    // 4. Bidirectional Streaming RPC (verifies full-duplex live forwarding!)
    {
        let (req_tx, req_rx) = mpsc::channel(8);
        let req = Request::builder()
            .method("POST")
            .uri(
                client
                    .target()
                    .build_request_uri("/demo.greeter.Greeter/Chat")
                    .unwrap(),
            )
            .version(http::Version::HTTP_2)
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(ChannelBody::into_boxed(req_rx))
            .unwrap();

        let resp = client.send_request(req).await.unwrap();
        let mut body = resp.into_body();
        let mut dec = GrpcFrameDecoder::default();

        // Send message 1 BEFORE closing request stream, and expect echo 1 immediately!
        let m1 = ChatMessage {
            sender: "alice".into(),
            text: "ping-1".into(),
            seq: 1,
        }
        .encode_to_vec();
        req_tx
            .send(Frame::data(encode_grpc_frame(&m1, false).unwrap()))
            .await
            .unwrap();

        let first_echo = loop {
            let f = body.frame().await.unwrap().unwrap();
            if let Some(d) = f.data_ref() {
                dec.push(d);
                if let Some(gf) = dec.next_frame().unwrap() {
                    break ChatMessage::decode(gf.payload).unwrap();
                }
            }
        };
        assert_eq!(first_echo.text, "[alice] ping-1");

        // Send message 2 and close request stream.
        let m2 = ChatMessage {
            sender: "bob".into(),
            text: "ping-2".into(),
            seq: 2,
        }
        .encode_to_vec();
        req_tx
            .send(Frame::data(encode_grpc_frame(&m2, false).unwrap()))
            .await
            .unwrap();
        drop(req_tx);

        let mut second_echo = None;
        let mut got_ok_trailer = false;
        while let Some(next) = body.frame().await {
            let f = next.unwrap();
            if let Some(d) = f.data_ref() {
                dec.push(d);
                if let Some(gf) = dec.next_frame().unwrap() {
                    second_echo = Some(ChatMessage::decode(gf.payload).unwrap());
                }
            }
            if let Some(tr) = f.trailers_ref()
                && tr.get("grpc-status").and_then(|v| v.to_str().ok()) == Some("0")
            {
                got_ok_trailer = true;
            }
        }
        assert_eq!(second_echo.unwrap().text, "[bob] ping-2");
        assert!(got_ok_trailer);

        let ev = recv_event(&mut rx).await;
        assert_eq!(ev.rpc_type, RpcType::BidiStreaming);
        assert_eq!(ev.req_messages, 2);
        assert_eq!(ev.resp_messages, 2);
        assert_eq!(ev.status_code, 0);
    }

    // 5. Gzip-compressed request and response frames
    {
        let payload = HelloRequest {
            name: "GzipUser".into(),
            count: 9,
        }
        .encode_to_vec();
        let frame = encode_grpc_frame(&payload, true).unwrap();
        let req = Request::builder()
            .method("POST")
            .uri(
                client
                    .target()
                    .build_request_uri("/demo.greeter.Greeter/SayHello")
                    .unwrap(),
            )
            .version(http::Version::HTTP_2)
            .header("content-type", "application/grpc")
            .header("grpc-encoding", "gzip")
            .header("x-demo-gzip", "1")
            .header("te", "trailers")
            .body(GrpcBoxBody::new(
                Full::new(frame).map_err(|never| match never {}),
            ))
            .unwrap();
        let resp = client.send_request(req).await.unwrap();
        assert_eq!(
            resp.headers()
                .get("grpc-encoding")
                .and_then(|v| v.to_str().ok()),
            Some("gzip")
        );
        let collected = resp.into_body().collect().await.unwrap();
        let mut dec = GrpcFrameDecoder::default();
        dec.push(&collected.to_bytes());
        let gf = dec.next_frame().unwrap().unwrap();
        assert!(gf.compressed);
        let plain = gf
            .decompressed_payload(&GrpcEncoding::Gzip, DEFAULT_MAX_FRAME_SIZE)
            .unwrap();
        let reply = HelloReply::decode(plain).unwrap();
        assert_eq!(reply.message, "Hello, GzipUser!");

        let ev = recv_event(&mut rx).await;
        assert_eq!(ev.req_encoding, "gzip");
        assert_eq!(ev.resp_encoding, "gzip");
        assert_eq!(ev.req_json, Some(json!({"name": "GzipUser", "count": 9})));
        assert_eq!(
            ev.resp_json,
            Some(json!({"message": "Hello, GzipUser!", "seq": 9}))
        );
    }

    proxy.shutdown();
    demo.shutdown();
}

#[tokio::test]
async fn schemaless_fallback_and_reflection_discovery_work() {
    let demo = start_demo_server(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap();
    let upstream_url = format!("http://{}", demo.addr);

    // Start proxy with EMPTY ProtoRegistry (zero-schema mode!)
    let registry = Arc::new(RwLock::new(ProtoRegistry::new()));
    let (tx, mut rx) = mpsc::channel(16);
    let proxy = start_proxy(
        ProxyConfig {
            listen_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            upstream: UpstreamTarget::parse(&upstream_url).unwrap(),
            upstream_tls: grpc_tap::tls::UpstreamTlsConfig::default(),
            listener_tls: None,
            fault: FaultConfig::default(),
            upstream_pool_size: 1,
            capture_payloads: true,
            redact: false,
        },
        Arc::clone(&registry),
        tx,
    )
    .await
    .unwrap();

    let client = GrpcClient::new(
        UpstreamTarget::parse(&format!("http://{}", proxy.listen_addr)).unwrap(),
        1,
    )
    .unwrap();

    let payload = HelloRequest {
        name: "NoSchema".into(),
        count: 5,
    }
    .encode_to_vec();
    let frame = encode_grpc_frame(&payload, false).unwrap();
    let req = Request::builder()
        .method("POST")
        .uri(
            client
                .target()
                .build_request_uri("/demo.greeter.Greeter/SayHello")
                .unwrap(),
        )
        .version(http::Version::HTTP_2)
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(GrpcBoxBody::new(
            Full::new(frame).map_err(|never| match never {}),
        ))
        .unwrap();
    let resp = client.send_request(req).await.unwrap();
    let _ = resp.into_body().collect().await.unwrap();

    let ev = recv_event(&mut rx).await;
    assert_eq!(ev.decode_mode, "schemaless");
    assert_eq!(
        ev.req_json,
        Some(json!({"field_1": "NoSchema", "field_2": 5}))
    );
    assert_eq!(
        ev.resp_json,
        Some(json!({"field_1": "Hello, NoSchema!", "field_2": 5}))
    );

    // Now discover descriptors dynamically via gRPC Server Reflection!
    let direct_client = GrpcClient::new(UpstreamTarget::parse(&upstream_url).unwrap(), 1).unwrap();
    let mut reflected_reg = ProtoRegistry::new();
    let added = fetch_reflection_descriptors(&direct_client, &mut reflected_reg)
        .await
        .unwrap();
    assert_eq!(added, 2);
    assert!(
        reflected_reg
            .resolve_method("demo.greeter.Greeter", "SayHello")
            .is_some()
    );
    assert!(
        reflected_reg
            .resolve_method("demo.orders.OrderService", "CreateOrder")
            .is_some()
    );

    proxy.shutdown();
    demo.shutdown();
}

#[tokio::test]
async fn fault_injection_and_record_replay_analyze_pipeline() {
    let demo = start_demo_server(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap();
    let upstream_url = format!("http://{}", demo.addr);

    let mut reg = ProtoRegistry::new();
    reg.add_file_descriptor_set(demo_file_descriptor_set())
        .unwrap();
    let registry = Arc::new(RwLock::new(reg));

    // Proxy with fault injection scoped ONLY to OrderService
    let (tx, mut rx) = mpsc::channel(32);
    let proxy = start_proxy(
        ProxyConfig {
            listen_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            upstream: UpstreamTarget::parse(&upstream_url).unwrap(),
            upstream_tls: grpc_tap::tls::UpstreamTlsConfig::default(),
            listener_tls: None,
            fault: FaultConfig {
                latency_ms: 20,
                jitter_ms: 0,
                status: Some((GrpcStatus::Unavailable, 1.0)),
                method_prefix: Some("demo.orders.OrderService/".into()),
            },
            upstream_pool_size: 1,
            capture_payloads: true,
            redact: false,
        },
        registry,
        tx,
    )
    .await
    .unwrap();

    let client = GrpcClient::new(
        UpstreamTarget::parse(&format!("http://{}", proxy.listen_addr)).unwrap(),
        1,
    )
    .unwrap();

    // Non-matching method succeeds with OK
    let ok_frame = encode_grpc_frame(
        &HelloRequest {
            name: "ReplayMe".into(),
            count: 2,
        }
        .encode_to_vec(),
        false,
    )
    .unwrap();
    let ok_req = Request::builder()
        .method("POST")
        .uri(
            client
                .target()
                .build_request_uri("/demo.greeter.Greeter/SayHello")
                .unwrap(),
        )
        .version(http::Version::HTTP_2)
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(GrpcBoxBody::new(
            Full::new(ok_frame).map_err(|never| match never {}),
        ))
        .unwrap();
    let ok_resp = client.send_request(ok_req).await.unwrap();
    let _ = ok_resp.into_body().collect().await.unwrap();
    let ev_ok = recv_event(&mut rx).await;
    assert_eq!(ev_ok.status_code, 0);
    assert!(ev_ok.injected_fault.is_none());

    // Matching method gets injected UNAVAILABLE fault after >= 20ms
    let order_frame = encode_grpc_frame(
        &CreateOrderRequest {
            order_id: "o-1".into(),
            item: "laptop".into(),
            quantity: 1,
            amount_cents: 99900,
        }
        .encode_to_vec(),
        false,
    )
    .unwrap();
    let fault_req = Request::builder()
        .method("POST")
        .uri(
            client
                .target()
                .build_request_uri("/demo.orders.OrderService/CreateOrder")
                .unwrap(),
        )
        .version(http::Version::HTTP_2)
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(GrpcBoxBody::new(
            Full::new(order_frame).map_err(|never| match never {}),
        ))
        .unwrap();
    let fault_resp = client.send_request(fault_req).await.unwrap();
    assert_eq!(
        fault_resp
            .headers()
            .get("grpc-status")
            .and_then(|v| v.to_str().ok()),
        Some("14")
    );
    let _ = fault_resp.into_body().collect().await.unwrap();
    let ev_fault = recv_event(&mut rx).await;
    assert_eq!(ev_fault.status_code, 14);
    assert!(ev_fault.latency_us >= 15_000);
    assert!(ev_fault.injected_fault.is_some());

    // Record events to temp JSONL, replay against demo server, and analyze offline!
    let tmp_path = std::env::temp_dir().join(format!("grpc-tap-e2e-{}.jsonl", std::process::id()));
    {
        let mut rec = JsonlRecorder::create(&tmp_path).unwrap();
        rec.write_event(&ev_ok).unwrap();
        rec.write_event(&ev_fault).unwrap();
        rec.flush().unwrap();
    }

    let replay_summary = run_replay(&tmp_path, &upstream_url, 0.0, 2).await.unwrap();
    assert_eq!(replay_summary.total_records, 2);
    assert_eq!(replay_summary.replayed, 1); // ev_ok has req_b64, ev_fault was aborted pre-body
    assert_eq!(replay_summary.status_matches, 1);
    assert_eq!(replay_summary.transport_errors, 0);

    let snap = analyze_file(&tmp_path, 15, 64).unwrap();
    assert_eq!(snap.total_calls, 2);
    assert_eq!(snap.error_calls, 1);
    let md = render_analysis(&snap, AnalyzeFormat::Markdown).unwrap();
    assert!(md.contains("demo.greeter.Greeter/SayHello"));
    let json_out = render_analysis(&snap, AnalyzeFormat::Json).unwrap();
    assert!(json_out.contains("UNAVAILABLE (14)"));

    let _ = std::fs::remove_file(&tmp_path);
    proxy.shutdown();
    demo.shutdown();
}

#[tokio::test]
async fn bench_demo_runs_cleanly_with_zero_errors() {
    let comp = run_benchmark(None, None, 4, 200, true).await.unwrap();
    assert_eq!(comp.direct.errors, 0);
    assert!(comp.direct.rps > 0.0);
    let proxy = comp.proxy.expect("demo bench includes proxy run");
    assert_eq!(proxy.errors, 0);
    assert!(proxy.rps > 0.0);
}

#[tokio::test]
async fn tls_and_mtls_upstream_and_listener_over_h2() {
    use grpc_tap::demo::start_demo_server_with_tls;
    use grpc_tap::tls::{ListenerTlsConfig, UpstreamTlsConfig};

    let tmp = std::env::temp_dir().join(format!("grpc-tap-tls-{}", std::process::id()));
    std::fs::create_dir_all(&tmp).unwrap();

    // Generate ephemeral CA + server cert + client cert with rcgen.
    let mut ca_params = rcgen::CertificateParams::new(vec![]).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();

    let server_params =
        rcgen::CertificateParams::new(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    let server_key = rcgen::KeyPair::generate().unwrap();
    let server_cert = server_params
        .signed_by(&server_key, &ca_cert, &ca_key)
        .unwrap();

    let client_params = rcgen::CertificateParams::new(vec!["client.local".into()]).unwrap();
    let client_key = rcgen::KeyPair::generate().unwrap();
    let client_cert = client_params
        .signed_by(&client_key, &ca_cert, &ca_key)
        .unwrap();

    let ca_path = tmp.join("ca.pem");
    let srv_cert_path = tmp.join("server.pem");
    let srv_key_path = tmp.join("server.key");
    let cli_cert_path = tmp.join("client.pem");
    let cli_key_path = tmp.join("client.key");

    std::fs::write(&ca_path, ca_cert.pem()).unwrap();
    std::fs::write(&srv_cert_path, server_cert.pem()).unwrap();
    std::fs::write(&srv_key_path, server_key.serialize_pem()).unwrap();
    std::fs::write(&cli_cert_path, client_cert.pem()).unwrap();
    std::fs::write(&cli_key_path, client_key.serialize_pem()).unwrap();

    // Start TLS demo upstream
    let demo = start_demo_server_with_tls(
        SocketAddr::from(([127, 0, 0, 1], 0)),
        Some(ListenerTlsConfig {
            cert_path: srv_cert_path.clone(),
            key_path: srv_key_path.clone(),
            client_ca_path: None,
        }),
    )
    .await
    .unwrap();
    let upstream_https = format!("https://127.0.0.1:{}", demo.addr.port());

    let mut reg = ProtoRegistry::new();
    reg.add_file_descriptor_set(demo_file_descriptor_set())
        .unwrap();
    let registry = Arc::new(RwLock::new(reg));

    // Start mTLS proxy listener forwarding to HTTPS upstream with custom CA + SNI
    let (tx, mut rx) = mpsc::channel(16);
    let proxy = start_proxy(
        ProxyConfig {
            listen_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            upstream: UpstreamTarget::parse(&upstream_https).unwrap(),
            upstream_tls: UpstreamTlsConfig {
                ca_cert_path: Some(ca_path.clone()),
                insecure: false,
                sni_override: Some("localhost".into()),
                client_cert_path: None,
                client_key_path: None,
            },
            listener_tls: Some(ListenerTlsConfig {
                cert_path: srv_cert_path.clone(),
                key_path: srv_key_path.clone(),
                client_ca_path: Some(ca_path.clone()),
            }),
            fault: FaultConfig::default(),
            upstream_pool_size: 1,
            capture_payloads: true,
            redact: false,
        },
        registry,
        tx,
    )
    .await
    .unwrap();

    let proxy_https = format!("https://127.0.0.1:{}", proxy.listen_addr.port());

    // Client WITHOUT client cert must be rejected by mTLS listener
    let unauth_client = GrpcClient::with_tls(
        UpstreamTarget::parse(&proxy_https).unwrap(),
        1,
        UpstreamTlsConfig {
            ca_cert_path: Some(ca_path.clone()),
            sni_override: Some("localhost".into()),
            ..Default::default()
        },
    )
    .unwrap();
    let frame = encode_grpc_frame(
        &HelloRequest {
            name: "mTLS".into(),
            count: 1,
        }
        .encode_to_vec(),
        false,
    )
    .unwrap();
    let unauth_req = Request::builder()
        .method("POST")
        .uri(
            unauth_client
                .target()
                .build_request_uri("/demo.greeter.Greeter/SayHello")
                .unwrap(),
        )
        .version(http::Version::HTTP_2)
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(GrpcBoxBody::new(
            Full::new(frame.clone()).map_err(|never| match never {}),
        ))
        .unwrap();
    assert!(unauth_client.send_request(unauth_req).await.is_err());

    // Client WITH valid mTLS client cert succeeds end-to-end!
    let mtls_client = GrpcClient::with_tls(
        UpstreamTarget::parse(&proxy_https).unwrap(),
        1,
        UpstreamTlsConfig {
            ca_cert_path: Some(ca_path.clone()),
            sni_override: Some("localhost".into()),
            client_cert_path: Some(cli_cert_path.clone()),
            client_key_path: Some(cli_key_path.clone()),
            insecure: false,
        },
    )
    .unwrap();
    let req = Request::builder()
        .method("POST")
        .uri(
            mtls_client
                .target()
                .build_request_uri("/demo.greeter.Greeter/SayHello")
                .unwrap(),
        )
        .version(http::Version::HTTP_2)
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(GrpcBoxBody::new(
            Full::new(frame).map_err(|never| match never {}),
        ))
        .unwrap();
    let resp = mtls_client.send_request(req).await.unwrap();
    let collected = resp.into_body().collect().await.unwrap();
    let mut dec = GrpcFrameDecoder::default();
    dec.push(&collected.to_bytes());
    let reply = HelloReply::decode(dec.next_frame().unwrap().unwrap().payload).unwrap();
    assert_eq!(reply.message, "Hello, mTLS!");

    let ev = recv_event(&mut rx).await;
    assert_eq!(ev.status_code, 0);
    assert_eq!(ev.decode_mode, "schema");

    proxy.shutdown_and_drain(Duration::from_secs(1)).await;
    demo.shutdown();
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn prometheus_metrics_redaction_gzip_jsonl_diff_gate_and_proto_loading() {
    use grpc_analytics::{AnalyticsConfig, AnalyticsEngine};
    use grpc_tap::diff::{DiffThresholds, compare_snapshots};
    use grpc_tap::metrics::start_metrics_server;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // 1. Direct .proto file compilation via protox (no protoc binary required)
    let tmp = std::env::temp_dir().join(format!("grpc-tap-v1-{}", std::process::id()));
    std::fs::create_dir_all(&tmp).unwrap();
    let proto_path = tmp.join("secret_auth.proto");
    std::fs::write(
        &proto_path,
        r#"
syntax = "proto3";
package acme.auth;

message LoginRequest {
  string username = 1;
  string password = 2;
}
message LoginReply {
  string access_token = 1;
}
service AuthService {
  rpc Login(LoginRequest) returns (LoginReply);
}
"#,
    )
    .unwrap();
    let mut proto_reg = ProtoRegistry::new();
    let loaded = proto_reg
        .load_proto_files(std::slice::from_ref(&proto_path), &[])
        .unwrap();
    assert_eq!(loaded, 1);
    assert!(
        proto_reg
            .resolve_method("acme.auth.AuthService", "Login")
            .is_some()
    );

    // 2. Proxy with --redact + Prometheus /metrics server + .jsonl.gz recording
    let demo = start_demo_server(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap();
    let upstream_url = format!("http://{}", demo.addr);
    let mut reg = ProtoRegistry::new();
    reg.add_file_descriptor_set(demo_file_descriptor_set())
        .unwrap();
    let registry = Arc::new(RwLock::new(reg));

    let (tx, mut rx) = mpsc::channel(32);
    let proxy = start_proxy(
        ProxyConfig {
            listen_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            upstream: UpstreamTarget::parse(&upstream_url).unwrap(),
            upstream_tls: grpc_tap::tls::UpstreamTlsConfig::default(),
            listener_tls: None,
            fault: FaultConfig::default(),
            upstream_pool_size: 1,
            capture_payloads: true,
            redact: true,
        },
        registry,
        tx,
    )
    .await
    .unwrap();

    let engine = Arc::new(std::sync::Mutex::new(AnalyticsEngine::new(
        AnalyticsConfig::default(),
    )));
    let metrics = start_metrics_server(
        SocketAddr::from(([127, 0, 0, 1], 0)),
        Arc::clone(&engine),
        Arc::clone(&proxy.active_streams),
        Arc::clone(&proxy.dropped_events),
    )
    .await
    .unwrap();

    let client = GrpcClient::new(
        UpstreamTarget::parse(&format!("http://{}", proxy.listen_addr)).unwrap(),
        1,
    )
    .unwrap();

    let frame = encode_grpc_frame(
        &HelloRequest {
            name: "SecretUser".into(),
            count: 1,
        }
        .encode_to_vec(),
        false,
    )
    .unwrap();
    let req = Request::builder()
        .method("POST")
        .uri(
            client
                .target()
                .build_request_uri("/demo.greeter.Greeter/SayHello")
                .unwrap(),
        )
        .version(http::Version::HTTP_2)
        .header("content-type", "application/grpc")
        .header("authorization", "Bearer top-secret-jwt")
        .header("x-api-key", "sk-secret-999")
        .header("te", "trailers")
        .body(GrpcBoxBody::new(
            Full::new(frame).map_err(|never| match never {}),
        ))
        .unwrap();
    let resp = client.send_request(req).await.unwrap();
    let _ = resp.into_body().collect().await.unwrap();

    let ev = recv_event(&mut rx).await;
    // Verify redaction stripped secrets and req_b64
    assert!(ev.req_b64.is_none());
    assert!(
        ev.req_headers
            .iter()
            .any(|(k, v)| k == "authorization" && v == "[REDACTED]")
    );
    assert!(
        ev.req_headers
            .iter()
            .any(|(k, v)| k == "x-api-key" && v == "[REDACTED]")
    );

    engine.lock().unwrap().record(ev.clone());

    // Scrape Prometheus /metrics over TCP HTTP/1.1
    let mut sock = tokio::net::TcpStream::connect(metrics.addr).await.unwrap();
    sock.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut body = String::new();
    sock.read_to_string(&mut body).await.unwrap();
    assert!(body.contains("200 OK"));
    assert!(body.contains("grpctap_rpcs_total 1"));
    assert!(body.contains("grpctap_rpc_errors_total 0"));
    assert!(body.contains("grpctap_rpc_status_total{service=\"demo.greeter.Greeter\",method=\"SayHello\",code=\"OK\"} 1"));
    assert!(body.contains("grpctap_latency_microseconds{quantile=\"0.99\"}"));
    assert!(body.contains("grpctap_active_streams 0"));
    assert!(body.contains("grpctap_dropped_events_total 0"));

    // 3. Gzipped .jsonl.gz recording and auto-decompressed analyze
    let gz_path = tmp.join("capture.jsonl.gz");
    {
        let mut rec = JsonlRecorder::create(&gz_path).unwrap();
        rec.write_event(&ev).unwrap();
        rec.finish().unwrap();
    }
    let raw_bytes = std::fs::read(&gz_path).unwrap();
    assert_eq!(&raw_bytes[..2], &[0x1f, 0x8b]); // valid gzip magic bytes
    let gz_snap = analyze_file(&gz_path, 100, 64).unwrap();
    assert_eq!(gz_snap.total_calls, 1);

    // 4. CI Regression Diff Gate (pass vs fail)
    let mut base_eng = AnalyticsEngine::new(AnalyticsConfig::default());
    let mut curr_eng = AnalyticsEngine::new(AnalyticsConfig::default());
    let mut fast_ev = ev.clone();
    fast_ev.latency_us = 1_000;
    fast_ev.status_code = 0;
    base_eng.record(fast_ev.clone());

    let mut slow_err_ev = ev.clone();
    slow_err_ev.latency_us = 5_000; // +400% P99 regression
    slow_err_ev.status_code = 14; // new UNAVAILABLE error
    curr_eng.record(slow_err_ev);

    let base_snap = base_eng.snapshot(fast_ev.timestamp_us + 1_000_000);
    let curr_snap = curr_eng.snapshot(fast_ev.timestamp_us + 1_000_000);

    let pass_rep = compare_snapshots(&base_snap, &base_snap, &DiffThresholds::default());
    assert!(pass_rep.passed);

    let fail_rep = compare_snapshots(&base_snap, &curr_snap, &DiffThresholds::default());
    assert!(!fail_rep.passed);
    assert!(fail_rep.violations.len() >= 3); // P99 + error rate + new error code

    metrics.shutdown();
    proxy.shutdown_and_drain(Duration::from_secs(1)).await;
    demo.shutdown();
    let _ = std::fs::remove_dir_all(&tmp);
}
