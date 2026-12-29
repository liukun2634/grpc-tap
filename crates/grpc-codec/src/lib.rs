#![forbid(unsafe_code)]

//! Pure Sans-IO gRPC framing, metadata parsing, dynamic Protobuf decoding,
//! and zero-schema wire-format fallback.

pub mod decoder;
pub mod error;
pub mod frame;
pub mod metadata;
pub mod schemaless;

pub use decoder::{DecodeMode, DecodedPayload, ProtoRegistry};
pub use error::CodecError;
pub use frame::{
    DEFAULT_MAX_FRAME_SIZE, FrameScanStatus, GRPC_FRAME_HEADER_LEN, GrpcFrame, GrpcFrameDecoder,
    decompress_payload, encode_grpc_frame, scan_grpc_frame,
};
pub use metadata::{
    GrpcContentType, GrpcEncoding, GrpcPath, GrpcStatus, RpcType, grpc_status_from_http,
    is_grpc_content_type, parse_content_type, parse_grpc_path, parse_grpc_timeout,
    percent_decode_grpc_message, percent_encode_grpc_message,
};
pub use schemaless::decode_schemaless;

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use proptest::prelude::*;
    use prost::Message;
    use prost_types::{
        DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
        MethodDescriptorProto, ServiceDescriptorProto,
        field_descriptor_proto::{Label, Type},
    };
    use serde_json::json;

    fn sample_descriptor_set() -> FileDescriptorSet {
        let hello_req = DescriptorProto {
            name: Some("HelloRequest".into()),
            field: vec![
                FieldDescriptorProto {
                    name: Some("name".into()),
                    number: Some(1),
                    label: Some(Label::Optional as i32),
                    r#type: Some(Type::String as i32),
                    json_name: Some("name".into()),
                    ..Default::default()
                },
                FieldDescriptorProto {
                    name: Some("count".into()),
                    number: Some(2),
                    label: Some(Label::Optional as i32),
                    r#type: Some(Type::Int32 as i32),
                    json_name: Some("count".into()),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let hello_resp = DescriptorProto {
            name: Some("HelloReply".into()),
            field: vec![FieldDescriptorProto {
                name: Some("message".into()),
                number: Some(1),
                label: Some(Label::Optional as i32),
                r#type: Some(Type::String as i32),
                json_name: Some("message".into()),
                ..Default::default()
            }],
            ..Default::default()
        };

        let service = ServiceDescriptorProto {
            name: Some("Greeter".into()),
            method: vec![MethodDescriptorProto {
                name: Some("SayHello".into()),
                input_type: Some(".demo.HelloRequest".into()),
                output_type: Some(".demo.HelloReply".into()),
                client_streaming: Some(false),
                server_streaming: Some(false),
                ..Default::default()
            }],
            ..Default::default()
        };

        FileDescriptorSet {
            file: vec![FileDescriptorProto {
                name: Some("demo.proto".into()),
                package: Some("demo".into()),
                syntax: Some("proto3".into()),
                message_type: vec![hello_req, hello_resp],
                service: vec![service],
                ..Default::default()
            }],
        }
    }

    #[test]
    fn frame_encode_and_scan_identity_and_gzip() {
        let payload = b"hello grpc-tap protobuf payload repeated repeated repeated";

        let raw = encode_grpc_frame(payload, false).unwrap();
        let status = scan_grpc_frame(&raw, DEFAULT_MAX_FRAME_SIZE).unwrap();
        match status {
            FrameScanStatus::Complete { frame, consumed } => {
                assert_eq!(consumed, raw.len());
                assert!(!frame.compressed);
                assert_eq!(frame.payload.as_ref(), payload);
                let out = frame
                    .decompressed_payload(&GrpcEncoding::Identity, DEFAULT_MAX_FRAME_SIZE)
                    .unwrap();
                assert_eq!(out.as_ref(), payload);
            }
            FrameScanStatus::Incomplete => panic!("expected complete frame"),
        }

        let gz = encode_grpc_frame(payload, true).unwrap();
        let status = scan_grpc_frame(&gz, DEFAULT_MAX_FRAME_SIZE).unwrap();
        match status {
            FrameScanStatus::Complete { frame, consumed } => {
                assert_eq!(consumed, gz.len());
                assert!(frame.compressed);
                let out = frame
                    .decompressed_payload(&GrpcEncoding::Gzip, DEFAULT_MAX_FRAME_SIZE)
                    .unwrap();
                assert_eq!(out.as_ref(), payload);
            }
            FrameScanStatus::Incomplete => panic!("expected complete gzip frame"),
        }
    }

    #[test]
    fn frame_scanner_rejects_invalid_flag_and_oversized() {
        assert!(matches!(
            scan_grpc_frame(&[2, 0, 0, 0, 0], DEFAULT_MAX_FRAME_SIZE),
            Err(CodecError::InvalidCompressionFlag(2))
        ));
        assert!(matches!(
            scan_grpc_frame(&[0, 0, 0, 0, 100], 50),
            Err(CodecError::FrameTooLarge {
                length: 100,
                max: 50
            })
        ));
    }

    #[test]
    fn decompress_enforces_max_size() {
        let big = vec![b'A'; 4096];
        let gz = encode_grpc_frame(&big, true).unwrap();
        let FrameScanStatus::Complete { frame, .. } =
            scan_grpc_frame(&gz, DEFAULT_MAX_FRAME_SIZE).unwrap()
        else {
            panic!("expected complete frame");
        };
        let err = frame.decompressed_payload(&GrpcEncoding::Gzip, 1024);
        assert!(matches!(
            err,
            Err(CodecError::DecompressedTooLarge { max: 1024 })
        ));
    }

    #[test]
    fn metadata_parsing_covers_paths_status_timeout_and_percent_encoding() {
        let p = parse_grpc_path("/demo.greeter.Greeter/SayHello").unwrap();
        assert_eq!(p.service, "demo.greeter.Greeter");
        assert_eq!(p.method, "SayHello");
        assert_eq!(p.full_method(), "demo.greeter.Greeter/SayHello");
        assert!(parse_grpc_path("/onlyone").is_none());
        assert!(parse_grpc_path("/a/b/c").is_none());
        assert!(parse_grpc_path("no-leading-slash/Method").is_none());

        assert_eq!(GrpcStatus::from_code(0), GrpcStatus::Ok);
        assert_eq!(GrpcStatus::from_code(14), GrpcStatus::Unavailable);
        assert_eq!(
            GrpcStatus::parse_header("DEADLINE_EXCEEDED"),
            Some(GrpcStatus::DeadlineExceeded)
        );
        assert_eq!(
            GrpcStatus::parse_header("4"),
            Some(GrpcStatus::DeadlineExceeded)
        );

        let encoded = percent_encode_grpc_message("order #42: 100% failed\nretry");
        assert_eq!(
            percent_decode_grpc_message(&encoded),
            "order #42: 100% failed\nretry"
        );

        assert_eq!(
            parse_grpc_timeout("500m"),
            Some(std::time::Duration::from_millis(500))
        );
        assert_eq!(
            parse_grpc_timeout("2S"),
            Some(std::time::Duration::from_secs(2))
        );
        assert_eq!(
            parse_grpc_timeout("1H"),
            Some(std::time::Duration::from_secs(3600))
        );
        assert!(parse_grpc_timeout("5X").is_none());

        assert_eq!(
            parse_content_type("application/grpc+proto; charset=utf-8"),
            Some(GrpcContentType::GrpcProto)
        );
        assert_eq!(
            parse_content_type("application/grpc-web"),
            Some(GrpcContentType::GrpcWeb)
        );
        assert!(!is_grpc_content_type("application/json"));
    }

    #[test]
    fn dynamic_schema_decode_and_schemaless_fallback() {
        let mut reg = ProtoRegistry::new();
        let fds_bytes = sample_descriptor_set().encode_to_vec();
        let added = reg.load_descriptor_set_bytes(&fds_bytes).unwrap();
        assert_eq!(added, 1);
        assert_eq!(reg.service_count(), 1);
        assert_eq!(
            reg.resolve_rpc_type("demo.Greeter", "SayHello"),
            Some(RpcType::Unary)
        );

        let method = reg.resolve_method("demo.Greeter", "SayHello").unwrap();
        let wire: Bytes = reg
            .encode_json_to_proto(&method.input(), &json!({"name": "Alice", "count": 7}))
            .unwrap();

        let decoded = reg.decode_request("demo.Greeter", "SayHello", &wire);
        assert_eq!(
            decoded.mode,
            DecodeMode::Schema {
                message_name: "demo.HelloRequest".into()
            }
        );
        assert_eq!(decoded.json, json!({"name": "Alice", "count": 7}));

        // Unknown service falls back to schemaless wire decoder cleanly.
        let fallback = reg.decode_request("unknown.Service", "Call", &wire);
        assert_eq!(fallback.mode, DecodeMode::Schemaless);
        assert_eq!(fallback.json, json!({"field_1": "Alice", "field_2": 7}));
    }

    #[test]
    fn schemaless_handles_nested_messages_and_repeated_fields() {
        // Inner message: field 1 = "ok" (0x0a 0x02 'o' 'k'), field 2 = 42 (0x10 0x2a)
        let inner: Vec<u8> = vec![0x0a, 0x02, b'o', b'k', 0x10, 0x2a];
        // Outer message:
        // field 1 = varint 10
        // field 1 = varint 20 (repeated)
        // field 3 = nested inner
        let mut outer = vec![0x08, 10, 0x08, 20, 0x1a, inner.len() as u8];
        outer.extend_from_slice(&inner);

        let decoded = decode_schemaless(&outer).unwrap();
        assert_eq!(
            decoded,
            json!({
                "field_1": [10, 20],
                "field_3": {
                    "field_1": "ok",
                    "field_2": 42
                }
            })
        );
    }

    proptest! {
        #[test]
        fn streaming_decoder_reassembles_arbitrary_chunk_boundaries(
            payloads in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..512), 1..12),
            chunk_sizes in prop::collection::vec(1usize..64, 1..64),
        ) {
            let mut wire = Vec::new();
            for (idx, p) in payloads.iter().enumerate() {
                let compress = idx % 2 == 1;
                let frame = encode_grpc_frame(p, compress).unwrap();
                wire.extend_from_slice(&frame);
            }

            let mut decoder = GrpcFrameDecoder::default();
            let mut decoded_payloads = Vec::new();
            let mut offset = 0;
            let mut ci = 0;
            while offset < wire.len() {
                let step = chunk_sizes[ci % chunk_sizes.len()];
                ci += 1;
                let end = (offset + step).min(wire.len());
                decoder.push(&wire[offset..end]);
                offset = end;
                for frame in decoder.drain_frames().unwrap() {
                    let enc = if frame.compressed {
                        GrpcEncoding::Gzip
                    } else {
                        GrpcEncoding::Identity
                    };
                    let plain = frame.decompressed_payload(&enc, DEFAULT_MAX_FRAME_SIZE).unwrap();
                    decoded_payloads.push(plain.to_vec());
                }
            }

            prop_assert_eq!(decoder.buffered_len(), 0);
            prop_assert_eq!(decoded_payloads, payloads);
        }

        #[test]
        fn schemaless_decoder_never_panics_on_arbitrary_bytes(data in prop::collection::vec(any::<u8>(), 0..256)) {
            let _ = decode_schemaless(&data);
        }

        #[test]
        fn percent_encoding_roundtrips_arbitrary_utf8(s in ".*") {
            let encoded = percent_encode_grpc_message(&s);
            let decoded = percent_decode_grpc_message(&encoded);
            prop_assert_eq!(decoded, s);
        }
    }
}
