use bytes::Bytes;
use grpc_codec::{
    DEFAULT_MAX_FRAME_SIZE, GrpcEncoding, GrpcFrameDecoder, ProtoRegistry, encode_grpc_frame,
};
use http::Request;
use http_body::Frame;
use http_body_util::BodyExt;
use prost::Message;
use tokio::sync::mpsc;

use crate::client::GrpcClient;
use crate::demo::{ChannelBody, ServerReflectionRequest, ServerReflectionResponse};

const REFLECTION_PATHS: [&str; 2] = [
    "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
    "/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo",
];

/// Queries upstream gRPC Server Reflection (`v1`, falling back to `v1alpha`) to discover
/// services and load their `FileDescriptorProto` definitions into `ProtoRegistry`.
pub async fn fetch_reflection_descriptors(
    client: &GrpcClient,
    registry: &mut ProtoRegistry,
) -> Result<usize, String> {
    let mut last_err = String::new();
    for path in REFLECTION_PATHS {
        match fetch_with_path(client, path, registry).await {
            Ok(added) => return Ok(added),
            Err(e) => last_err = e,
        }
    }
    Err(format!(
        "gRPC server reflection unavailable on upstream {}: {last_err}",
        client.target().raw_uri
    ))
}

async fn fetch_with_path(
    client: &GrpcClient,
    reflection_path: &str,
    registry: &mut ProtoRegistry,
) -> Result<usize, String> {
    // Step 1: list_services
    let list_req = ServerReflectionRequest {
        host: client.target().host.clone(),
        list_services: "*".into(),
        ..Default::default()
    };
    let responses = send_reflection_requests(client, reflection_path, vec![list_req]).await?;
    let mut service_names = Vec::new();
    for resp in responses {
        if let Some(list) = resp.list_services_response {
            for svc in list.service {
                if !svc.name.starts_with("grpc.reflection.") {
                    service_names.push(svc.name);
                }
            }
        }
    }

    if service_names.is_empty() {
        return Ok(0);
    }

    // Step 2: file_containing_symbol for every discovered service
    let sym_reqs: Vec<ServerReflectionRequest> = service_names
        .iter()
        .map(|svc| ServerReflectionRequest {
            host: client.target().host.clone(),
            file_containing_symbol: svc.clone(),
            ..Default::default()
        })
        .collect();

    let desc_responses = send_reflection_requests(client, reflection_path, sym_reqs).await?;
    let mut raw_fdps = Vec::new();
    for resp in desc_responses {
        if let Some(fdr) = resp.file_descriptor_response {
            raw_fdps.extend(fdr.file_descriptor_proto);
        }
    }

    if raw_fdps.is_empty() {
        return Ok(0);
    }

    registry
        .add_raw_file_descriptor_protos(&raw_fdps)
        .map_err(|e| format!("failed to register reflected descriptors: {e}"))
}

async fn send_reflection_requests(
    client: &GrpcClient,
    path: &str,
    requests: Vec<ServerReflectionRequest>,
) -> Result<Vec<ServerReflectionResponse>, String> {
    let (tx, rx) = mpsc::channel(requests.len().max(1) + 1);
    for req_msg in requests {
        let frame = encode_grpc_frame(&req_msg.encode_to_vec(), false)
            .map_err(|e| format!("encode reflection request failed: {e}"))?;
        let _ = tx.send(Frame::data(frame)).await;
    }
    drop(tx);

    let uri = client
        .target()
        .build_request_uri(path)
        .map_err(|e| format!("invalid reflection URI: {e}"))?;

    let http_req = Request::builder()
        .method("POST")
        .uri(uri)
        .version(http::Version::HTTP_2)
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(ChannelBody::into_boxed(rx))
        .map_err(|e| format!("failed to build reflection request: {e}"))?;

    let resp = client.send_request(http_req).await?;
    let mut resp_status = resp
        .headers()
        .get("grpc-status")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u32>().ok());
    let resp_encoding = resp
        .headers()
        .get("grpc-encoding")
        .and_then(|v| v.to_str().ok())
        .map(GrpcEncoding::parse)
        .unwrap_or(GrpcEncoding::Identity);

    let mut body = resp.into_body();
    let mut decoder = GrpcFrameDecoder::default();
    let mut out = Vec::new();

    while let Some(next) = body.frame().await {
        let frame = next.map_err(|e| format!("reflection stream error: {e}"))?;
        if let Some(data) = frame.data_ref() {
            decoder.push(data);
            for gf in decoder
                .drain_frames()
                .map_err(|e| format!("reflection frame decode error: {e}"))?
            {
                let plain: Bytes = gf
                    .decompressed_payload(&resp_encoding, DEFAULT_MAX_FRAME_SIZE)
                    .map_err(|e| format!("reflection decompress error: {e}"))?;
                let decoded = ServerReflectionResponse::decode(plain)
                    .map_err(|e| format!("reflection protobuf decode error: {e}"))?;
                out.push(decoded);
            }
        }
        if let Some(trailers) = frame.trailers_ref()
            && let Some(st) = trailers
                .get("grpc-status")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u32>().ok())
        {
            resp_status = Some(st);
        }
    }

    if let Some(code) = resp_status
        && code != 0
    {
        return Err(format!("reflection returned grpc-status {code}"));
    }

    Ok(out)
}
