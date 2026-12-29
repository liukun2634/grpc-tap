use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use grpc_codec::{
    DEFAULT_MAX_FRAME_SIZE, GrpcEncoding, GrpcFrameDecoder, GrpcStatus, encode_grpc_frame,
    parse_grpc_path, percent_encode_grpc_message,
};
use http::{HeaderMap, HeaderName, HeaderValue, Request, Response, StatusCode};
use http_body::{Body, Frame};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http2;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message;
use prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    MethodDescriptorProto, ServiceDescriptorProto,
    field_descriptor_proto::{Label, Type},
};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};

use crate::client::{GrpcBoxBody, GrpcClient, UpstreamTarget};

// ---- Embedded Demo Service Protobuf Wire Messages ----

#[derive(Clone, PartialEq, Message)]
pub struct HelloRequest {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(int32, tag = "2")]
    pub count: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct HelloReply {
    #[prost(string, tag = "1")]
    pub message: String,
    #[prost(int32, tag = "2")]
    pub seq: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct GreetingSummary {
    #[prost(int32, tag = "1")]
    pub total_greetings: i32,
    #[prost(string, tag = "2")]
    pub combined_names: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct ChatMessage {
    #[prost(string, tag = "1")]
    pub sender: String,
    #[prost(string, tag = "2")]
    pub text: String,
    #[prost(int64, tag = "3")]
    pub seq: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct CreateOrderRequest {
    #[prost(string, tag = "1")]
    pub order_id: String,
    #[prost(string, tag = "2")]
    pub item: String,
    #[prost(int32, tag = "3")]
    pub quantity: i32,
    #[prost(int64, tag = "4")]
    pub amount_cents: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct GetOrderRequest {
    #[prost(string, tag = "1")]
    pub order_id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct OrderReply {
    #[prost(string, tag = "1")]
    pub order_id: String,
    #[prost(string, tag = "2")]
    pub status: String,
    #[prost(int64, tag = "3")]
    pub total_cents: i64,
}

// ---- Standard gRPC Server Reflection v1 / v1alpha Wire Messages ----

#[derive(Clone, PartialEq, Message)]
pub struct ServerReflectionRequest {
    #[prost(string, tag = "1")]
    pub host: String,
    #[prost(string, tag = "3")]
    pub file_by_filename: String,
    #[prost(string, tag = "4")]
    pub file_containing_symbol: String,
    #[prost(string, tag = "7")]
    pub list_services: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct FileDescriptorResponse {
    #[prost(bytes = "vec", repeated, tag = "1")]
    pub file_descriptor_proto: Vec<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ServiceResponse {
    #[prost(string, tag = "1")]
    pub name: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct ListServiceResponse {
    #[prost(message, repeated, tag = "1")]
    pub service: Vec<ServiceResponse>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ErrorResponse {
    #[prost(int32, tag = "1")]
    pub error_code: i32,
    #[prost(string, tag = "2")]
    pub error_message: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct ServerReflectionResponse {
    #[prost(string, tag = "1")]
    pub valid_host: String,
    #[prost(message, optional, tag = "2")]
    pub original_request: Option<ServerReflectionRequest>,
    #[prost(message, optional, tag = "4")]
    pub file_descriptor_response: Option<FileDescriptorResponse>,
    #[prost(message, optional, tag = "6")]
    pub list_services_response: Option<ListServiceResponse>,
    #[prost(message, optional, tag = "7")]
    pub error_response: Option<ErrorResponse>,
}

/// Builds the complete `FileDescriptorSet` for the embedded demo services so both
/// `ProtoRegistry` and gRPC Server Reflection can serve real Protobuf schemas with zero `.proto` files on disk.
pub fn demo_file_descriptor_set() -> FileDescriptorSet {
    let field = |name: &str, num: i32, ty: Type| FieldDescriptorProto {
        name: Some(name.into()),
        number: Some(num),
        label: Some(Label::Optional as i32),
        r#type: Some(ty as i32),
        json_name: Some(name.into()),
        ..Default::default()
    };

    let greeter_file = FileDescriptorProto {
        name: Some("demo/greeter.proto".into()),
        package: Some("demo.greeter".into()),
        syntax: Some("proto3".into()),
        message_type: vec![
            DescriptorProto {
                name: Some("HelloRequest".into()),
                field: vec![
                    field("name", 1, Type::String),
                    field("count", 2, Type::Int32),
                ],
                ..Default::default()
            },
            DescriptorProto {
                name: Some("HelloReply".into()),
                field: vec![
                    field("message", 1, Type::String),
                    field("seq", 2, Type::Int32),
                ],
                ..Default::default()
            },
            DescriptorProto {
                name: Some("GreetingSummary".into()),
                field: vec![
                    field("total_greetings", 1, Type::Int32),
                    field("combined_names", 2, Type::String),
                ],
                ..Default::default()
            },
            DescriptorProto {
                name: Some("ChatMessage".into()),
                field: vec![
                    field("sender", 1, Type::String),
                    field("text", 2, Type::String),
                    field("seq", 3, Type::Int64),
                ],
                ..Default::default()
            },
        ],
        service: vec![ServiceDescriptorProto {
            name: Some("Greeter".into()),
            method: vec![
                MethodDescriptorProto {
                    name: Some("SayHello".into()),
                    input_type: Some(".demo.greeter.HelloRequest".into()),
                    output_type: Some(".demo.greeter.HelloReply".into()),
                    client_streaming: Some(false),
                    server_streaming: Some(false),
                    ..Default::default()
                },
                MethodDescriptorProto {
                    name: Some("SayHelloStream".into()),
                    input_type: Some(".demo.greeter.HelloRequest".into()),
                    output_type: Some(".demo.greeter.HelloReply".into()),
                    client_streaming: Some(false),
                    server_streaming: Some(true),
                    ..Default::default()
                },
                MethodDescriptorProto {
                    name: Some("RecordGreetings".into()),
                    input_type: Some(".demo.greeter.HelloRequest".into()),
                    output_type: Some(".demo.greeter.GreetingSummary".into()),
                    client_streaming: Some(true),
                    server_streaming: Some(false),
                    ..Default::default()
                },
                MethodDescriptorProto {
                    name: Some("Chat".into()),
                    input_type: Some(".demo.greeter.ChatMessage".into()),
                    output_type: Some(".demo.greeter.ChatMessage".into()),
                    client_streaming: Some(true),
                    server_streaming: Some(true),
                    ..Default::default()
                },
            ],
            ..Default::default()
        }],
        ..Default::default()
    };

    let orders_file = FileDescriptorProto {
        name: Some("demo/orders.proto".into()),
        package: Some("demo.orders".into()),
        syntax: Some("proto3".into()),
        message_type: vec![
            DescriptorProto {
                name: Some("CreateOrderRequest".into()),
                field: vec![
                    field("order_id", 1, Type::String),
                    field("item", 2, Type::String),
                    field("quantity", 3, Type::Int32),
                    field("amount_cents", 4, Type::Int64),
                ],
                ..Default::default()
            },
            DescriptorProto {
                name: Some("GetOrderRequest".into()),
                field: vec![field("order_id", 1, Type::String)],
                ..Default::default()
            },
            DescriptorProto {
                name: Some("OrderReply".into()),
                field: vec![
                    field("order_id", 1, Type::String),
                    field("status", 2, Type::String),
                    field("total_cents", 3, Type::Int64),
                ],
                ..Default::default()
            },
        ],
        service: vec![ServiceDescriptorProto {
            name: Some("OrderService".into()),
            method: vec![
                MethodDescriptorProto {
                    name: Some("CreateOrder".into()),
                    input_type: Some(".demo.orders.CreateOrderRequest".into()),
                    output_type: Some(".demo.orders.OrderReply".into()),
                    client_streaming: Some(false),
                    server_streaming: Some(false),
                    ..Default::default()
                },
                MethodDescriptorProto {
                    name: Some("GetOrder".into()),
                    input_type: Some(".demo.orders.GetOrderRequest".into()),
                    output_type: Some(".demo.orders.OrderReply".into()),
                    client_streaming: Some(false),
                    server_streaming: Some(false),
                    ..Default::default()
                },
            ],
            ..Default::default()
        }],
        ..Default::default()
    };

    FileDescriptorSet {
        file: vec![greeter_file, orders_file],
    }
}

/// Handle to a running embedded demo gRPC server.
pub struct DemoServerHandle {
    pub addr: SocketAddr,
    shutdown: Option<oneshot::Sender<()>>,
}

impl DemoServerHandle {
    pub fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
    }
}

/// Channel-backed HTTP/2 body supporting streaming DATA frames followed by HTTP/2 trailers.
pub struct ChannelBody {
    rx: mpsc::Receiver<Frame<Bytes>>,
}

impl ChannelBody {
    pub fn into_boxed(rx: mpsc::Receiver<Frame<Bytes>>) -> GrpcBoxBody {
        GrpcBoxBody::new(Self { rx })
    }
}

impl Body for ChannelBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(frame)) => Poll::Ready(Some(Ok(frame))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Starts the embedded zero-dependency gRPC Demo Server on `listen_addr` (use port `0` for ephemeral).
pub async fn start_demo_server(listen_addr: SocketAddr) -> Result<DemoServerHandle, String> {
    start_demo_server_with_tls(listen_addr, None).await
}

/// Starts the embedded gRPC Demo Server with optional TLS / mTLS termination over HTTP/2 (`h2`).
pub async fn start_demo_server_with_tls(
    listen_addr: SocketAddr,
    tls_cfg: Option<crate::tls::ListenerTlsConfig>,
) -> Result<DemoServerHandle, String> {
    let acceptor = match tls_cfg {
        Some(ref cfg) => Some(crate::tls::build_tls_acceptor(cfg)?),
        None => None,
    };
    let listener = TcpListener::bind(listen_addr)
        .await
        .map_err(|e| format!("failed to bind demo server on {listen_addr}: {e}"))?;
    let local_addr = listener
        .local_addr()
        .map_err(|e| format!("failed to get demo server local_addr: {e}"))?;

    let fds = Arc::new(demo_file_descriptor_set());
    let (tx, mut rx) = oneshot::channel::<()>();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut rx => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { continue };
                    let _ = stream.set_nodelay(true);
                    let fds = Arc::clone(&fds);
                    let acceptor = acceptor.clone();
                    tokio::spawn(async move {
                        let service = service_fn(move |req| {
                            let fds = Arc::clone(&fds);
                            async move { Ok::<_, std::convert::Infallible>(handle_demo_rpc(req, fds).await) }
                        });
                        let mut builder = http2::Builder::new(TokioExecutor::new());
                        builder
                            .initial_stream_window_size(2 * 1024 * 1024)
                            .initial_connection_window_size(8 * 1024 * 1024)
                            .adaptive_window(true);
                        if let Some(acceptor) = acceptor {
                            if let Ok(tls_stream) = acceptor.accept(stream).await {
                                let _ = builder.serve_connection(TokioIo::new(tls_stream), service).await;
                            }
                        } else {
                            let _ = builder.serve_connection(TokioIo::new(stream), service).await;
                        }
                    });
                }
            }
        }
    });

    Ok(DemoServerHandle {
        addr: local_addr,
        shutdown: Some(tx),
    })
}

async fn handle_demo_rpc(
    req: Request<Incoming>,
    fds: Arc<FileDescriptorSet>,
) -> Response<GrpcBoxBody> {
    let path = req.uri().path().to_owned();
    let req_encoding = req
        .headers()
        .get("grpc-encoding")
        .and_then(|v| v.to_str().ok())
        .map(GrpcEncoding::parse)
        .unwrap_or(GrpcEncoding::Identity);
    let wants_gzip_resp = req
        .headers()
        .get("x-demo-gzip")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));

    let Some(parsed) = parse_grpc_path(&path) else {
        return grpc_error_response(GrpcStatus::Unimplemented, "invalid gRPC path");
    };

    match (parsed.service.as_str(), parsed.method.as_str()) {
        ("demo.greeter.Greeter", "SayHello") => {
            let Ok(payload) = read_single_message(req.into_body(), &req_encoding).await else {
                return grpc_error_response(GrpcStatus::InvalidArgument, "malformed gRPC frame");
            };
            let Ok(hello) = HelloRequest::decode(payload) else {
                return grpc_error_response(GrpcStatus::InvalidArgument, "invalid HelloRequest");
            };
            let name = if hello.name.is_empty() {
                "world".to_owned()
            } else {
                hello.name
            };
            let reply = HelloReply {
                message: format!("Hello, {name}!"),
                seq: hello.count.max(1),
            };
            grpc_unary_response(&reply.encode_to_vec(), wants_gzip_resp)
        }
        ("demo.greeter.Greeter", "SayHelloStream") => {
            let Ok(payload) = read_single_message(req.into_body(), &req_encoding).await else {
                return grpc_error_response(GrpcStatus::InvalidArgument, "malformed gRPC frame");
            };
            let Ok(hello) = HelloRequest::decode(payload) else {
                return grpc_error_response(GrpcStatus::InvalidArgument, "invalid HelloRequest");
            };
            let count = hello.count.clamp(1, 20);
            let name = if hello.name.is_empty() {
                "stream".to_owned()
            } else {
                hello.name
            };
            let (tx, rx) = mpsc::channel(16);
            tokio::spawn(async move {
                for seq in 1..=count {
                    let reply = HelloReply {
                        message: format!("Hello #{seq}, {name}!"),
                        seq,
                    };
                    if let Ok(frame) = encode_grpc_frame(&reply.encode_to_vec(), wants_gzip_resp)
                        && tx.send(Frame::data(frame)).await.is_err()
                    {
                        return;
                    }
                }
                let _ = tx.send(Frame::trailers(ok_trailers())).await;
            });
            grpc_stream_response(rx, wants_gzip_resp)
        }
        ("demo.greeter.Greeter", "RecordGreetings") => {
            let Ok(messages) = read_all_messages(req.into_body(), &req_encoding).await else {
                return grpc_error_response(GrpcStatus::InvalidArgument, "malformed gRPC stream");
            };
            let mut names = Vec::with_capacity(messages.len());
            for payload in messages {
                match HelloRequest::decode(payload) {
                    Ok(h) => names.push(h.name),
                    Err(_) => {
                        return grpc_error_response(
                            GrpcStatus::InvalidArgument,
                            "invalid HelloRequest in stream",
                        );
                    }
                }
            }
            let summary = GreetingSummary {
                total_greetings: names.len() as i32,
                combined_names: names.join(", "),
            };
            grpc_unary_response(&summary.encode_to_vec(), wants_gzip_resp)
        }
        ("demo.greeter.Greeter", "Chat") => {
            let mut incoming = req.into_body();
            let (tx, rx) = mpsc::channel(32);
            tokio::spawn(async move {
                let mut decoder = GrpcFrameDecoder::default();
                let mut seq: i64 = 0;
                while let Some(next) = incoming.frame().await {
                    let Ok(frame) = next else {
                        let _ = tx
                            .send(Frame::trailers(status_trailers(
                                GrpcStatus::Cancelled,
                                "client stream aborted",
                            )))
                            .await;
                        return;
                    };
                    if let Some(data) = frame.data_ref() {
                        decoder.push(data);
                        match decoder.drain_frames() {
                            Ok(frames) => {
                                for gf in frames {
                                    let Ok(plain) = gf.decompressed_payload(
                                        &req_encoding,
                                        DEFAULT_MAX_FRAME_SIZE,
                                    ) else {
                                        let _ = tx
                                            .send(Frame::trailers(status_trailers(
                                                GrpcStatus::InvalidArgument,
                                                "decompression failed",
                                            )))
                                            .await;
                                        return;
                                    };
                                    if let Ok(msg) = ChatMessage::decode(plain) {
                                        seq += 1;
                                        let echo = ChatMessage {
                                            sender: "demo-server".into(),
                                            text: format!("[{}] {}", msg.sender, msg.text),
                                            seq,
                                        };
                                        if let Ok(raw) = encode_grpc_frame(
                                            &echo.encode_to_vec(),
                                            wants_gzip_resp,
                                        ) && tx.send(Frame::data(raw)).await.is_err()
                                        {
                                            return;
                                        }
                                    }
                                }
                            }
                            Err(_) => {
                                let _ = tx
                                    .send(Frame::trailers(status_trailers(
                                        GrpcStatus::InvalidArgument,
                                        "invalid gRPC frame",
                                    )))
                                    .await;
                                return;
                            }
                        }
                    }
                }
                let _ = tx.send(Frame::trailers(ok_trailers())).await;
            });
            grpc_stream_response(rx, wants_gzip_resp)
        }
        ("demo.orders.OrderService", "CreateOrder") => {
            let Ok(payload) = read_single_message(req.into_body(), &req_encoding).await else {
                return grpc_error_response(GrpcStatus::InvalidArgument, "malformed gRPC frame");
            };
            let Ok(order) = CreateOrderRequest::decode(payload) else {
                return grpc_error_response(
                    GrpcStatus::InvalidArgument,
                    "invalid CreateOrderRequest",
                );
            };
            if order.item.is_empty() {
                return grpc_error_response(GrpcStatus::InvalidArgument, "item must not be empty");
            }
            if order.item == "fail" {
                return grpc_error_response(
                    GrpcStatus::Unavailable,
                    "inventory backend temporarily unavailable",
                );
            }
            if order.item == "slow" {
                tokio::time::sleep(Duration::from_millis(120)).await;
            }
            let reply = OrderReply {
                order_id: if order.order_id.is_empty() {
                    "ord-1001".into()
                } else {
                    order.order_id
                },
                status: "CONFIRMED".into(),
                total_cents: order
                    .amount_cents
                    .saturating_mul(i64::from(order.quantity.max(1))),
            };
            grpc_unary_response(&reply.encode_to_vec(), wants_gzip_resp)
        }
        ("demo.orders.OrderService", "GetOrder") => {
            let Ok(payload) = read_single_message(req.into_body(), &req_encoding).await else {
                return grpc_error_response(GrpcStatus::InvalidArgument, "malformed gRPC frame");
            };
            let Ok(get) = GetOrderRequest::decode(payload) else {
                return grpc_error_response(GrpcStatus::InvalidArgument, "invalid GetOrderRequest");
            };
            if get.order_id == "missing" {
                return grpc_error_response(
                    GrpcStatus::NotFound,
                    &format!("order '{}' not found", get.order_id),
                );
            }
            let reply = OrderReply {
                order_id: get.order_id,
                status: "SHIPPED".into(),
                total_cents: 4990,
            };
            grpc_unary_response(&reply.encode_to_vec(), wants_gzip_resp)
        }
        (
            "grpc.reflection.v1.ServerReflection" | "grpc.reflection.v1alpha.ServerReflection",
            "ServerReflectionInfo",
        ) => handle_reflection_stream(req.into_body(), req_encoding, fds),
        _ => grpc_error_response(
            GrpcStatus::Unimplemented,
            &format!("unknown method /{}/{}", parsed.service, parsed.method),
        ),
    }
}

fn handle_reflection_stream(
    mut incoming: Incoming,
    req_encoding: GrpcEncoding,
    fds: Arc<FileDescriptorSet>,
) -> Response<GrpcBoxBody> {
    let (tx, rx) = mpsc::channel(16);
    tokio::spawn(async move {
        let mut decoder = GrpcFrameDecoder::default();
        while let Some(next) = incoming.frame().await {
            let Ok(frame) = next else { break };
            if let Some(data) = frame.data_ref() {
                decoder.push(data);
                if let Ok(frames) = decoder.drain_frames() {
                    for gf in frames {
                        let Ok(plain) =
                            gf.decompressed_payload(&req_encoding, DEFAULT_MAX_FRAME_SIZE)
                        else {
                            continue;
                        };
                        let Ok(refl_req) = ServerReflectionRequest::decode(plain) else {
                            continue;
                        };
                        let resp = build_reflection_response(&refl_req, &fds);
                        if let Ok(raw) = encode_grpc_frame(&resp.encode_to_vec(), false)
                            && tx.send(Frame::data(raw)).await.is_err()
                        {
                            return;
                        }
                    }
                }
            }
        }
        let _ = tx.send(Frame::trailers(ok_trailers())).await;
    });
    grpc_stream_response(rx, false)
}

fn build_reflection_response(
    req: &ServerReflectionRequest,
    fds: &FileDescriptorSet,
) -> ServerReflectionResponse {
    if !req.file_containing_symbol.is_empty() {
        let sym = req.file_containing_symbol.trim_start_matches('.');
        let matched: Vec<Vec<u8>> = fds
            .file
            .iter()
            .filter(|f| file_contains_symbol(f, sym))
            .map(|f| f.encode_to_vec())
            .collect();
        if !matched.is_empty() {
            return ServerReflectionResponse {
                valid_host: req.host.clone(),
                original_request: Some(req.clone()),
                file_descriptor_response: Some(FileDescriptorResponse {
                    file_descriptor_proto: matched,
                }),
                list_services_response: None,
                error_response: None,
            };
        }
        return ServerReflectionResponse {
            valid_host: req.host.clone(),
            original_request: Some(req.clone()),
            file_descriptor_response: None,
            list_services_response: None,
            error_response: Some(ErrorResponse {
                error_code: GrpcStatus::NotFound.code() as i32,
                error_message: format!("symbol not found: {sym}"),
            }),
        };
    }

    if !req.file_by_filename.is_empty() {
        let matched: Vec<Vec<u8>> = fds
            .file
            .iter()
            .filter(|f| f.name.as_deref() == Some(req.file_by_filename.as_str()))
            .map(|f| f.encode_to_vec())
            .collect();
        if !matched.is_empty() {
            return ServerReflectionResponse {
                valid_host: req.host.clone(),
                original_request: Some(req.clone()),
                file_descriptor_response: Some(FileDescriptorResponse {
                    file_descriptor_proto: matched,
                }),
                list_services_response: None,
                error_response: None,
            };
        }
    }

    // Default / list_services
    let mut services = Vec::new();
    for file in &fds.file {
        let pkg = file.package.as_deref().unwrap_or("");
        for svc in &file.service {
            let name = svc.name.as_deref().unwrap_or("");
            let full = if pkg.is_empty() {
                name.to_owned()
            } else {
                format!("{pkg}.{name}")
            };
            services.push(ServiceResponse { name: full });
        }
    }
    services.push(ServiceResponse {
        name: "grpc.reflection.v1.ServerReflection".into(),
    });

    ServerReflectionResponse {
        valid_host: req.host.clone(),
        original_request: Some(req.clone()),
        file_descriptor_response: None,
        list_services_response: Some(ListServiceResponse { service: services }),
        error_response: None,
    }
}

fn file_contains_symbol(file: &FileDescriptorProto, sym: &str) -> bool {
    let pkg = file.package.as_deref().unwrap_or("");
    for svc in &file.service {
        let name = svc.name.as_deref().unwrap_or("");
        let full = if pkg.is_empty() {
            name.to_owned()
        } else {
            format!("{pkg}.{name}")
        };
        if full == sym || sym.starts_with(&format!("{full}.")) {
            return true;
        }
    }
    for msg in &file.message_type {
        let name = msg.name.as_deref().unwrap_or("");
        let full = if pkg.is_empty() {
            name.to_owned()
        } else {
            format!("{pkg}.{name}")
        };
        if full == sym {
            return true;
        }
    }
    false
}

async fn read_single_message(body: Incoming, encoding: &GrpcEncoding) -> Result<Bytes, String> {
    let collected = body
        .collect()
        .await
        .map_err(|e| format!("body read failed: {e}"))?
        .to_bytes();
    let mut decoder = GrpcFrameDecoder::default();
    decoder.push(&collected);
    let Some(frame) = decoder
        .next_frame()
        .map_err(|e| format!("frame decode error: {e}"))?
    else {
        return Ok(Bytes::new());
    };
    frame
        .decompressed_payload(encoding, DEFAULT_MAX_FRAME_SIZE)
        .map_err(|e| format!("decompress error: {e}"))
}

async fn read_all_messages(
    mut body: Incoming,
    encoding: &GrpcEncoding,
) -> Result<Vec<Bytes>, String> {
    let mut decoder = GrpcFrameDecoder::default();
    let mut out = Vec::new();
    while let Some(next) = body.frame().await {
        let frame = next.map_err(|e| format!("stream error: {e}"))?;
        if let Some(data) = frame.data_ref() {
            decoder.push(data);
            for gf in decoder
                .drain_frames()
                .map_err(|e| format!("frame decode error: {e}"))?
            {
                let plain = gf
                    .decompressed_payload(encoding, DEFAULT_MAX_FRAME_SIZE)
                    .map_err(|e| format!("decompress error: {e}"))?;
                out.push(plain);
            }
        }
    }
    Ok(out)
}

fn grpc_unary_response(payload: &[u8], gzip: bool) -> Response<GrpcBoxBody> {
    let (tx, rx) = mpsc::channel(2);
    if let Ok(raw) = encode_grpc_frame(payload, gzip) {
        let _ = tx.try_send(Frame::data(raw));
    }
    let _ = tx.try_send(Frame::trailers(ok_trailers()));
    grpc_stream_response(rx, gzip)
}

fn grpc_stream_response(rx: mpsc::Receiver<Frame<Bytes>>, gzip: bool) -> Response<GrpcBoxBody> {
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/grpc");
    if gzip {
        builder = builder.header("grpc-encoding", "gzip");
    }
    builder
        .body(ChannelBody::into_boxed(rx))
        .expect("valid gRPC response")
}

pub fn grpc_error_response(status: GrpcStatus, message: &str) -> Response<GrpcBoxBody> {
    let mut resp = Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/grpc")
        .header("grpc-status", status.code().to_string())
        .header("grpc-message", percent_encode_grpc_message(message))
        .body(GrpcBoxBody::new(
            Full::new(Bytes::new()).map_err(|never| match never {}),
        ))
        .expect("valid gRPC error response");
    resp.headers_mut().insert(
        HeaderName::from_static("x-grpc-tap-status"),
        HeaderValue::from_static("error"),
    );
    resp
}

fn ok_trailers() -> HeaderMap {
    status_trailers(GrpcStatus::Ok, "")
}

fn status_trailers(status: GrpcStatus, msg: &str) -> HeaderMap {
    let mut trailers = HeaderMap::new();
    trailers.insert(
        HeaderName::from_static("grpc-status"),
        HeaderValue::from_str(&status.code().to_string()).unwrap(),
    );
    if !msg.is_empty() {
        let enc = percent_encode_grpc_message(msg);
        if let Ok(val) = HeaderValue::from_str(&enc) {
            trailers.insert(HeaderName::from_static("grpc-message"), val);
        }
    }
    trailers
}

/// Spawns a lightweight synthetic traffic generator against `proxy_uri` so `--demo --tui`
/// immediately showcases live decoded Unary, Streaming, Slow, and Error RPCs.
pub fn spawn_demo_traffic_generator(proxy_uri: String) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let Ok(target) = UpstreamTarget::parse(&proxy_uri) else {
            return;
        };
        let Ok(client) = GrpcClient::new(target, 2) else {
            return;
        };
        let mut tick: u64 = 0;
        let names = ["Alice", "Bob", "Carol", "Dave", "Eve"];
        let items = ["keyboard", "gpu-rack", "nvme-ssd", "slow", "fail"];

        loop {
            tick += 1;
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(tick);

            let (path, payload, gzip) = match tick % 10 {
                0 => {
                    let msg = HelloRequest {
                        name: names[(tick as usize) % names.len()].into(),
                        count: 3,
                    };
                    (
                        "/demo.greeter.Greeter/SayHelloStream",
                        msg.encode_to_vec(),
                        false,
                    )
                }
                3 => {
                    let msg = CreateOrderRequest {
                        order_id: format!("ord-{now_ms}"),
                        item: items[(tick as usize) % items.len()].into(),
                        quantity: ((tick % 5) + 1) as i32,
                        amount_cents: 1999,
                    };
                    (
                        "/demo.orders.OrderService/CreateOrder",
                        msg.encode_to_vec(),
                        false,
                    )
                }
                6 => {
                    let order_id = if tick % 12 == 0 {
                        "missing".into()
                    } else {
                        format!("ord-{}", tick * 17)
                    };
                    let msg = GetOrderRequest { order_id };
                    (
                        "/demo.orders.OrderService/GetOrder",
                        msg.encode_to_vec(),
                        false,
                    )
                }
                8 => {
                    let msg = HelloRequest {
                        name: names[(tick as usize) % names.len()].into(),
                        count: tick as i32,
                    };
                    ("/demo.greeter.Greeter/SayHello", msg.encode_to_vec(), true)
                }
                _ => {
                    let msg = HelloRequest {
                        name: names[(tick as usize) % names.len()].into(),
                        count: tick as i32,
                    };
                    ("/demo.greeter.Greeter/SayHello", msg.encode_to_vec(), false)
                }
            };

            if let Ok(frame) = encode_grpc_frame(&payload, gzip)
                && let Ok(uri) = client.target().build_request_uri(path)
            {
                let mut builder = Request::builder()
                    .method("POST")
                    .uri(uri)
                    .version(http::Version::HTTP_2)
                    .header("content-type", "application/grpc")
                    .header("te", "trailers");
                if gzip {
                    builder = builder
                        .header("grpc-encoding", "gzip")
                        .header("x-demo-gzip", "1");
                }
                if let Ok(req) = builder.body(GrpcBoxBody::new(
                    Full::new(frame).map_err(|never| match never {}),
                )) && let Ok(resp) = client.send_request(req).await
                {
                    let _ = resp.into_body().collect().await;
                }
            }

            tokio::time::sleep(Duration::from_millis(180)).await;
        }
    })
}
