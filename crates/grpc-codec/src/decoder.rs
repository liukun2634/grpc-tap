use std::collections::HashSet;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use prost::Message;
use prost_reflect::{
    DescriptorPool, DynamicMessage, MessageDescriptor, MethodDescriptor, SerializeOptions,
};
use prost_types::{FileDescriptorProto, FileDescriptorSet};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::CodecError;
use crate::metadata::RpcType;
use crate::schemaless::decode_schemaless;

/// How a Protobuf payload was decoded into JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DecodeMode {
    Schema { message_name: String },
    Schemaless,
    RawFallback { error: String },
}

/// Decoded Protobuf message with its JSON representation and decode mode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecodedPayload {
    pub json: Value,
    pub mode: DecodeMode,
}

/// Dynamic Protobuf schema registry backed by `prost_reflect::DescriptorPool`,
/// with automatic schemaless wire-format fallback when no schema is registered.
#[derive(Debug, Clone, Default)]
pub struct ProtoRegistry {
    pool: DescriptorPool,
    loaded_files: HashSet<String>,
}

impl ProtoRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Loads a binary `FileDescriptorSet` (`.binpb` / `protoc -o`) from raw bytes.
    pub fn load_descriptor_set_bytes(&mut self, bytes: &[u8]) -> Result<usize, CodecError> {
        let fds = FileDescriptorSet::decode(bytes).map_err(|e| {
            CodecError::Descriptor(format!("failed to decode FileDescriptorSet: {e}"))
        })?;
        self.add_file_descriptor_set(fds)
    }

    /// Loads a binary `FileDescriptorSet` file from disk.
    pub fn load_descriptor_set_file(&mut self, path: &Path) -> Result<usize, CodecError> {
        let bytes = std::fs::read(path).map_err(|e| {
            CodecError::Descriptor(format!(
                "failed to read descriptor file {}: {e}",
                path.display()
            ))
        })?;
        self.load_descriptor_set_bytes(&bytes)
    }

    /// Compiles one or more `.proto` files in pure Rust using `protox` (no `protoc` required)
    /// and registers their descriptors into the pool.
    pub fn load_proto_files(
        &mut self,
        proto_files: &[PathBuf],
        include_dirs: &[PathBuf],
    ) -> Result<usize, CodecError> {
        if proto_files.is_empty() {
            return Ok(0);
        }

        let mut dirs: Vec<PathBuf> = include_dirs.to_vec();
        for file in proto_files {
            if let Some(parent) = file.parent()
                && !parent.as_os_str().is_empty()
                && !dirs.iter().any(|d| d == parent)
            {
                dirs.push(parent.to_path_buf());
            }
        }
        if dirs.is_empty() {
            dirs.push(PathBuf::from("."));
        }

        let fds = protox::compile(proto_files, dirs)
            .map_err(|e| CodecError::Descriptor(format!("failed to compile .proto files: {e}")))?;
        self.add_file_descriptor_set(fds)
    }

    /// Adds serialized `FileDescriptorProto` entries (for example from gRPC Server Reflection).
    pub fn add_raw_file_descriptor_protos(
        &mut self,
        raw_protos: &[Vec<u8>],
    ) -> Result<usize, CodecError> {
        let mut files = Vec::with_capacity(raw_protos.len());
        for raw in raw_protos {
            let fdp = FileDescriptorProto::decode(raw.as_slice()).map_err(|e| {
                CodecError::Descriptor(format!("failed to decode FileDescriptorProto: {e}"))
            })?;
            files.push(fdp);
        }
        self.add_file_descriptor_set(FileDescriptorSet { file: files })
    }

    /// Adds a `FileDescriptorSet`, skipping already-loaded files so repeated reflection calls
    /// are idempotent.
    pub fn add_file_descriptor_set(&mut self, fds: FileDescriptorSet) -> Result<usize, CodecError> {
        let mut new_files = Vec::new();
        for file in fds.file {
            let name = file.name.clone().unwrap_or_default();
            if !name.is_empty() && self.loaded_files.contains(&name) {
                continue;
            }
            new_files.push(file);
        }

        let added = new_files.len();
        if added == 0 {
            return Ok(0);
        }

        let names: Vec<String> = new_files.iter().filter_map(|f| f.name.clone()).collect();

        self.pool
            .add_file_descriptor_set(FileDescriptorSet { file: new_files })
            .map_err(|e| CodecError::Descriptor(format!("failed to register descriptors: {e}")))?;

        for name in names {
            self.loaded_files.insert(name);
        }
        Ok(added)
    }

    /// Returns the number of registered gRPC services in the pool.
    pub fn service_count(&self) -> usize {
        self.pool.services().count()
    }

    /// Returns all registered full service names.
    pub fn service_names(&self) -> Vec<String> {
        self.pool
            .services()
            .map(|s| s.full_name().to_owned())
            .collect()
    }

    /// Resolves a gRPC method descriptor by full service name and method name.
    pub fn resolve_method(&self, service: &str, method: &str) -> Option<MethodDescriptor> {
        let svc = self.pool.get_service_by_name(service)?;
        svc.methods().find(|m| m.name() == method)
    }

    /// Returns the declared `RpcType` if the method is known to the schema registry.
    pub fn resolve_rpc_type(&self, service: &str, method: &str) -> Option<RpcType> {
        let m = self.resolve_method(service, method)?;
        Some(RpcType::from_descriptor(
            m.is_client_streaming(),
            m.is_server_streaming(),
        ))
    }

    /// Decodes a request payload using the loaded schema if available, falling back to the
    /// pure wire-format schemaless decoder otherwise.
    pub fn decode_request(&self, service: &str, method: &str, payload: &[u8]) -> DecodedPayload {
        if let Some(m) = self.resolve_method(service, method) {
            return decode_with_descriptor_or_fallback(&m.input(), payload);
        }
        decode_schemaless_or_raw(payload)
    }

    /// Decodes a response payload using the loaded schema if available, falling back to the
    /// pure wire-format schemaless decoder otherwise.
    pub fn decode_response(&self, service: &str, method: &str, payload: &[u8]) -> DecodedPayload {
        if let Some(m) = self.resolve_method(service, method) {
            return decode_with_descriptor_or_fallback(&m.output(), payload);
        }
        decode_schemaless_or_raw(payload)
    }

    /// Decodes a payload against an explicit `MessageDescriptor` into canonical JSON.
    pub fn decode_message(
        &self,
        desc: &MessageDescriptor,
        payload: &[u8],
    ) -> Result<Value, CodecError> {
        decode_message_to_json(desc, payload)
    }

    /// Encodes a JSON value into binary Protobuf using an explicit `MessageDescriptor`.
    pub fn encode_json_to_proto(
        &self,
        desc: &MessageDescriptor,
        json: &Value,
    ) -> Result<Bytes, CodecError> {
        let msg = DynamicMessage::deserialize(desc.clone(), json)
            .map_err(|e| CodecError::ProtobufDecode(format!("JSON-to-proto error: {e}")))?;
        Ok(Bytes::from(msg.encode_to_vec()))
    }

    /// Exposes the underlying `DescriptorPool` for advanced inspection.
    pub fn pool(&self) -> &DescriptorPool {
        &self.pool
    }
}

fn decode_with_descriptor_or_fallback(desc: &MessageDescriptor, payload: &[u8]) -> DecodedPayload {
    match decode_message_to_json(desc, payload) {
        Ok(json) => DecodedPayload {
            json,
            mode: DecodeMode::Schema {
                message_name: desc.full_name().to_owned(),
            },
        },
        Err(_) => decode_schemaless_or_raw(payload),
    }
}

fn decode_message_to_json(desc: &MessageDescriptor, payload: &[u8]) -> Result<Value, CodecError> {
    let msg = DynamicMessage::decode(desc.clone(), payload)
        .map_err(|e| CodecError::ProtobufDecode(e.to_string()))?;
    let options = SerializeOptions::new()
        .skip_default_fields(false)
        .use_proto_field_name(true);
    let mut serializer = serde_json::Serializer::new(Vec::new());
    msg.serialize_with_options(&mut serializer, &options)?;
    let json_bytes = serializer.into_inner();
    let value = serde_json::from_slice(&json_bytes)?;
    Ok(value)
}

fn decode_schemaless_or_raw(payload: &[u8]) -> DecodedPayload {
    match decode_schemaless(payload) {
        Ok(json) => DecodedPayload {
            json,
            mode: DecodeMode::Schemaless,
        },
        Err(err) => {
            use base64::Engine;
            let b64 = base64::engine::general_purpose::STANDARD.encode(payload);
            DecodedPayload {
                json: serde_json::json!({
                    "_raw_b64": b64,
                    "_len": payload.len(),
                }),
                mode: DecodeMode::RawFallback {
                    error: err.to_string(),
                },
            }
        }
    }
}
