use std::collections::BTreeMap;

use base64::Engine;
use serde_json::{Map, Number, Value};

use crate::error::CodecError;

const MAX_NESTING_DEPTH: usize = 16;
const MAX_PROTO_FIELD_NUMBER: u32 = 536_870_911; // (1 << 29) - 1

/// Decodes arbitrary Protobuf wire bytes into a JSON object without any `.proto` schema.
///
/// Field keys are rendered in ascending field-number order as `"field_1"`, `"field_2"`, etc.
/// Repeated occurrences of the same field number are automatically grouped into JSON arrays.
/// Length-delimited fields use a clean heuristic: printable UTF-8 text is emitted as a JSON
/// string, valid nested Protobuf messages are decoded recursively, and opaque binary payloads
/// are rendered as `"base64:<encoded>"`.
pub fn decode_schemaless(input: &[u8]) -> Result<Value, CodecError> {
    decode_message_inner(input, 0)
}

fn decode_message_inner(input: &[u8], depth: usize) -> Result<Value, CodecError> {
    if depth > MAX_NESTING_DEPTH {
        return Err(CodecError::ProtobufDecode(
            "maximum protobuf nesting depth exceeded".into(),
        ));
    }

    let mut pos = 0;
    let mut fields: BTreeMap<u32, Vec<Value>> = BTreeMap::new();

    while pos < input.len() {
        let tag = read_varint(input, &mut pos)?;
        let wire_type = (tag & 0x07) as u8;
        let field_number_u64 = tag >> 3;
        if field_number_u64 == 0 || field_number_u64 > u64::from(MAX_PROTO_FIELD_NUMBER) {
            return Err(CodecError::ProtobufDecode(format!(
                "invalid protobuf field number: {field_number_u64}"
            )));
        }
        let field_number = field_number_u64 as u32;

        let val = match wire_type {
            // Varint
            0 => {
                let v = read_varint(input, &mut pos)?;
                Value::Number(Number::from(v))
            }
            // 64-bit fixed
            1 => {
                if pos + 8 > input.len() {
                    return Err(CodecError::ProtobufDecode("truncated fixed64 field".into()));
                }
                let raw = u64::from_le_bytes(input[pos..pos + 8].try_into().unwrap());
                pos += 8;
                decode_fixed64(raw)
            }
            // Length-delimited (string / nested message / bytes / packed repeated)
            2 => {
                let len = read_varint(input, &mut pos)? as usize;
                let end = pos
                    .checked_add(len)
                    .ok_or_else(|| CodecError::ProtobufDecode("length overflow".into()))?;
                if end > input.len() {
                    return Err(CodecError::ProtobufDecode(
                        "truncated length-delimited field".into(),
                    ));
                }
                let slice = &input[pos..end];
                pos = end;
                decode_length_delimited(slice, depth)
            }
            // Start group (deprecated proto2)
            3 => decode_group(input, &mut pos, field_number, depth + 1)?,
            // End group without matching start group
            4 => {
                return Err(CodecError::ProtobufDecode(format!(
                    "unexpected end-group tag for field {field_number}"
                )));
            }
            // 32-bit fixed
            5 => {
                if pos + 4 > input.len() {
                    return Err(CodecError::ProtobufDecode("truncated fixed32 field".into()));
                }
                let raw = u32::from_le_bytes(input[pos..pos + 4].try_into().unwrap());
                pos += 4;
                decode_fixed32(raw)
            }
            other => {
                return Err(CodecError::ProtobufDecode(format!(
                    "unknown protobuf wire type: {other}"
                )));
            }
        };

        fields.entry(field_number).or_default().push(val);
    }

    Ok(fields_to_json_object(fields))
}

fn decode_group(
    input: &[u8],
    pos: &mut usize,
    group_field: u32,
    depth: usize,
) -> Result<Value, CodecError> {
    if depth > MAX_NESTING_DEPTH {
        return Err(CodecError::ProtobufDecode(
            "maximum protobuf nesting depth exceeded".into(),
        ));
    }
    let mut fields: BTreeMap<u32, Vec<Value>> = BTreeMap::new();
    while *pos < input.len() {
        let tag = read_varint(input, pos)?;
        let wire_type = (tag & 0x07) as u8;
        let field_number_u64 = tag >> 3;
        if field_number_u64 == 0 || field_number_u64 > u64::from(MAX_PROTO_FIELD_NUMBER) {
            return Err(CodecError::ProtobufDecode(format!(
                "invalid protobuf field number in group: {field_number_u64}"
            )));
        }
        let field_number = field_number_u64 as u32;

        if wire_type == 4 {
            if field_number == group_field {
                return Ok(fields_to_json_object(fields));
            }
            return Err(CodecError::ProtobufDecode(format!(
                "mismatched end-group tag: expected {group_field}, got {field_number}"
            )));
        }

        let val = match wire_type {
            0 => Value::Number(Number::from(read_varint(input, pos)?)),
            1 => {
                if *pos + 8 > input.len() {
                    return Err(CodecError::ProtobufDecode("truncated fixed64".into()));
                }
                let raw = u64::from_le_bytes(input[*pos..*pos + 8].try_into().unwrap());
                *pos += 8;
                decode_fixed64(raw)
            }
            2 => {
                let len = read_varint(input, pos)? as usize;
                let end = (*pos)
                    .checked_add(len)
                    .ok_or_else(|| CodecError::ProtobufDecode("length overflow".into()))?;
                if end > input.len() {
                    return Err(CodecError::ProtobufDecode(
                        "truncated length-delimited field".into(),
                    ));
                }
                let slice = &input[*pos..end];
                *pos = end;
                decode_length_delimited(slice, depth)
            }
            3 => decode_group(input, pos, field_number, depth + 1)?,
            5 => {
                if *pos + 4 > input.len() {
                    return Err(CodecError::ProtobufDecode("truncated fixed32".into()));
                }
                let raw = u32::from_le_bytes(input[*pos..*pos + 4].try_into().unwrap());
                *pos += 4;
                decode_fixed32(raw)
            }
            other => {
                return Err(CodecError::ProtobufDecode(format!(
                    "unknown protobuf wire type: {other}"
                )));
            }
        };

        fields.entry(field_number).or_default().push(val);
    }

    Err(CodecError::ProtobufDecode(format!(
        "unterminated group for field {group_field}"
    )))
}

fn decode_length_delimited(slice: &[u8], depth: usize) -> Value {
    if slice.is_empty() {
        return Value::String(String::new());
    }

    // Prefer printable UTF-8 text when every character is a human-readable string character.
    if let Ok(s) = std::str::from_utf8(slice)
        && is_likely_printable_text(s)
    {
        return Value::String(s.to_owned());
    }

    // Otherwise attempt recursive nested Protobuf message decoding.
    if depth < MAX_NESTING_DEPTH
        && let Ok(Value::Object(map)) = decode_message_inner(slice, depth + 1)
        && !map.is_empty()
    {
        return Value::Object(map);
    }

    // Fallback to base64-prefixed string for opaque binary data.
    let encoded = base64::engine::general_purpose::STANDARD.encode(slice);
    Value::String(format!("base64:{encoded}"))
}

fn is_likely_printable_text(s: &str) -> bool {
    !s.is_empty()
        && s.chars()
            .all(|c| !c.is_control() || matches!(c, '\n' | '\r' | '\t'))
}

fn decode_fixed64(raw: u64) -> Value {
    // Emit integer directly; floats/doubles without schema are ambiguous with timestamps/IDs,
    // so u64 preserves exact wire bits.
    Value::Number(Number::from(raw))
}

fn decode_fixed32(raw: u32) -> Value {
    Value::Number(Number::from(raw))
}

fn fields_to_json_object(fields: BTreeMap<u32, Vec<Value>>) -> Value {
    let mut map = Map::with_capacity(fields.len());
    for (num, mut values) in fields {
        let key = format!("field_{num}");
        let entry = if values.len() == 1 {
            values.pop().unwrap()
        } else {
            Value::Array(values)
        };
        map.insert(key, entry);
    }
    Value::Object(map)
}

fn read_varint(input: &[u8], pos: &mut usize) -> Result<u64, CodecError> {
    let mut result: u64 = 0;
    let mut shift: u32 = 0;
    for _ in 0..10 {
        if *pos >= input.len() {
            return Err(CodecError::ProtobufDecode(
                "unexpected EOF in varint".into(),
            ));
        }
        let byte = input[*pos];
        *pos += 1;
        if shift == 63 && byte > 1 {
            return Err(CodecError::ProtobufDecode("varint overflow".into()));
        }
        result |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(result);
        }
        shift += 7;
    }
    Err(CodecError::ProtobufDecode(
        "varint exceeded 10 bytes".into(),
    ))
}
