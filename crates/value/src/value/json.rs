// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde_json::{Map, Value as JsonValue};

use super::Value;
use crate::util::hex::encode;

impl Value {
	pub fn to_json_value(&self) -> JsonValue {
		match self {
			Value::None {
				..
			} => JsonValue::Null,
			Value::Bool(b) => JsonValue::Bool(*b),
			Value::Int8(i) => JsonValue::String(i.to_string()),
			Value::Int16(i) => JsonValue::String(i.to_string()),
			Value::Int32(i) => JsonValue::String(i.to_string()),
			Value::Int64(i) => JsonValue::String(i.to_string()),
			Value::Int128(i) => JsonValue::String(i.to_string()),
			Value::Uint8(u) => JsonValue::String(u.to_string()),
			Value::Uint16(u) => JsonValue::String(u.to_string()),
			Value::Uint32(u) => JsonValue::String(u.to_string()),
			Value::Uint64(u) => JsonValue::String(u.to_string()),
			Value::Uint128(u) => JsonValue::String(u.to_string()),
			Value::Float32(f) => {
				let v: f32 = **f;
				if v.is_finite() {
					JsonValue::String(f.to_string())
				} else {
					JsonValue::Null
				}
			}
			Value::Float64(f) => {
				let v: f64 = **f;
				if v.is_finite() {
					JsonValue::String(f.to_string())
				} else {
					JsonValue::Null
				}
			}
			Value::Utf8(s) => JsonValue::String(s.clone()),
			Value::Enum(value, _) => JsonValue::String(value.variant.clone()),
			Value::Decimal(d) => JsonValue::String(d.to_string()),
			Value::Uuid4(u) => JsonValue::String(u.to_string()),
			Value::Uuid7(u) => JsonValue::String(u.to_string()),
			Value::IdentityId(id) => JsonValue::String(id.to_string()),
			Value::Date(d) => JsonValue::String(d.to_string()),
			Value::DateTime(dt) => JsonValue::String(dt.to_string()),
			Value::Time(t) => JsonValue::String(t.to_string()),
			Value::Duration(d) => JsonValue::String(d.to_iso_string()),
			Value::Blob(b) => JsonValue::String(b.to_string()),
			Value::DictionaryId(id, _) => JsonValue::String(id.to_string()),
			Value::Type(t) => JsonValue::String(t.to_string()),
			Value::Any(v) => v.to_json_value(),
			Value::List(items, _) => JsonValue::Array(items.iter().map(|v| v.to_json_value()).collect()),
			Value::Record(fields, _) => {
				let map: Map<String, JsonValue> =
					fields.iter().map(|(k, v)| (k.clone(), v.to_json_value())).collect();
				JsonValue::Object(map)
			}
			Value::Tuple(items, _) => JsonValue::Array(items.iter().map(|v| v.to_json_value()).collect()),
			Value::Digest(digest) => JsonValue::String(format!("0x{}", encode(&digest.encode()))),
		}
	}
}
