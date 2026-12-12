// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::Value;

pub trait AsString {
	fn as_string(&self) -> String;
}

impl AsString for Value {
	fn as_string(&self) -> String {
		match self {
			Value::None {
				..
			} => "none".to_string(),
			Value::Bool(b) => b.to_string(),
			Value::Float32(f) => f.to_string(),
			Value::Float64(f) => f.to_string(),
			Value::Int8(i) => i.to_string(),
			Value::Int16(i) => i.to_string(),
			Value::Int32(i) => i.to_string(),
			Value::Int64(i) => i.to_string(),
			Value::Int128(i) => i.to_string(),
			Value::Utf8(s) => s.clone(),
			Value::Enum(value, _) => value.variant.clone(),
			Value::Uint8(u) => u.to_string(),
			Value::Uint16(u) => u.to_string(),
			Value::Uint32(u) => u.to_string(),
			Value::Uint64(u) => u.to_string(),
			Value::Uint128(u) => u.to_string(),
			Value::Date(d) => d.to_string(),
			Value::DateTime(dt) => dt.to_string(),
			Value::Time(t) => t.to_string(),
			Value::Duration(i) => i.to_string(),
			Value::IdentityId(id) => id.to_string(),
			Value::Uuid4(u) => u.to_string(),
			Value::Uuid7(u) => u.to_string(),
			Value::Blob(b) => b.to_string(),
			Value::Decimal(bd) => bd.to_string(),
			Value::DictionaryId(id, _) => id.to_string(),
			Value::Type(t) => t.to_string(),
			Value::Any(v) => v.as_string(),
			Value::List(items, _) => {
				let inner: Vec<String> = items.iter().map(|v| v.as_string()).collect();
				format!("[{}]", inner.join(", "))
			}
			Value::Tuple(items, _) => {
				let inner: Vec<String> = items.iter().map(|v| v.as_string()).collect();
				format!("({})", inner.join(", "))
			}
			Value::Record(fields, _) => {
				let inner: Vec<String> =
					fields.iter().map(|(k, v)| format!("{}: {}", k, v.as_string())).collect();
				format!("{{{}}}", inner.join(", "))
			}
			Value::Digest(_) => self.to_string(),
		}
	}
}

impl Value {
	pub fn as_string(&self) -> String {
		AsString::as_string(self)
	}
}
