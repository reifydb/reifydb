// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::Value;

use crate::error::RenderError;

pub fn render_value(value: &Value) -> Result<String, RenderError> {
	match value {
		Value::None {
			..
		} => Ok("none".to_string()),
		Value::Bool(b) => Ok(if *b {
			"true"
		} else {
			"false"
		}
		.to_string()),
		Value::Float32(f) => {
			if f.value().is_finite() {
				Ok(f.to_string())
			} else {
				Err(RenderError::NonFiniteFloat)
			}
		}
		Value::Float64(f) => {
			if f.value().is_finite() {
				Ok(f.to_string())
			} else {
				Err(RenderError::NonFiniteFloat)
			}
		}
		Value::Int8(v) => Ok(v.to_string()),
		Value::Int16(v) => Ok(v.to_string()),
		Value::Int32(v) => Ok(v.to_string()),
		Value::Int64(v) => Ok(v.to_string()),
		Value::Int128(v) => Ok(v.to_string()),
		Value::Uint8(v) => Ok(v.to_string()),
		Value::Uint16(v) => Ok(v.to_string()),
		Value::Uint32(v) => Ok(v.to_string()),
		Value::Uint64(v) => Ok(v.to_string()),
		Value::Uint128(v) => Ok(v.to_string()),
		Value::Decimal(d) => Ok(format!("'{}'", d)),
		Value::Utf8(s) => render_text(s),
		Value::Date(d) => Ok(format!("@{}", d)),
		Value::Time(t) => Ok(format!("@{}", t)),
		Value::DateTime(dt) => Ok(format!("@{}", dt)),
		Value::Duration(dur) => Ok(format!("@{}", dur.to_iso_string())),
		Value::Blob(b) => {
			let display = b.to_string();
			let hex = display.strip_prefix("0x").unwrap_or(&display);
			Ok(format!("blob::hex('{}')", hex))
		}
		Value::Uuid4(u) => Ok(format!("'{}'", u)),
		Value::Uuid7(u) => Ok(format!("'{}'", u)),
		Value::IdentityId(id) => Ok(format!("'{}'", id)),
		Value::DictionaryId(..) => Err(RenderError::Unsupported("DictionaryId")),
		Value::Any(_) => Err(RenderError::Unsupported("Any")),
		Value::Type(_) => Err(RenderError::Unsupported("Type")),
		Value::List(..) => Err(RenderError::Unsupported("List")),
		Value::Record(..) => Err(RenderError::Unsupported("Record")),
		Value::Tuple(..) => Err(RenderError::Unsupported("Tuple")),
		Value::Digest(_) => Err(RenderError::Unsupported("Digest")),
		Value::Enum(..) => Err(RenderError::Unsupported("Enum")),
	}
}

pub fn render_text(s: &str) -> Result<String, RenderError> {
	let has_single = s.contains('\'');
	let has_double = s.contains('"');
	if has_single && has_double {
		return Err(RenderError::UnrepresentableText);
	}
	if has_single {
		Ok(format!("\"{}\"", s))
	} else {
		Ok(format!("'{}'", s))
	}
}

#[cfg(test)]
mod tests;
