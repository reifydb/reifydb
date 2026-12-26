// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::{self, Write};

use reifydb_value::{util::bounded_text::BoundedText, value::Value};

pub(crate) fn write_scalar(out: &mut BoundedText, value: &Value) -> fmt::Result {
	match value {
		Value::None {
			..
		} => out.write_str("null"),
		Value::Bool(_)
		| Value::Int8(_)
		| Value::Int16(_)
		| Value::Int32(_)
		| Value::Int64(_)
		| Value::Int128(_)
		| Value::Uint8(_)
		| Value::Uint16(_)
		| Value::Uint32(_)
		| Value::Uint64(_)
		| Value::Uint128(_)
		| Value::Decimal(_) => write!(out, "{value}"),
		Value::Float32(f) => write!(out, "{f}"),
		Value::Float64(f) => write!(out, "{f}"),
		Value::Utf8(text) => write_text(out, text),
		Value::Enum(variant, _) => write_text(out, &variant.variant),
		Value::Duration(d) => write!(out, "\"{}\"", d.to_iso_string()),
		Value::DictionaryId(id, _) => write!(out, "\"{id}\""),
		_ => write!(out, "\"{value}\""),
	}
}

pub(crate) fn write_text(out: &mut BoundedText, text: &str) -> fmt::Result {
	out.write_char('"')?;
	for part in text.split_inclusive(['\\', '"']) {
		match part.strip_suffix(['\\', '"']) {
			Some(plain) => write!(out, "{plain}\\{}", &part[plain.len()..])?,
			None => out.write_str(part)?,
		}
	}
	out.write_char('"')
}
