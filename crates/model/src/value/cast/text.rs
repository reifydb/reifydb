// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Display;

use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::LazyFragment,
	value::{Value, blob::Blob, value_type::ValueType},
};

use super::error::CastError;

pub(crate) fn value_to_text(value: &Value, lazy_fragment: &impl LazyFragment) -> Result<Value, ValueError> {
	let text = match value {
		Value::Blob(blob) => blob_to_text(blob.as_bytes(), lazy_fragment)?,
		Value::Bool(v) => display_text(v),
		Value::Int8(v) => display_text(v),
		Value::Int16(v) => display_text(v),
		Value::Int32(v) => display_text(v),
		Value::Int64(v) => display_text(v),
		Value::Int128(v) => display_text(v),
		Value::Uint8(v) => display_text(v),
		Value::Uint16(v) => display_text(v),
		Value::Uint32(v) => display_text(v),
		Value::Uint64(v) => display_text(v),
		Value::Uint128(v) => display_text(v),
		Value::Float32(v) => display_text(v.value()),
		Value::Float64(v) => display_text(v.value()),
		Value::Decimal(v) => display_text(v),
		Value::Date(v) => display_text(v),
		Value::DateTime(v) => display_text(v),
		Value::Time(v) => display_text(v),
		Value::Duration(v) => display_text(v),
		Value::Uuid4(v) => display_text(v),
		Value::Uuid7(v) => display_text(v),
		Value::IdentityId(v) => display_text(v),
		Value::Enum(v, _) => v.variant.clone(),
		_ => {
			return Err(TypeError::UnsupportedCast {
				from: value.get_type(),
				to: ValueType::Utf8,
				fragment: lazy_fragment.fragment(),
			}
			.into());
		}
	};
	Ok(Value::Utf8(text))
}

pub(crate) fn blob_to_text(bytes: &[u8], lazy_fragment: &impl LazyFragment) -> Result<String, ValueError> {
	Blob::new(bytes.to_vec()).to_utf8().map_err(|e| {
		CastError::InvalidBlobToUtf8 {
			fragment: lazy_fragment.fragment(),
			cause: e.diagnostic(),
		}
		.into()
	})
}

pub(crate) fn display_text(value: impl Display) -> String {
	value.to_string()
}
