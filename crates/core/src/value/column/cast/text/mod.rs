// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Display;

use arrow_array::{Array, ArrayRef, BooleanArray, LargeBinaryArray};
use arrow_schema::FieldRef;
use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::LazyFragment,
	value::{
		Value,
		blob::Blob,
		column_view::{ColumnView, ViewData},
		container::{
			decimal_array::decimals,
			temporal_array::{dates, datetimes, durations, times},
			uuid_array::{identityids, uuid4s, uuid7s},
			wide_int_array::wides,
		},
		identity::IdentityId,
		is::{IsNumber, IsTemporal, IsUuid},
		value_type::ValueType,
	},
};

use super::error::CastError;
use crate::value::column::{builder::ColumnBuilder, factory::utf8};

pub fn to_text(data: &ColumnView, lazy_fragment: impl LazyFragment) -> Result<(FieldRef, ArrayRef), ValueError> {
	let name = data.field.name();
	match &data.data {
		ViewData::Blob {
			container,
			..
		} => from_blob(container, name, lazy_fragment),
		ViewData::Bool(container) => from_bool(container, name),
		ViewData::Int8(container) => from_number(container.values(), name),
		ViewData::Int16(container) => from_number(container.values(), name),
		ViewData::Int32(container) => from_number(container.values(), name),
		ViewData::Int64(container) => from_number(container.values(), name),
		ViewData::Int128(container) => from_number(&wides::<i128>(container), name),
		ViewData::Uint8(container) => from_number(container.values(), name),
		ViewData::Uint16(container) => from_number(container.values(), name),
		ViewData::Uint32(container) => from_number(container.values(), name),
		ViewData::Uint64(container) => from_number(container.values(), name),
		ViewData::Uint128(container) => from_number(&wides::<u128>(container), name),
		ViewData::Float32(container) => from_number(container.values(), name),
		ViewData::Float64(container) => from_number(container.values(), name),
		ViewData::Decimal(container) => from_number(&decimals(container), name),
		ViewData::Date(container) => from_temporal(dates(container), name),
		ViewData::DateTime(container) => from_temporal(datetimes(container), name),
		ViewData::Time(container) => from_temporal(times(container), name),
		ViewData::Duration(container) => from_temporal(durations(container), name),
		ViewData::Uuid4(container) => from_uuid(uuid4s(container), name),
		ViewData::Uuid7(container) => from_uuid(uuid7s(container), name),
		ViewData::IdentityId(container) => from_identityid(identityids(container), name),
		ViewData::Enum {
			container,
			..
		} => Ok(utf8(name, container.iter().map(Option::unwrap_or_default))),
		_ => {
			let from = data.get_type();
			Err(TypeError::UnsupportedCast {
				from,
				to: ValueType::Utf8,
				fragment: lazy_fragment.fragment(),
			}
			.into())
		}
	}
}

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
		Value::Enum(v) => v.variant.clone(),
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

#[inline]
pub fn from_blob(
	container: &LargeBinaryArray,
	name: &str,
	lazy_fragment: impl LazyFragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let mut out = ColumnBuilder::with_capacity(ValueType::Utf8, container.len());
	for idx in 0..container.len() {
		out.push(blob_to_text(container.value(idx), &lazy_fragment)?);
	}
	Ok(out.finish(name))
}

#[inline]
fn from_bool(container: &BooleanArray, name: &str) -> Result<(FieldRef, ArrayRef), ValueError> {
	let mut out = ColumnBuilder::with_capacity(ValueType::Utf8, container.len());
	for idx in 0..container.len() {
		if container.is_valid(idx) {
			out.push::<String>(display_text(container.value(idx)));
		} else {
			out.push_none();
		}
	}
	Ok(out.finish(name))
}

#[inline]
fn from_number<T>(container: &[T], name: &str) -> Result<(FieldRef, ArrayRef), ValueError>
where
	T: Display + IsNumber,
{
	let mut out = ColumnBuilder::with_capacity(ValueType::Utf8, container.len());
	for value in container {
		out.push::<String>(display_text(value));
	}
	Ok(out.finish(name))
}

#[inline]
fn from_temporal<T>(container: &[T], name: &str) -> Result<(FieldRef, ArrayRef), ValueError>
where
	T: Display + IsTemporal,
{
	let mut out = ColumnBuilder::with_capacity(ValueType::Utf8, container.len());
	for value in container {
		out.push::<String>(display_text(value));
	}
	Ok(out.finish(name))
}

#[inline]
fn from_uuid<T>(container: &[T], name: &str) -> Result<(FieldRef, ArrayRef), ValueError>
where
	T: Display + IsUuid,
{
	let mut out = ColumnBuilder::with_capacity(ValueType::Utf8, container.len());
	for value in container {
		out.push::<String>(display_text(value));
	}
	Ok(out.finish(name))
}

#[inline]
fn from_identityid(container: &[IdentityId], name: &str) -> Result<(FieldRef, ArrayRef), ValueError> {
	let mut out = ColumnBuilder::with_capacity(ValueType::Utf8, container.len());
	for value in container {
		out.push::<String>(display_text(value));
	}
	Ok(out.finish(name))
}

#[cfg(test)]
pub mod tests;
