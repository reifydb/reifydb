// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef, LargeStringArray};
use arrow_schema::FieldRef;
use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::LazyFragment,
	value::{
		column_view::{ColumnView, ViewData},
		container::wide_int_array::wides,
		value_type::ValueType,
	},
};

use crate::value::{
	cast::boolean::{
		float32_to_bool, float64_to_bool, int8_to_bool, int16_to_bool, int32_to_bool, int64_to_bool,
		int128_to_bool, text_to_bool, uint8_to_bool, uint16_to_bool, uint32_to_bool, uint64_to_bool,
		uint128_to_bool,
	},
	column::builder::ColumnBuilder,
};

pub fn to_boolean(data: &ColumnView, lazy_fragment: impl LazyFragment) -> Result<(FieldRef, ArrayRef), ValueError> {
	let name = data.field.name();
	let lazy_fragment = &lazy_fragment;
	match &data.data {
		ViewData::Int8(container) => to_bool(container.values(), name, |v| int8_to_bool(v, lazy_fragment)),
		ViewData::Int16(container) => to_bool(container.values(), name, |v| int16_to_bool(v, lazy_fragment)),
		ViewData::Int32(container) => to_bool(container.values(), name, |v| int32_to_bool(v, lazy_fragment)),
		ViewData::Int64(container) => to_bool(container.values(), name, |v| int64_to_bool(v, lazy_fragment)),
		ViewData::Int128(container) => {
			to_bool(&wides::<i128>(container), name, |v| int128_to_bool(v, lazy_fragment))
		}
		ViewData::Uint8(container) => to_bool(container.values(), name, |v| uint8_to_bool(v, lazy_fragment)),
		ViewData::Uint16(container) => to_bool(container.values(), name, |v| uint16_to_bool(v, lazy_fragment)),
		ViewData::Uint32(container) => to_bool(container.values(), name, |v| uint32_to_bool(v, lazy_fragment)),
		ViewData::Uint64(container) => to_bool(container.values(), name, |v| uint64_to_bool(v, lazy_fragment)),
		ViewData::Uint128(container) => {
			to_bool(&wides::<u128>(container), name, |v| uint128_to_bool(v, lazy_fragment))
		}
		ViewData::Float32(container) => to_bool(container.values(), name, |v| float32_to_bool(v, lazy_fragment)),
		ViewData::Float64(container) => to_bool(container.values(), name, |v| float64_to_bool(v, lazy_fragment)),
		ViewData::Utf8 {
			container,
			..
		} => from_utf8(container, name, lazy_fragment),
		_ => {
			let from = data.get_type();
			Err(TypeError::UnsupportedCast {
				from,
				to: ValueType::Bool,
				fragment: lazy_fragment.fragment(),
			}
			.into())
		}
	}
}

fn to_bool<T: Copy>(
	container: &[T],
	name: &str,
	rule: impl Fn(T) -> Result<bool, ValueError>,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let mut out = ColumnBuilder::with_capacity(ValueType::Bool, container.len());
	for &value in container {
		out.push::<bool>(rule(value)?);
	}
	Ok(out.finish(name))
}

fn from_utf8(
	container: &LargeStringArray,
	name: &str,
	lazy_fragment: &impl LazyFragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let mut out = ColumnBuilder::with_capacity(ValueType::Bool, container.len());
	for idx in 0..container.len() {
		if container.is_valid(idx) {
			out.push(text_to_bool(container.value(idx), lazy_fragment)?);
		} else {
			out.push_none();
		}
	}
	Ok(out.finish(name))
}
