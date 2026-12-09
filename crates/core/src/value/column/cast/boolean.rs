// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Display, sync::Arc};

use arrow_array::{Array, ArrayRef, LargeStringArray};
use arrow_schema::FieldRef;
use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::{Fragment, LazyFragment},
	value::{
		Value,
		boolean::parse::parse_bool,
		column_view::{ColumnView, ViewData},
		container::wide_int_array::wides,
		value_type::ValueType,
	},
};

use crate::value::column::builder::ColumnBuilder;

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

pub(crate) fn value_to_bool(value: &Value, lazy_fragment: &impl LazyFragment) -> Result<Value, ValueError> {
	let cast = match value {
		Value::Int8(v) => int8_to_bool(*v, lazy_fragment),
		Value::Int16(v) => int16_to_bool(*v, lazy_fragment),
		Value::Int32(v) => int32_to_bool(*v, lazy_fragment),
		Value::Int64(v) => int64_to_bool(*v, lazy_fragment),
		Value::Int128(v) => int128_to_bool(*v, lazy_fragment),
		Value::Uint8(v) => uint8_to_bool(*v, lazy_fragment),
		Value::Uint16(v) => uint16_to_bool(*v, lazy_fragment),
		Value::Uint32(v) => uint32_to_bool(*v, lazy_fragment),
		Value::Uint64(v) => uint64_to_bool(*v, lazy_fragment),
		Value::Uint128(v) => uint128_to_bool(*v, lazy_fragment),
		Value::Float32(v) => float32_to_bool(v.value(), lazy_fragment),
		Value::Float64(v) => float64_to_bool(v.value(), lazy_fragment),
		Value::Utf8(text) => text_to_bool(text, lazy_fragment),
		_ => Err(TypeError::UnsupportedCast {
			from: value.get_type(),
			to: ValueType::Bool,
			fragment: lazy_fragment.fragment(),
		}
		.into()),
	};
	cast.map(Value::Bool)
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

fn invalid_number_boolean(value: impl Display, lazy_fragment: &impl LazyFragment) -> ValueError {
	let base_fragment = lazy_fragment.fragment();
	let error_fragment = Fragment::Statement {
		text: Arc::from(value.to_string()),
		line: base_fragment.line(),
		column: base_fragment.column(),
	};
	TypeError::InvalidNumberBoolean {
		fragment: error_fragment,
	}
	.into()
}

macro_rules! impl_integer_to_bool {
	($fn_name:ident, $type:ty) => {
		pub(crate) fn $fn_name(value: $type, lazy_fragment: &impl LazyFragment) -> Result<bool, ValueError> {
			match value {
				0 => Ok(false),
				1 => Ok(true),
				_ => Err(invalid_number_boolean(value, lazy_fragment)),
			}
		}
	};
}

macro_rules! impl_float_to_bool {
	($fn_name:ident, $type:ty) => {
		pub(crate) fn $fn_name(value: $type, lazy_fragment: &impl LazyFragment) -> Result<bool, ValueError> {
			if value == 0.0 {
				Ok(false)
			} else if value == 1.0 {
				Ok(true)
			} else {
				Err(invalid_number_boolean(value, lazy_fragment))
			}
		}
	};
}

impl_integer_to_bool!(int8_to_bool, i8);
impl_integer_to_bool!(int16_to_bool, i16);
impl_integer_to_bool!(int32_to_bool, i32);
impl_integer_to_bool!(int64_to_bool, i64);
impl_integer_to_bool!(int128_to_bool, i128);
impl_integer_to_bool!(uint8_to_bool, u8);
impl_integer_to_bool!(uint16_to_bool, u16);
impl_integer_to_bool!(uint32_to_bool, u32);
impl_integer_to_bool!(uint64_to_bool, u64);
impl_integer_to_bool!(uint128_to_bool, u128);
impl_float_to_bool!(float32_to_bool, f32);
impl_float_to_bool!(float64_to_bool, f64);

pub(crate) fn text_to_bool(text: &str, lazy_fragment: &impl LazyFragment) -> Result<bool, ValueError> {
	parse_bool(Fragment::internal(text)).map_err(|mut e| {
		e.0.with_fragment(lazy_fragment.fragment());
		e
	})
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
