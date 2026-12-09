// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef};
use arrow_schema::FieldRef;
use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::{Fragment, LazyFragment},
	value::{
		column_view::{ColumnView, ViewData},
		decimal::{Decimal, parse::parse_decimal},
		is::{IsFloat, IsInt, IsUint},
		number::parse::{parse_float, parse_primitive_int, parse_primitive_uint},
		value_type::ValueType,
	},
};

use crate::value::column::{
	builder::ColumnBuilder,
	cast::{convert::Convert, error::CastError, number::fit::fit_one},
};

fn invalid_number(mut e: ValueError, target: ValueType, lazy_fragment: &impl LazyFragment) -> ValueError {
	let base_fragment = lazy_fragment.fragment();
	e.0.with_fragment(base_fragment.clone());
	ValueError::from(CastError::InvalidNumber {
		fragment: base_fragment,
		target,
		cause: e.diagnostic(),
	})
}

pub(crate) fn int_of_text<T>(text: &str, target: ValueType, lazy_fragment: &impl LazyFragment) -> Result<T, ValueError>
where
	T: IsInt + 'static,
{
	parse_primitive_int::<T>(Fragment::internal(text)).map_err(|e| invalid_number(e, target, lazy_fragment))
}

pub(crate) fn uint_of_text<T>(
	text: &str,
	target: ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<T, ValueError>
where
	T: IsUint + 'static,
{
	parse_primitive_uint::<T>(Fragment::internal(text)).map_err(|e| invalid_number(e, target, lazy_fragment))
}

pub(crate) fn float_of_text<T>(
	text: &str,
	target: ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<T, ValueError>
where
	T: IsFloat + 'static,
{
	parse_float::<T>(Fragment::internal(text)).map_err(|e| invalid_number(e, target, lazy_fragment))
}

pub(crate) fn decimal_of_text(
	ctx: &impl Convert,
	text: &str,
	target: &ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<Option<Decimal>, ValueError> {
	let parsed = parse_decimal(Fragment::internal(text))
		.map_err(|e| invalid_number(e, target.clone(), lazy_fragment))?;
	fit_one(ctx, parsed, target, lazy_fragment)
}

pub(crate) fn text_to_integer(
	data: &ColumnView,
	target: ValueType,
	lazy_fragment: impl LazyFragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	match &data.data {
		ViewData::Utf8 {
			container,
			..
		} => {
			let lazy_fragment = &lazy_fragment;
			let mut out = ColumnBuilder::with_capacity(target.clone(), container.len());
			for idx in 0..container.len() {
				if container.is_valid(idx) {
					let val = container.value(idx);
					match target.clone() {
						ValueType::Int8 => {
							out.push::<i8>(int_of_text(val, ValueType::Int8, lazy_fragment)?)
						}
						ValueType::Int16 => {
							out.push::<i16>(int_of_text(val, ValueType::Int16, lazy_fragment)?)
						}
						ValueType::Int32 => {
							out.push::<i32>(int_of_text(val, ValueType::Int32, lazy_fragment)?)
						}
						ValueType::Int64 => {
							out.push::<i64>(int_of_text(val, ValueType::Int64, lazy_fragment)?)
						}
						ValueType::Int128 => out.push::<i128>(int_of_text(
							val,
							ValueType::Int128,
							lazy_fragment,
						)?),
						ValueType::Uint8 => {
							out.push::<u8>(uint_of_text(val, ValueType::Uint8, lazy_fragment)?)
						}
						ValueType::Uint16 => out.push::<u16>(uint_of_text(
							val,
							ValueType::Uint16,
							lazy_fragment,
						)?),
						ValueType::Uint32 => out.push::<u32>(uint_of_text(
							val,
							ValueType::Uint32,
							lazy_fragment,
						)?),
						ValueType::Uint64 => out.push::<u64>(uint_of_text(
							val,
							ValueType::Uint64,
							lazy_fragment,
						)?),
						ValueType::Uint128 => out.push::<u128>(uint_of_text(
							val,
							ValueType::Uint128,
							lazy_fragment,
						)?),
						_ => {
							let from = data.get_type();
							return Err(TypeError::UnsupportedCast {
								from,
								to: target,
								fragment: lazy_fragment.fragment(),
							}
							.into());
						}
					}
				} else {
					out.push_none();
				}
			}
			Ok(out.finish(data.field.name()))
		}
		_ => {
			let from = data.get_type();
			Err(TypeError::UnsupportedCast {
				from,
				to: target,
				fragment: lazy_fragment.fragment(),
			}
			.into())
		}
	}
}

pub(crate) fn text_to_float(
	column_data: &ColumnView,
	target: ValueType,
	lazy_fragment: impl LazyFragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	if let ViewData::Utf8 {
		container,
		..
	} = &column_data.data
	{
		let lazy_fragment = &lazy_fragment;
		let mut out = ColumnBuilder::with_capacity(target.clone(), container.len());
		for idx in 0..container.len() {
			if container.is_valid(idx) {
				let val = container.value(idx);
				match target.clone() {
					ValueType::Float32 => {
						out.push::<f32>(float_of_text(val, ValueType::Float32, lazy_fragment)?)
					}
					ValueType::Float64 => {
						out.push::<f64>(float_of_text(val, ValueType::Float64, lazy_fragment)?)
					}
					_ => {
						let from = column_data.get_type();
						return Err(TypeError::UnsupportedCast {
							from,
							to: target,
							fragment: lazy_fragment.fragment(),
						}
						.into());
					}
				}
			} else {
				out.push_none();
			}
		}
		Ok(out.finish(column_data.field.name()))
	} else {
		let from = column_data.get_type();
		Err(TypeError::UnsupportedCast {
			from,
			to: target,
			fragment: lazy_fragment.fragment(),
		}
		.into())
	}
}

pub(crate) fn text_to_decimal(
	column_data: &ColumnView,
	target: ValueType,
	ctx: impl Convert,
	lazy_fragment: impl LazyFragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	if let ViewData::Utf8 {
		container,
		..
	} = &column_data.data
	{
		let mut out = ColumnBuilder::with_capacity(target.clone(), container.len());
		for idx in 0..container.len() {
			if container.is_valid(idx) {
				match decimal_of_text(&ctx, container.value(idx), &target, &lazy_fragment)? {
					Some(value) => out.push::<Decimal>(value),
					None => out.push_none(),
				}
			} else {
				out.push_none();
			}
		}
		Ok(out.finish(column_data.field.name()))
	} else {
		let from = column_data.get_type();
		Err(TypeError::UnsupportedCast {
			from,
			to: target,
			fragment: lazy_fragment.fragment(),
		}
		.into())
	}
}
