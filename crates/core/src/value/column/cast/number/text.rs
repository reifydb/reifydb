// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef};
use arrow_schema::FieldRef;
use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::{Fragment, LazyFragment},
	value::{
		column_view::{ColumnView, ViewData},
		decimal::parse::parse_decimal,
		number::parse::{parse_float, parse_primitive_int, parse_primitive_uint},
		value_type::ValueType,
	},
};

use crate::value::column::{
	builder::ColumnBuilder,
	cast::{convert::Convert, error::CastError, number::fit::push_fitted},
};
macro_rules! parse_and_push {
	(parse_int, $ty:ty, $target_type:expr, $out:expr, $temp_fragment:expr, $base_fragment:expr) => {{
		let result = parse_primitive_int::<$ty>($temp_fragment.clone()).map_err(|mut e| {
			e.0.with_fragment($base_fragment.clone());
			ValueError::from(CastError::InvalidNumber {
				fragment: $base_fragment.clone(),
				target: $target_type,
				cause: e.diagnostic(),
			})
		})?;
		$out.push::<$ty>(result);
	}};
	(parse_uint, $ty:ty, $target_type:expr, $out:expr, $temp_fragment:expr, $base_fragment:expr) => {{
		let result = parse_primitive_uint::<$ty>($temp_fragment.clone()).map_err(|mut e| {
			e.0.with_fragment($base_fragment.clone());
			ValueError::from(CastError::InvalidNumber {
				fragment: $base_fragment.clone(),
				target: $target_type,
				cause: e.diagnostic(),
			})
		})?;
		$out.push::<$ty>(result);
	}};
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
			let base_fragment = lazy_fragment.fragment();
			let mut out = ColumnBuilder::with_capacity(target.clone(), container.len());
			for idx in 0..container.len() {
				if container.is_valid(idx) {
					let val = container.value(idx);
					let temp_fragment = Fragment::internal(val);

					match target.clone() {
						ValueType::Int8 => {
							parse_and_push!(
								parse_int,
								i8,
								ValueType::Int8,
								out,
								temp_fragment,
								base_fragment
							)
						}
						ValueType::Int16 => {
							parse_and_push!(
								parse_int,
								i16,
								ValueType::Int16,
								out,
								temp_fragment,
								base_fragment
							)
						}
						ValueType::Int32 => {
							parse_and_push!(
								parse_int,
								i32,
								ValueType::Int32,
								out,
								temp_fragment,
								base_fragment
							)
						}
						ValueType::Int64 => {
							parse_and_push!(
								parse_int,
								i64,
								ValueType::Int64,
								out,
								temp_fragment,
								base_fragment
							)
						}
						ValueType::Int128 => {
							parse_and_push!(
								parse_int,
								i128,
								ValueType::Int128,
								out,
								temp_fragment,
								base_fragment
							)
						}
						ValueType::Uint8 => {
							parse_and_push!(
								parse_uint,
								u8,
								ValueType::Uint8,
								out,
								temp_fragment,
								base_fragment
							)
						}
						ValueType::Uint16 => {
							parse_and_push!(
								parse_uint,
								u16,
								ValueType::Uint16,
								out,
								temp_fragment,
								base_fragment
							)
						}
						ValueType::Uint32 => {
							parse_and_push!(
								parse_uint,
								u32,
								ValueType::Uint32,
								out,
								temp_fragment,
								base_fragment
							)
						}
						ValueType::Uint64 => {
							parse_and_push!(
								parse_uint,
								u64,
								ValueType::Uint64,
								out,
								temp_fragment,
								base_fragment
							)
						}
						ValueType::Uint128 => {
							parse_and_push!(
								parse_uint,
								u128,
								ValueType::Uint128,
								out,
								temp_fragment,
								base_fragment
							)
						}
						_ => {
							let from = data.get_type();
							return Err(TypeError::UnsupportedCast {
								from,
								to: target,
								fragment: base_fragment.clone(),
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
		let base_fragment = lazy_fragment.fragment();
		let mut out = ColumnBuilder::with_capacity(target.clone(), container.len());
		for idx in 0..container.len() {
			if container.is_valid(idx) {
				let val = container.value(idx);

				let temp_fragment = Fragment::internal(val);

				match target.clone() {
					ValueType::Float32 => out.push::<f32>(
						parse_float::<f32>(temp_fragment.clone()).map_err(|mut e| {
							e.0.with_fragment(base_fragment.clone());
							ValueError::from(CastError::InvalidNumber {
								fragment: base_fragment.clone(),
								target: ValueType::Float32,
								cause: e.diagnostic(),
							})
						})?,
					),

					ValueType::Float64 => out.push::<f64>(
						parse_float::<f64>(temp_fragment).map_err(|mut e| {
							e.0.with_fragment(base_fragment.clone());
							ValueError::from(CastError::InvalidNumber {
								fragment: base_fragment.clone(),
								target: ValueType::Float64,
								cause: e.diagnostic(),
							})
						})?,
					),
					_ => {
						let from = column_data.get_type();
						return Err(TypeError::UnsupportedCast {
							from,
							to: target,
							fragment: base_fragment.clone(),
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
		let base_fragment = lazy_fragment.fragment();
		let mut out = ColumnBuilder::with_capacity(target.clone(), container.len());
		for idx in 0..container.len() {
			if container.is_valid(idx) {
				let val = container.value(idx);
				let temp_fragment = Fragment::internal(val);

				let result = parse_decimal(temp_fragment.clone()).map_err(|mut e| {
					e.0.with_fragment(base_fragment.clone());
					ValueError::from(CastError::InvalidNumber {
						fragment: base_fragment.clone(),
						target: target.clone(),
						cause: e.diagnostic(),
					})
				})?;
				push_fitted(&ctx, &mut out, result, &target, base_fragment.clone())?;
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
