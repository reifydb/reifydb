// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef};
use arrow_schema::FieldRef;
use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::LazyFragment,
	value::{
		column_view::{ColumnView, ViewData},
		value_type::ValueType,
	},
};

use crate::value::{
	cast::{convert::Convert, number::bool_to_number},
	column::{
		builder::ColumnBuilder,
		cast::number::{
			numeric::number_to_number,
			text::{text_to_decimal, text_to_float, text_to_integer},
		},
		nulls::{split_nulls, with_nulls},
	},
};
mod fit;
pub(crate) mod numeric;
mod text;

pub fn to_number(
	ctx: impl Convert,
	data: &ColumnView,
	target: ValueType,
	lazy_fragment: impl LazyFragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	if !target.is_number() {
		let from = data.get_type();
		return Err(TypeError::UnsupportedCast {
			from,
			to: target,
			fragment: lazy_fragment.fragment(),
		}
		.into());
	}

	if data.get_type().is_number() {
		return number_to_number(data, target, ctx, lazy_fragment);
	}

	if data.is_bool() {
		return boolean_to_number(data, target, ctx, lazy_fragment);
	}

	if data.is_utf8() {
		return match &target {
			ValueType::Float32 | ValueType::Float64 => text_to_float(data, target, lazy_fragment),
			ValueType::Decimal {
				..
			} => text_to_decimal(data, target, ctx, lazy_fragment),
			_ => text_to_integer(data, target, lazy_fragment),
		};
	}

	let from = data.get_type();
	Err(TypeError::UnsupportedCast {
		from,
		to: target,
		fragment: lazy_fragment.fragment(),
	}
	.into())
}

fn boolean_to_number(
	data: &ColumnView,
	target: ValueType,
	ctx: impl Convert,
	lazy_fragment: impl LazyFragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	if !matches!(target, ValueType::Decimal { .. }) {
		return boolean_to_primitive(data, target, lazy_fragment);
	}
	let (ones, nulls) = split_nulls(boolean_to_primitive(data, ValueType::Int8, || lazy_fragment.fragment())?)?;
	let cast = number_to_number(&ColumnView::try_from(&ones)?, target, ctx, lazy_fragment)?;
	match nulls {
		Some(nulls) => with_nulls(cast, nulls),
		None => Ok(cast),
	}
}

fn boolean_to_primitive(
	data: &ColumnView,
	target: ValueType,
	lazy_fragment: impl LazyFragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	macro_rules! boolean_to_number {
		($target_ty:ty) => {{
			|out: &mut ColumnBuilder, val: bool| out.push::<$target_ty>(bool_to_number::<$target_ty>(val))
		}};
	}

	match &data.data {
		ViewData::Bool(container) => {
			let converter = match &target {
				ValueType::Int8 => boolean_to_number!(i8),
				ValueType::Int16 => {
					boolean_to_number!(i16)
				}
				ValueType::Int32 => {
					boolean_to_number!(i32)
				}
				ValueType::Int64 => {
					boolean_to_number!(i64)
				}
				ValueType::Int128 => {
					boolean_to_number!(i128)
				}
				ValueType::Uint8 => boolean_to_number!(u8),
				ValueType::Uint16 => {
					boolean_to_number!(u16)
				}
				ValueType::Uint32 => {
					boolean_to_number!(u32)
				}
				ValueType::Uint64 => {
					boolean_to_number!(u64)
				}
				ValueType::Uint128 => {
					boolean_to_number!(u128)
				}
				ValueType::Float32 => {
					boolean_to_number!(f32)
				}
				ValueType::Float64 => {
					boolean_to_number!(f64)
				}
				_ => {
					let from = data.get_type();
					return Err(TypeError::UnsupportedCast {
						from,
						to: target,
						fragment: lazy_fragment.fragment(),
					}
					.into());
				}
			};

			let mut out = ColumnBuilder::with_capacity(target, container.len());
			for idx in 0..container.len() {
				if container.is_valid(idx) {
					let val = container.value(idx);
					converter(&mut out, val);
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

#[cfg(test)]
pub mod tests;
