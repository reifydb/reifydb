// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef};
use arrow_schema::FieldRef;
use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::LazyFragment,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		decimal::Decimal,
		into::IntoValue,
		value_type::ValueType,
	},
};

use super::convert::Convert;
use crate::value::column::{
	builder::ColumnBuilder,
	cast::number::{
		fit::convert_fitted,
		numeric::{number_to_number, number_value_to_number},
		text::{
			decimal_of_text, float_of_text, int_of_text, text_to_decimal, text_to_float, text_to_integer,
			uint_of_text,
		},
	},
	nulls::{split_nulls, with_nulls},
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

pub(crate) fn value_to_number(
	ctx: &impl Convert,
	value: &Value,
	target: ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<Value, ValueError> {
	if target.is_number() {
		if value.get_type().is_number() {
			return number_value_to_number(ctx, value, &target, lazy_fragment);
		}
		if let Value::Bool(b) = value {
			return bool_value_to_number(ctx, *b, &target, lazy_fragment);
		}
		if let Value::Utf8(text) = value {
			let parsed = match &target {
				ValueType::Float32 => float_of_text::<f32>(text, target.clone(), lazy_fragment)?.into_value(),
				ValueType::Float64 => float_of_text::<f64>(text, target.clone(), lazy_fragment)?.into_value(),
				ValueType::Decimal {
					..
				} => match decimal_of_text(ctx, text, &target, lazy_fragment)? {
					Some(value) => Value::Decimal(value),
					None => Value::none_of(target.clone()),
				},
				ValueType::Int8 => int_of_text::<i8>(text, target.clone(), lazy_fragment)?.into_value(),
				ValueType::Int16 => int_of_text::<i16>(text, target.clone(), lazy_fragment)?.into_value(),
				ValueType::Int32 => int_of_text::<i32>(text, target.clone(), lazy_fragment)?.into_value(),
				ValueType::Int64 => int_of_text::<i64>(text, target.clone(), lazy_fragment)?.into_value(),
				ValueType::Int128 => int_of_text::<i128>(text, target.clone(), lazy_fragment)?.into_value(),
				ValueType::Uint8 => uint_of_text::<u8>(text, target.clone(), lazy_fragment)?.into_value(),
				ValueType::Uint16 => uint_of_text::<u16>(text, target.clone(), lazy_fragment)?.into_value(),
				ValueType::Uint32 => uint_of_text::<u32>(text, target.clone(), lazy_fragment)?.into_value(),
				ValueType::Uint64 => uint_of_text::<u64>(text, target.clone(), lazy_fragment)?.into_value(),
				ValueType::Uint128 => {
					uint_of_text::<u128>(text, target.clone(), lazy_fragment)?.into_value()
				}
				_ => return Err(unsupported(value, target.clone(), lazy_fragment)),
			};
			return Ok(parsed);
		}
	}
	Err(unsupported(value, target, lazy_fragment))
}

fn bool_value_to_number(
	ctx: &impl Convert,
	value: bool,
	target: &ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<Value, ValueError> {
	Ok(match target {
		ValueType::Int8 => bool_to_number::<i8>(value).into_value(),
		ValueType::Int16 => bool_to_number::<i16>(value).into_value(),
		ValueType::Int32 => bool_to_number::<i32>(value).into_value(),
		ValueType::Int64 => bool_to_number::<i64>(value).into_value(),
		ValueType::Int128 => bool_to_number::<i128>(value).into_value(),
		ValueType::Uint8 => bool_to_number::<u8>(value).into_value(),
		ValueType::Uint16 => bool_to_number::<u16>(value).into_value(),
		ValueType::Uint32 => bool_to_number::<u32>(value).into_value(),
		ValueType::Uint64 => bool_to_number::<u64>(value).into_value(),
		ValueType::Uint128 => bool_to_number::<u128>(value).into_value(),
		ValueType::Float32 => bool_to_number::<f32>(value).into_value(),
		ValueType::Float64 => bool_to_number::<f64>(value).into_value(),
		ValueType::Decimal {
			..
		} => match convert_fitted::<i8, Decimal>(ctx, bool_to_number::<i8>(value), target, lazy_fragment)? {
			Some(value) => Value::Decimal(value),
			None => Value::none_of(target.clone()),
		},
		_ => return Err(unsupported(&Value::Bool(value), target.clone(), lazy_fragment)),
	})
}

pub(crate) fn bool_to_number<T: From<bool>>(value: bool) -> T {
	T::from(value)
}

fn unsupported(value: &Value, target: ValueType, lazy_fragment: &impl LazyFragment) -> ValueError {
	TypeError::UnsupportedCast {
		from: value.get_type(),
		to: target,
		fragment: lazy_fragment.fragment(),
	}
	.into()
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
