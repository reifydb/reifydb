// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::LazyFragment,
	value::{
		Value,
		decimal::Decimal,
		into::IntoValue,
		number::safe::convert::SafeConvert,
		value_type::{ValueType, get::GetType},
	},
};

use crate::value::cast::{convert::Convert, number::fit::convert_fitted};

pub(crate) fn number_value_to_number(
	ctx: &impl Convert,
	value: &Value,
	target: &ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<Value, ValueError> {
	macro_rules! to_target {
		($src:ty, $value:expr) => {
			match target {
				ValueType::Int8 => convert_to::<$src, i8>(ctx, $value, target, lazy_fragment),
				ValueType::Int16 => convert_to::<$src, i16>(ctx, $value, target, lazy_fragment),
				ValueType::Int32 => convert_to::<$src, i32>(ctx, $value, target, lazy_fragment),
				ValueType::Int64 => convert_to::<$src, i64>(ctx, $value, target, lazy_fragment),
				ValueType::Int128 => convert_to::<$src, i128>(ctx, $value, target, lazy_fragment),
				ValueType::Uint8 => convert_to::<$src, u8>(ctx, $value, target, lazy_fragment),
				ValueType::Uint16 => convert_to::<$src, u16>(ctx, $value, target, lazy_fragment),
				ValueType::Uint32 => convert_to::<$src, u32>(ctx, $value, target, lazy_fragment),
				ValueType::Uint64 => convert_to::<$src, u64>(ctx, $value, target, lazy_fragment),
				ValueType::Uint128 => convert_to::<$src, u128>(ctx, $value, target, lazy_fragment),
				ValueType::Float32 => convert_to::<$src, f32>(ctx, $value, target, lazy_fragment),
				ValueType::Float64 => convert_to::<$src, f64>(ctx, $value, target, lazy_fragment),
				ValueType::Decimal {
					..
				} => Ok(match convert_fitted::<$src, Decimal>(ctx, $value, target, lazy_fragment)? {
					Some(value) => Value::Decimal(value),
					None => Value::none_of(target.clone()),
				}),
				_ => Err(unsupported(value, target, lazy_fragment)),
			}
		};
	}

	match value {
		Value::Int8(v) => to_target!(i8, *v),
		Value::Int16(v) => to_target!(i16, *v),
		Value::Int32(v) => to_target!(i32, *v),
		Value::Int64(v) => to_target!(i64, *v),
		Value::Int128(v) => to_target!(i128, *v),
		Value::Uint8(v) => to_target!(u8, *v),
		Value::Uint16(v) => to_target!(u16, *v),
		Value::Uint32(v) => to_target!(u32, *v),
		Value::Uint64(v) => to_target!(u64, *v),
		Value::Uint128(v) => to_target!(u128, *v),
		Value::Float32(v) => to_target!(f32, v.value()),
		Value::Float64(v) => to_target!(f64, v.value()),
		Value::Decimal(v) => to_target!(Decimal, v.clone()),
		_ => Err(unsupported(value, target, lazy_fragment)),
	}
}

fn convert_to<From, To>(
	ctx: &impl Convert,
	value: From,
	target: &ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<Value, ValueError>
where
	From: SafeConvert<To> + GetType,
	To: GetType + IntoValue,
{
	Ok(match ctx.convert::<From, To>(value, || lazy_fragment.fragment())? {
		Some(value) => value.into_value(),
		None => Value::none_of(target.clone()),
	})
}

fn unsupported(value: &Value, target: &ValueType, lazy_fragment: &impl LazyFragment) -> ValueError {
	TypeError::UnsupportedCast {
		from: value.get_type(),
		to: target.clone(),
		fragment: lazy_fragment.fragment(),
	}
	.into()
}
