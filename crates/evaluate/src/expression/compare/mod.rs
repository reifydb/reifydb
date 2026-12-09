// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cmp::Ordering;

use ethnum::I256;
use reifydb_core::{
	internal_error,
	value::arith::{family_digits, is_family},
};
use reifydb_value::{
	error::{BinaryOp, ValueError},
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		decimal::{
			Decimal,
			unscaled::{self, DECIMAL128_MAX_PRECISION},
		},
		into::IntoValue,
		ordered_f64::OrderedF64,
		value_type::{ValueType, field::FieldType},
	},
};

fn signed_rank(ty: &ValueType) -> Option<u8> {
	match ty {
		ValueType::Int8 => Some(1),
		ValueType::Int16 => Some(2),
		ValueType::Int32 => Some(3),
		ValueType::Int64 => Some(4),
		ValueType::Int128 => Some(5),
		_ => None,
	}
}

fn unsigned_rank(ty: &ValueType) -> Option<u8> {
	match ty {
		ValueType::Uint8 => Some(1),
		ValueType::Uint16 => Some(2),
		ValueType::Uint32 => Some(3),
		ValueType::Uint64 => Some(4),
		ValueType::Uint128 => Some(5),
		_ => None,
	}
}

fn signed_of_rank(rank: u8) -> ValueType {
	match rank {
		1 => ValueType::Int8,
		2 => ValueType::Int16,
		3 => ValueType::Int32,
		4 => ValueType::Int64,
		5 => ValueType::Int128,
		_ => ValueType::decimal(Precision::new(39), Scale::new(0)),
	}
}

fn unsigned_of_rank(rank: u8) -> ValueType {
	match rank {
		1 => ValueType::Uint8,
		2 => ValueType::Uint16,
		3 => ValueType::Uint32,
		4 => ValueType::Uint64,
		_ => ValueType::Uint128,
	}
}

pub(crate) fn compare_target(left: &ValueType, right: &ValueType) -> Option<ValueType> {
	if is_family(left) || is_family(right) {
		if left.is_floating_point() || right.is_floating_point() {
			return (left.is_number() && right.is_number()).then_some(ValueType::Float64);
		}
		let ((left_digits, left_scale), (right_digits, right_scale)) =
			(family_digits(left)?, family_digits(right)?);
		let scale = left_scale.max(right_scale);
		let precision = (left_digits.max(right_digits) + scale).min(Precision::MAX.value());
		return Some(ValueType::decimal(Precision::new(precision), Scale::new(scale)));
	}
	if left == right {
		return matches!(
			left,
			ValueType::Bool
				| ValueType::Float32 | ValueType::Float64
				| ValueType::Int8 | ValueType::Int16
				| ValueType::Int32 | ValueType::Int64
				| ValueType::Int128 | ValueType::Uint8
				| ValueType::Uint16 | ValueType::Uint32
				| ValueType::Uint64 | ValueType::Uint128
				| ValueType::Utf8 | ValueType::Blob
				| ValueType::Date | ValueType::DateTime
				| ValueType::Time | ValueType::Duration
				| ValueType::Uuid4 | ValueType::Uuid7
				| ValueType::IdentityId | ValueType::DictionaryId
		)
		.then(|| left.clone());
	}
	if left.is_floating_point() || right.is_floating_point() {
		return (left.is_number() && right.is_number()).then_some(ValueType::Float64);
	}
	match (signed_rank(left), unsigned_rank(left), signed_rank(right), unsigned_rank(right)) {
		(Some(l), _, Some(r), _) => Some(signed_of_rank(l.max(r))),
		(_, Some(l), _, Some(r)) => Some(unsigned_of_rank(l.max(r))),
		(Some(s), _, _, Some(u)) | (_, Some(u), Some(s), _) => Some(signed_of_rank(s.max(u + 1))),
		_ => None,
	}
}

pub(crate) fn field_compare_target(
	(left, left_type): (&FieldType, &ValueType),
	(right, right_type): (&FieldType, &ValueType),
	equality: bool,
) -> Option<ValueType> {
	let target = compare_target(left_type, right_type);
	if target != Some(ValueType::DictionaryId) {
		return target;
	}
	let dictionary = left.dictionary_id;
	(equality && dictionary.is_some() && dictionary == right.dictionary_id).then_some(ValueType::DictionaryId)
}

pub(crate) fn widen_value(value: Value, target: &ValueType) -> Result<Value, ValueError> {
	if matches!(value, Value::None { .. }) {
		return Ok(Value::none_of(target.clone()));
	}
	if value.get_type().inner_type() == target {
		return Ok(value);
	}
	Ok(match (target, &value) {
		(ValueType::Float64, Value::Float32(v)) => float32_to_f64(v.value()).into_value(),
		(ValueType::Float64, Value::Int8(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Int16(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Int32(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Int64(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Int128(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Uint8(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Uint16(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Uint32(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Uint64(v)) => (*v as f64).into_value(),
		(ValueType::Float64, Value::Uint128(v)) => (*v as f64).into_value(),
		(ValueType::Int16, Value::Int8(v)) => Value::Int16(*v as i16),
		(ValueType::Int16, Value::Uint8(v)) => Value::Int16(*v as i16),
		(ValueType::Int32, Value::Int8(v)) => Value::Int32(*v as i32),
		(ValueType::Int32, Value::Int16(v)) => Value::Int32(*v as i32),
		(ValueType::Int32, Value::Uint8(v)) => Value::Int32(*v as i32),
		(ValueType::Int32, Value::Uint16(v)) => Value::Int32(*v as i32),
		(ValueType::Int64, Value::Int8(v)) => Value::Int64(*v as i64),
		(ValueType::Int64, Value::Int16(v)) => Value::Int64(*v as i64),
		(ValueType::Int64, Value::Int32(v)) => Value::Int64(*v as i64),
		(ValueType::Int64, Value::Uint8(v)) => Value::Int64(*v as i64),
		(ValueType::Int64, Value::Uint16(v)) => Value::Int64(*v as i64),
		(ValueType::Int64, Value::Uint32(v)) => Value::Int64(*v as i64),
		(ValueType::Uint16, Value::Uint8(v)) => Value::Uint16(*v as u16),
		(ValueType::Uint32, Value::Uint8(v)) => Value::Uint32(*v as u32),
		(ValueType::Uint32, Value::Uint16(v)) => Value::Uint32(*v as u32),
		(ValueType::Uint64, Value::Uint8(v)) => Value::Uint64(*v as u64),
		(ValueType::Uint64, Value::Uint16(v)) => Value::Uint64(*v as u64),
		(ValueType::Uint64, Value::Uint32(v)) => Value::Uint64(*v as u64),
		(ValueType::Int128, Value::Int8(v)) => Value::Int128(*v as i128),
		(ValueType::Int128, Value::Int16(v)) => Value::Int128(*v as i128),
		(ValueType::Int128, Value::Int32(v)) => Value::Int128(*v as i128),
		(ValueType::Int128, Value::Int64(v)) => Value::Int128(*v as i128),
		(ValueType::Int128, Value::Uint8(v)) => Value::Int128(*v as i128),
		(ValueType::Int128, Value::Uint16(v)) => Value::Int128(*v as i128),
		(ValueType::Int128, Value::Uint32(v)) => Value::Int128(*v as i128),
		(ValueType::Int128, Value::Uint64(v)) => Value::Int128(*v as i128),
		(ValueType::Uint128, Value::Uint8(v)) => Value::Uint128(*v as u128),
		(ValueType::Uint128, Value::Uint16(v)) => Value::Uint128(*v as u128),
		(ValueType::Uint128, Value::Uint32(v)) => Value::Uint128(*v as u128),
		(ValueType::Uint128, Value::Uint64(v)) => Value::Uint128(*v as u128),
		(ValueType::Float64, Value::Decimal(v)) => {
			unscaled_to_f64(v.unscaled(), 10f64.powi(i32::from(v.scale()))).into_value()
		}
		(ValueType::Utf8, Value::Enum(v)) => Value::Utf8(v.variant.clone()),
		(
			ValueType::Decimal {
				precision,
				scale,
			},
			_,
		) => widen_decimal(&value, *precision, *scale)?,
		_ => return Err(internal_error!("widen has no rule from {} to {}", value.get_type(), target)),
	})
}

pub(crate) fn decimal_unscaled(value: &Value, precision: Precision, scale: Scale) -> Result<I256, ValueError> {
	let (unscaled, from_scale) = match value {
		Value::Int8(v) => (I256::new(i128::from(*v)), 0),
		Value::Int16(v) => (I256::new(i128::from(*v)), 0),
		Value::Int32(v) => (I256::new(i128::from(*v)), 0),
		Value::Int64(v) => (I256::new(i128::from(*v)), 0),
		Value::Int128(v) => (I256::new(*v), 0),
		Value::Uint8(v) => (I256::new(i128::from(*v)), 0),
		Value::Uint16(v) => (I256::new(i128::from(*v)), 0),
		Value::Uint32(v) => (I256::new(i128::from(*v)), 0),
		Value::Uint64(v) => (I256::new(i128::from(*v)), 0),
		Value::Uint128(v) => (I256::from_words(0, *v as i128), 0),
		Value::Decimal(v) => (v.unscaled(), v.scale()),
		_ => return Err(internal_error!("widen has no decimal rule from {}", value.get_type())),
	};
	let by = scale.value() - from_scale;
	Ok(match (precision.value() <= DECIMAL128_MAX_PRECISION, i128::try_from(unscaled).ok()) {
		(true, Some(narrow)) => I256::new(rescale128(narrow, 10i128.pow(u32::from(by)))),
		_ => upscale_or_beyond(unscaled, by),
	})
}

fn widen_decimal(value: &Value, precision: Precision, scale: Scale) -> Result<Value, ValueError> {
	let widened = decimal_unscaled(value, precision, scale)?;
	Decimal::from_parts(widened, scale.value()).map(Value::Decimal).ok_or_else(|| {
		internal_error!(
			"widening {} to {} leaves the decimal family",
			value,
			ValueType::decimal(precision, scale)
		)
	})
}

pub(crate) fn ordered(op: &BinaryOp, order: Ordering) -> Result<bool, ValueError> {
	Ok(match op {
		BinaryOp::Equal => order.is_eq(),
		BinaryOp::NotEqual => order.is_ne(),
		BinaryOp::LessThan => order.is_lt(),
		BinaryOp::LessThanEqual => order.is_le(),
		BinaryOp::GreaterThan => order.is_gt(),
		BinaryOp::GreaterThanEqual => order.is_ge(),
		other => return Err(internal_error!("{:?} is not a comparison", other)),
	})
}

pub(crate) fn compare_widened(
	op: &BinaryOp,
	left: Value,
	right: Value,
	target: &ValueType,
) -> Result<bool, ValueError> {
	match target {
		ValueType::Decimal {
			precision,
			scale,
		} => {
			let left = decimal_unscaled(&left, *precision, *scale)?;
			let right = decimal_unscaled(&right, *precision, *scale)?;
			ordered(op, left.cmp(&right))
		}
		_ => {
			let (left, right) = (widen_value(left, target)?, widen_value(right, target)?);
			Ok(match op {
				BinaryOp::Equal => left == right,
				BinaryOp::NotEqual => left != right,
				BinaryOp::LessThan => left < right,
				BinaryOp::LessThanEqual => left <= right,
				BinaryOp::GreaterThan => left > right,
				BinaryOp::GreaterThanEqual => left >= right,
				other => return Err(internal_error!("{:?} is not a comparison", other)),
			})
		}
	}
}

fn float32_to_f64(value: f32) -> f64 {
	OrderedF64::canonical(value as f64)
}

fn unscaled_to_f64(unscaled: I256, divisor: f64) -> f64 {
	i256_to_f64(unscaled) / divisor
}

fn rescale128(unscaled: i128, factor: i128) -> i128 {
	unscaled.wrapping_mul(factor)
}

fn i256_to_f64(value: I256) -> f64 {
	match i128::try_from(value).ok() {
		Some(narrow) => narrow as f64,
		None => {
			let (high, low) = value.into_words();
			high as f64 * 2f64.powi(128) + low as u128 as f64
		}
	}
}

fn upscale_or_beyond(value: I256, by: u8) -> I256 {
	unscaled::upscale(value, by).unwrap_or(if value.is_negative() {
		unscaled::BEYOND_MAX.wrapping_neg()
	} else {
		unscaled::BEYOND_MAX
	})
}

#[cfg(test)]
mod tests;
