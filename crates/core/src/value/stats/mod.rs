// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use reifydb_value::value::{
	Value, decimal::Decimal, ordered_f32::OrderedF32, ordered_f64::OrderedF64, value_type::ValueType,
};
use serde::{Deserialize, Serialize};

const DECIMAL_BASE: f64 = 10.0;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ValueRange {
	pub min: Value,
	pub max: Value,
}

impl ValueRange {
	pub fn accepts(ty: &ValueType) -> bool {
		ty.is_number() || ty.is_utf8() || ty.is_temporal()
	}

	pub fn build(ty: &ValueType, values: impl IntoIterator<Item = Value>) -> Option<ValueRange> {
		if !ValueRange::accepts(ty) {
			return None;
		}
		let mut range: Option<ValueRange> = None;
		for value in values {
			if matches!(value, Value::None { .. }) {
				continue;
			}
			range = Some(match range {
				None => ValueRange {
					min: value.clone(),
					max: value,
				},
				Some(range) => range.widened(value),
			});
		}
		range
	}

	fn widened(self, value: Value) -> ValueRange {
		match (value < self.min, value > self.max) {
			(true, _) => ValueRange {
				min: value,
				max: self.max,
			},
			(_, true) => ValueRange {
				min: self.min,
				max: value,
			},
			_ => self,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundOp {
	Equal,
	LessThan,
	LessThanEqual,
	GreaterThan,
	GreaterThanEqual,
}

impl BoundOp {
	pub fn reversed(self) -> BoundOp {
		match self {
			BoundOp::Equal => BoundOp::Equal,
			BoundOp::LessThan => BoundOp::GreaterThan,
			BoundOp::LessThanEqual => BoundOp::GreaterThanEqual,
			BoundOp::GreaterThan => BoundOp::LessThan,
			BoundOp::GreaterThanEqual => BoundOp::LessThanEqual,
		}
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct ColumnBound {
	pub column: String,
	pub op: BoundOp,
	pub value: Value,
}

impl ColumnBound {
	pub fn excludes(&self, range: &ValueRange) -> bool {
		if !self.is_comparable(range) {
			return false;
		}
		let value = &self.value;
		match self.op {
			BoundOp::Equal => *value < range.min || *value > range.max,
			BoundOp::LessThan => range.min >= *value,
			BoundOp::LessThanEqual => range.min > *value,
			BoundOp::GreaterThan => range.max <= *value,
			BoundOp::GreaterThanEqual => range.max < *value,
		}
	}

	fn is_comparable(&self, range: &ValueRange) -> bool {
		let variant = mem::discriminant(&self.value);
		variant == mem::discriminant(&range.min) && variant == mem::discriminant(&range.max)
	}
}

pub fn bound_value(value: Value, ty: &ValueType) -> Option<Value> {
	if !ValueRange::accepts(ty) || matches!(value, Value::None { .. }) {
		return None;
	}
	match ty {
		ValueType::Float64 => {
			float64_of(&value).and_then(|float| OrderedF64::try_from(float).ok()).map(Value::Float64)
		}
		ValueType::Float32 => float32_of(&value).map(Value::Float32),
		ValueType::Decimal {
			..
		} => decimal_of(&value).map(Value::Decimal),
		ty if ty.is_integer() => Whole::of(&value).and_then(|whole| whole.typed(ty)),
		ty => (value.get_type() == *ty).then_some(value),
	}
}

fn float64_of(value: &Value) -> Option<f64> {
	match value {
		Value::Float64(float) => Some(float.value()),
		Value::Float32(float) => Some(OrderedF64::canonical(f64::from(float.value()))),
		Value::Decimal(decimal) => decimal_float(decimal),
		value => Whole::of(value).map(Whole::float),
	}
}

fn decimal_float(decimal: &Decimal) -> Option<f64> {
	let unscaled = i128::try_from(decimal.unscaled()).ok()?;
	Some(unscaled as f64 / DECIMAL_BASE.powi(i32::from(decimal.scale())))
}

fn float32_of(value: &Value) -> Option<OrderedF32> {
	if let Value::Float32(float) = value {
		return Some(*float);
	}
	let wide = float64_of(value)?;
	let narrow = wide as f32;
	match f64::from(narrow) == wide {
		true => OrderedF32::try_from(narrow).ok(),
		false => None,
	}
}

fn decimal_of(value: &Value) -> Option<Decimal> {
	match value {
		Value::Decimal(decimal) => Some(decimal.clone()),
		value => match Whole::of(value)? {
			Whole::Signed(signed) => Some(Decimal::from_i128(signed)),
			Whole::Unsigned(unsigned) => Some(Decimal::from_u128(unsigned)),
		},
	}
}

#[derive(Clone, Copy)]
enum Whole {
	Signed(i128),
	Unsigned(u128),
}

impl Whole {
	fn of(value: &Value) -> Option<Whole> {
		Some(match value {
			Value::Int8(signed) => Whole::Signed(i128::from(*signed)),
			Value::Int16(signed) => Whole::Signed(i128::from(*signed)),
			Value::Int32(signed) => Whole::Signed(i128::from(*signed)),
			Value::Int64(signed) => Whole::Signed(i128::from(*signed)),
			Value::Int128(signed) => Whole::Signed(*signed),
			Value::Uint8(unsigned) => Whole::Unsigned(u128::from(*unsigned)),
			Value::Uint16(unsigned) => Whole::Unsigned(u128::from(*unsigned)),
			Value::Uint32(unsigned) => Whole::Unsigned(u128::from(*unsigned)),
			Value::Uint64(unsigned) => Whole::Unsigned(u128::from(*unsigned)),
			Value::Uint128(unsigned) => Whole::Unsigned(*unsigned),
			_ => return None,
		})
	}

	fn float(self) -> f64 {
		match self {
			Whole::Signed(signed) => signed as f64,
			Whole::Unsigned(unsigned) => unsigned as f64,
		}
	}

	fn typed(self, ty: &ValueType) -> Option<Value> {
		Some(match ty {
			ValueType::Int8 => Value::Int8(self.narrowed()?),
			ValueType::Int16 => Value::Int16(self.narrowed()?),
			ValueType::Int32 => Value::Int32(self.narrowed()?),
			ValueType::Int64 => Value::Int64(self.narrowed()?),
			ValueType::Int128 => Value::Int128(self.narrowed()?),
			ValueType::Uint8 => Value::Uint8(self.narrowed()?),
			ValueType::Uint16 => Value::Uint16(self.narrowed()?),
			ValueType::Uint32 => Value::Uint32(self.narrowed()?),
			ValueType::Uint64 => Value::Uint64(self.narrowed()?),
			ValueType::Uint128 => Value::Uint128(self.narrowed()?),
			_ => return None,
		})
	}

	fn narrowed<T>(self) -> Option<T>
	where
		T: TryFrom<i128> + TryFrom<u128>,
	{
		match self {
			Whole::Signed(signed) => T::try_from(signed).ok(),
			Whole::Unsigned(unsigned) => T::try_from(unsigned).ok(),
		}
	}
}

#[cfg(test)]
mod tests;
