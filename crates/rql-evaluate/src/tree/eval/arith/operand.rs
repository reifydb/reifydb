// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::value::arith::context::ArithContext;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value, decimal::Decimal, number::safe::convert::SafeConvert, to_value::ToValue, value_type::ValueType,
	},
};

pub(crate) trait Operand: Sized {
	fn of(value: &Value, declared: &ValueType) -> Option<Self>;
}

macro_rules! impl_operand {
	($($variant:ident => $native:ty),* $(,)?) => {
		$(
			impl Operand for $native {
				fn of(value: &Value, _declared: &ValueType) -> Option<Self> {
					match value {
						Value::$variant(value) => Some(*value),
						_ => None,
					}
				}
			}
		)*
	};
}

impl_operand!(
	Int8 => i8,
	Int16 => i16,
	Int32 => i32,
	Int64 => i64,
	Int128 => i128,
	Uint8 => u8,
	Uint16 => u16,
	Uint32 => u32,
	Uint64 => u64,
	Uint128 => u128,
);

impl Operand for f32 {
	fn of(value: &Value, _declared: &ValueType) -> Option<Self> {
		match value {
			Value::Float32(value) => Some(value.value()),
			_ => None,
		}
	}
}

impl Operand for f64 {
	fn of(value: &Value, _declared: &ValueType) -> Option<Self> {
		match value {
			Value::Float64(value) => Some(value.value()),
			_ => None,
		}
	}
}

impl Operand for Decimal {
	fn of(value: &Value, declared: &ValueType) -> Option<Self> {
		match (value, declared) {
			(
				Value::Decimal(value),
				ValueType::Decimal {
					precision,
					scale,
				},
			) => Some(value.fits(precision.value(), scale.value()).unwrap_or_else(|| value.clone())),
			_ => None,
		}
	}
}

pub(crate) trait Answer: Sized {
	fn answer(
		self,
		arith: &ArithContext,
		target: &ValueType,
		fragment: &Fragment,
	) -> Result<Option<Value>, ValueError>;
}

macro_rules! impl_wide_answer {
	($wide:ty, $own:ident, [$($variant:ident => $native:ty),* $(,)?]) => {
		impl Answer for $wide {
			fn answer(
				self,
				_arith: &ArithContext,
				target: &ValueType,
				_fragment: &Fragment,
			) -> Result<Option<Value>, ValueError> {
				Ok(match target {
					ValueType::$own => Some(Value::$own(self)),
					$(
						ValueType::$variant => {
							Some(Value::$variant(<$wide as SafeConvert<$native>>::saturating_convert(self)))
						}
					)*
					_ => None,
				})
			}
		}
	};
}

impl_wide_answer!(i128, Int128, [
	Int8 => i8,
	Int16 => i16,
	Int32 => i32,
	Int64 => i64,
	Uint8 => u8,
	Uint16 => u16,
	Uint32 => u32,
	Uint64 => u64,
	Uint128 => u128,
]);

impl_wide_answer!(u128, Uint128, [
	Int8 => i8,
	Int16 => i16,
	Int32 => i32,
	Int64 => i64,
	Int128 => i128,
	Uint8 => u8,
	Uint16 => u16,
	Uint32 => u32,
	Uint64 => u64,
]);

impl Answer for f64 {
	fn answer(
		self,
		_arith: &ArithContext,
		target: &ValueType,
		_fragment: &Fragment,
	) -> Result<Option<Value>, ValueError> {
		Ok(match target {
			ValueType::Float64 => Some(self.to_value()),
			_ => None,
		})
	}
}

impl Answer for Decimal {
	fn answer(
		self,
		arith: &ArithContext,
		target: &ValueType,
		fragment: &Fragment,
	) -> Result<Option<Value>, ValueError> {
		if !matches!(target, ValueType::Decimal { .. }) {
			return Ok(None);
		}
		Ok(Some(match arith.fit_family(self, target, || fragment.clone())? {
			Some(fitted) => Value::Decimal(fitted),
			None => Value::none(),
		}))
	}
}
