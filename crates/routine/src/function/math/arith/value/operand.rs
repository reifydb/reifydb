// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::value::arith::context::ArithContext;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{Value, decimal::Decimal, number::safe::convert::SafeConvert, value_type::ValueType},
};

use crate::function::math::arith::value::Cell;

pub(crate) trait Operand: Sized {
	fn of(value: &Value) -> Option<Self>;
}

macro_rules! impl_operand {
	($($variant:ident => $native:ty),* $(,)?) => {
		$(
			impl Operand for $native {
				fn of(value: &Value) -> Option<Self> {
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

impl Operand for Decimal {
	fn of(value: &Value) -> Option<Self> {
		match value {
			Value::Decimal(value) => Some(value.clone()),
			_ => None,
		}
	}
}

impl Operand for f32 {
	fn of(value: &Value) -> Option<Self> {
		match value {
			Value::Float32(value) => Some(value.value()),
			_ => None,
		}
	}
}

impl Operand for f64 {
	fn of(value: &Value) -> Option<Self> {
		match value {
			Value::Float64(value) => Some(value.value()),
			_ => None,
		}
	}
}

pub(crate) trait Computed: Sized {
	fn cell(
		self,
		arith: &ArithContext,
		target: &ValueType,
		fragment: &Fragment,
	) -> Result<Option<Cell>, ValueError>;
}

macro_rules! impl_wide_computed {
	($wide:ty, $own:ident, [$($variant:ident => $native:ty),* $(,)?]) => {
		impl Computed for $wide {
			fn cell(
				self,
				_arith: &ArithContext,
				target: &ValueType,
				_fragment: &Fragment,
			) -> Result<Option<Cell>, ValueError> {
				Ok(Some(Cell::Whole(match target {
					ValueType::$own => Value::$own(self),
					$(
						ValueType::$variant => {
							Value::$variant(<$wide as SafeConvert<$native>>::saturating_convert(self))
						}
					)*
					_ => return Ok(None),
				})))
			}
		}
	};
}

impl_wide_computed!(i128, Int128, [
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

impl_wide_computed!(u128, Uint128, [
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

impl Computed for f64 {
	fn cell(
		self,
		_arith: &ArithContext,
		target: &ValueType,
		_fragment: &Fragment,
	) -> Result<Option<Cell>, ValueError> {
		Ok(match target {
			ValueType::Float64 => Some(Cell::Float(self)),
			_ => None,
		})
	}
}

impl Computed for Decimal {
	fn cell(
		self,
		arith: &ArithContext,
		target: &ValueType,
		fragment: &Fragment,
	) -> Result<Option<Cell>, ValueError> {
		Ok(Some(match arith.fit_family(self, target, || fragment.clone())? {
			Some(fitted) => Cell::Whole(Value::Decimal(fitted)),
			None => Cell::Undefined,
		}))
	}
}
