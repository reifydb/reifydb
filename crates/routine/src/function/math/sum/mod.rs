// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod accumulator;
pub(crate) mod value;

use std::iter;

use reifydb_routine_abi::{
	Accumulator, Arity, Function, FunctionKind, LiteralArgument, Routine, RoutineInfo, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		value_type::{ValueType, field::FieldType},
	},
};

use crate::function::math::sum::{
	accumulator::SumAccumulator,
	value::{accumulator_field, declared_split_type, stored},
};

pub struct Sum {
	info: RoutineInfo,
}

impl Default for Sum {
	fn default() -> Self {
		Self::new()
	}
}

impl Sum {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::sum"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Sum {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		sum_type(input_types.first().cloned().unwrap_or(ValueType::Int64), iter::empty())
	}

	fn execute(&self, _ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		Ok(widen(args[0].clone()))
	}
}

impl Function for Sum {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar, FunctionKind::Aggregate]
	}

	fn arity(&self) -> Arity {
		Arity::AtLeast(1)
	}

	fn accumulator_output(
		&self,
		_call: &Fragment,
		input: &FieldType,
		_literals: &[LiteralArgument],
	) -> Result<FieldType, RoutineError> {
		Ok(accumulator_field(input, |value_type| sum_type(value_type, iter::empty())))
	}

	fn accumulator(
		&self,
		ctx: &mut FunctionContext<'_>,
		_literals: &[LiteralArgument],
	) -> Result<Option<Box<dyn Accumulator>>, RoutineError> {
		Ok(Some(Box::new(SumAccumulator::new(ctx.fragment.clone(), declared_split_type(ctx, 0)))))
	}
}

fn sum_type<'a>(input: ValueType, sums: impl Iterator<Item = &'a Value>) -> ValueType {
	match input {
		ValueType::Decimal {
			scale,
			..
		} => {
			let widest = sums
				.filter_map(|sum| match sum {
					Value::Decimal(value) => Some(value.scale()),
					_ => None,
				})
				.fold(scale.value(), u8::max);
			ValueType::decimal(Precision::MAX, Scale::new(widest))
		}
		ValueType::Int8
		| ValueType::Int16
		| ValueType::Int32
		| ValueType::Int64
		| ValueType::Int128
		| ValueType::Uint8
		| ValueType::Uint16
		| ValueType::Uint32
		| ValueType::Uint64
		| ValueType::Uint128 => ValueType::promote(input.clone(), input),
		other => other,
	}
}

fn widen(value: Value) -> Value {
	match value {
		Value::Int8(v) => Value::Int16(v.into()),
		Value::Int16(v) => Value::Int32(v.into()),
		Value::Int32(v) => Value::Int64(v.into()),
		Value::Int64(v) => Value::Int128(v.into()),
		Value::Uint8(v) => Value::Uint16(v.into()),
		Value::Uint16(v) => Value::Uint32(v.into()),
		Value::Uint32(v) => Value::Uint64(v.into()),
		Value::Uint64(v) => Value::Uint128(v.into()),
		Value::Decimal(v) => Value::Decimal(stored(v.scale(), v)),
		other => other,
	}
}
