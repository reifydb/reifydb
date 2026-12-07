// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod accumulator;
pub(crate) mod value;

use std::iter;

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::builder::ColumnBuilder;
use reifydb_routine_abi::{
	Accumulator, AggregateFunctionCapability, Arity, Function, FunctionKind, LiteralArgument, Routine, RoutineInfo,
	broadcast::row_of, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	column_view::ColumnView,
	constraint::{precision::Precision, scale::Scale},
	value_type::ValueType,
};

use crate::function::{
	math::sum::{accumulator::SumAccumulator, value::declared_split_type},
	support::coerce::bare_type,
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

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let data = ColumnView::try_from(&args[0])?;
		let row_count = ctx.row_count;
		let mut results = ColumnBuilder::with_capacity(sum_type(bare_type(&data), iter::empty()), row_count);

		for i in 0..row_count {
			results.push_value(widen(data.get_value(row_of(data.len(), i))));
		}

		Ok(results.finish(ctx.fragment.text()))
	}

	fn execute_value(&self, _ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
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

	fn accumulator(
		&self,
		ctx: &mut FunctionContext<'_>,
		_literals: &[LiteralArgument],
	) -> Result<Option<Box<dyn Accumulator>>, RoutineError> {
		Ok(Some(Box::new(SumAccumulator::new(ctx.fragment.clone(), declared_split_type(ctx, 0)))))
	}

	fn aggregate_capabilities(&self) -> &[AggregateFunctionCapability] {
		&[AggregateFunctionCapability::Retractable]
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
		other => other,
	}
}
