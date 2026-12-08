// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::{self, discriminant};

use reifydb_core::{
	metrics::heap::HeapSize,
	value::column::view::group_by::{GroupId, GroupSlots},
};
use reifydb_routine_abi::{
	Accumulator, Arity, Function, FunctionKind, LiteralArgument, Routine, RoutineInfo, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::function::math::sum::value::{
	accumulator_field, declared_input_type, declared_split_type, first_input_type, fitted, not_numeric,
	optional_if_none,
};

pub struct Max {
	info: RoutineInfo,
}

impl Default for Max {
	fn default() -> Self {
		Self::new()
	}
}

impl Max {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::max"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Max {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		input_types.first().cloned().unwrap_or(ValueType::Float64)
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let all_durations = args.iter().all(|value| matches!(value, Value::Duration(_)));
		for (i, value) in args.iter().enumerate() {
			if !all_durations && !value.get_type().is_number() {
				return Err(not_numeric(&ctx.fragment, i, value, declared_split_type(ctx, i).as_ref()));
			}
		}

		let mut row_max = &args[0];
		for value in &args[1..] {
			if value > row_max {
				row_max = value;
			}
		}

		Ok(fitted(&args[0].get_type(), row_max.clone()))
	}
}

impl Function for Max {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar, FunctionKind::Aggregate]
	}

	fn arity(&self) -> Arity {
		Arity::AtLeast(1)
	}

	fn accumulator_output(
		&self,
		input: &FieldType,
		_literals: &[LiteralArgument],
	) -> Result<FieldType, RoutineError> {
		Ok(accumulator_field(input, ValueType::Float64, |value_type| value_type))
	}

	fn accumulator(
		&self,
		ctx: &mut FunctionContext<'_>,
		_literals: &[LiteralArgument],
	) -> Result<Option<Box<dyn Accumulator>>, RoutineError> {
		Ok(Some(Box::new(MaxAccumulator::new(ctx.fragment.clone(), declared_split_type(ctx, 0)))))
	}
}

struct MaxAccumulator {
	function: Fragment,
	pub maxs: GroupSlots<Value>,
	input_type: Option<ValueType>,
	declared: Option<ValueType>,
}

impl MaxAccumulator {
	pub fn new(function: Fragment, declared: Option<ValueType>) -> Self {
		Self {
			function,
			maxs: GroupSlots::new(),
			input_type: None,
			declared,
		}
	}
}

impl Accumulator for MaxAccumulator {
	fn heap_size(&self) -> usize {
		self.maxs.heap_size()
	}

	fn update(&mut self, gid: GroupId, args: &[Value]) -> Result<(), RoutineError> {
		let value = &args[0];
		if self.input_type.is_none() {
			self.input_type = Some(first_input_type(self.declared.as_ref(), value));
		}

		match value {
			Value::None {
				inner,
			} if inner.is_number() || *inner == ValueType::Duration => {
				self.maxs.or_insert(gid, Value::none());
			}
			Value::Float32(v) => {
				let merged = match self.maxs.remove(gid) {
					Some(Value::Float32(prev)) => f32::max(prev.value(), v.value()),
					_ => v.value(),
				};
				self.maxs.insert(gid, Value::float32(merged));
			}
			Value::Float64(v) => {
				let merged = match self.maxs.remove(gid) {
					Some(Value::Float64(prev)) => f64::max(prev.value(), v.value()),
					_ => v.value(),
				};
				self.maxs.insert(gid, Value::float64(merged));
			}
			Value::Int8(_)
			| Value::Int16(_)
			| Value::Int32(_)
			| Value::Int64(_)
			| Value::Int128(_)
			| Value::Uint8(_)
			| Value::Uint16(_)
			| Value::Uint32(_)
			| Value::Uint64(_)
			| Value::Uint128(_)
			| Value::Decimal(_)
			| Value::Duration(_) => {
				let merged = match self.maxs.remove(gid) {
					Some(prev) if discriminant(&prev) == discriminant(value) && prev > *value => {
						prev
					}
					_ => value.clone(),
				};
				self.maxs.insert(gid, merged);
			}
			other => return Err(not_numeric(&self.function, 0, other, self.declared.as_ref())),
		}
		Ok(())
	}

	fn finalize(&mut self) -> Result<(ValueType, Vec<(GroupId, Value)>), RoutineError> {
		let ty = self
			.input_type
			.take()
			.or_else(|| declared_input_type(&mut self.declared))
			.unwrap_or(ValueType::Float64);
		let values: Vec<(GroupId, Value)> =
			mem::take(&mut self.maxs).into_iter().map(|(key, max)| (key, fitted(&ty, max))).collect();

		Ok((optional_if_none(ty, &values), values))
	}
}
