// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use reifydb_model::{
	metrics::heap::HeapSize,
	value::group::{GroupId, GroupSlots},
};
use reifydb_routine_abi::{
	Accumulator, Arity, Function, FunctionKind, LiteralArgument, Routine, RoutineInfo, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};

pub struct Count {
	info: RoutineInfo,
}

impl Default for Count {
	fn default() -> Self {
		Self::new()
	}
}

impl Count {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::count"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Count {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int64
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn execute(&self, _ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let count = args.iter().filter(|value| !matches!(value, Value::None { .. })).count();
		Ok(Value::Int64(count as i64))
	}
}

impl Function for Count {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar, FunctionKind::Aggregate]
	}

	fn arity(&self) -> Arity {
		Arity::Any
	}

	fn accumulator_output(
		&self,
		_call: &Fragment,
		_input: &FieldType,
		_literals: &[LiteralArgument],
	) -> Result<FieldType, RoutineError> {
		Ok(FieldType::from(ValueType::Int64))
	}

	fn accumulator(
		&self,
		_ctx: &mut FunctionContext<'_>,
		_literals: &[LiteralArgument],
	) -> Result<Option<Box<dyn Accumulator>>, RoutineError> {
		Ok(Some(Box::new(CountAccumulator::new())))
	}
}

struct CountAccumulator {
	pub counts: GroupSlots<i64>,
}

impl CountAccumulator {
	pub fn new() -> Self {
		Self {
			counts: GroupSlots::new(),
		}
	}
}

impl Accumulator for CountAccumulator {
	fn heap_size(&self) -> usize {
		self.counts.heap_size()
	}

	fn update(&mut self, gid: GroupId, args: &[Value]) -> Result<(), RoutineError> {
		let count = self.counts.or_insert(gid, 0);
		if !matches!(args[0], Value::None { .. }) {
			*count += 1;
		}
		Ok(())
	}

	fn finalize(&mut self) -> Result<(TypeSpec, Vec<(GroupId, Value)>), RoutineError> {
		let counts = mem::take(&mut self.counts)
			.into_iter()
			.map(|(key, count)| (key, Value::Int64(count)))
			.collect();
		Ok((TypeSpec::bare(ValueType::Int64), counts))
	}
}
