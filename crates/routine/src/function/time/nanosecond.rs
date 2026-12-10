// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

pub struct TimeNanosecond {
	info: RoutineInfo,
}

impl Default for TimeNanosecond {
	fn default() -> Self {
		Self::new()
	}
}

impl TimeNanosecond {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("time::nanosecond"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for TimeNanosecond {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int32
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Time(time) => Ok(Value::Int32(time.nanosecond() as i32)),
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Time],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for TimeNanosecond {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
