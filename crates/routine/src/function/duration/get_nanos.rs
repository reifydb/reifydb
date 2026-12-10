// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

pub struct DurationGetNanos {
	info: RoutineInfo,
}

impl Default for DurationGetNanos {
	fn default() -> Self {
		Self::new()
	}
}

impl DurationGetNanos {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("duration::get_nanos"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DurationGetNanos {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int64
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Duration(duration) => Ok(Value::Int64(duration.get_nanos())),
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Duration],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for DurationGetNanos {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
