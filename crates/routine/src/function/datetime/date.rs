// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

pub struct DateTimeDate {
	info: RoutineInfo,
}

impl Default for DateTimeDate {
	fn default() -> Self {
		Self::new()
	}
}

impl DateTimeDate {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("datetime::date"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DateTimeDate {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Date
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::DateTime(dt) => Ok(Value::Date(dt.date())),
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::DateTime],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for DateTimeDate {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
