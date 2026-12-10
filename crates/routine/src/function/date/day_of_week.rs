// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

pub struct DateDayOfWeek {
	info: RoutineInfo,
}

impl Default for DateDayOfWeek {
	fn default() -> Self {
		Self::new()
	}
}

impl DateDayOfWeek {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("date::day_of_week"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DateDayOfWeek {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int32
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Date(date) => {
				let days = date.to_days_since_epoch();
				Ok(Value::Int32(((days % 7 + 3) % 7 + 7) % 7 + 1))
			}
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Date],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for DateDayOfWeek {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
