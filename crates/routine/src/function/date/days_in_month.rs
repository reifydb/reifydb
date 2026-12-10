// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	date::Date,
	value_type::{ValueType, type_spec::TypeSpec},
};

pub struct DateDaysInMonth {
	info: RoutineInfo,
}

impl Default for DateDaysInMonth {
	fn default() -> Self {
		Self::new()
	}
}

impl DateDaysInMonth {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("date::days_in_month"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DateDaysInMonth {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int32
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Date(date) => Ok(Value::Int32(Date::days_in_month(date.year(), date.month()) as i32)),
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Date],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for DateDaysInMonth {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
