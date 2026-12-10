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

pub struct DateEndOfMonth {
	info: RoutineInfo,
}

impl Default for DateEndOfMonth {
	fn default() -> Self {
		Self::new()
	}
}

impl DateEndOfMonth {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("date::end_of_month"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DateEndOfMonth {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Date
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Date(date) => {
				let year = date.year();
				let month = date.month();
				let last_day = Date::days_in_month(year, month);
				Ok(Value::Date(Date::new(year, month, last_day).unwrap_or_default()))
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

impl Function for DateEndOfMonth {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
