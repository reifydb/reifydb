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

pub struct DateTimeDayOfYear {
	info: RoutineInfo,
}

impl Default for DateTimeDayOfYear {
	fn default() -> Self {
		Self::new()
	}
}

impl DateTimeDayOfYear {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("datetime::day_of_year"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DateTimeDayOfYear {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int32
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::DateTime(dt) => {
				let date = dt.date();
				let jan1 = Date::new(date.year(), 1, 1).ok_or_else(|| {
					RoutineError::FunctionExecutionFailed {
						function: ctx.fragment.clone(),
						reason: "failed to construct Jan 1 date".to_string(),
					}
				})?;
				Ok(Value::Int32(date.to_days_since_epoch() - jan1.to_days_since_epoch() + 1))
			}
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::DateTime],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for DateTimeDayOfYear {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
