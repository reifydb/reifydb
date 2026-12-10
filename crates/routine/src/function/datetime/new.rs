// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	value_type::{ValueType, type_spec::TypeSpec},
};

pub struct DateTimeNew {
	info: RoutineInfo,
}

impl Default for DateTimeNew {
	fn default() -> Self {
		Self::new()
	}
}

impl DateTimeNew {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("datetime::new"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DateTimeNew {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::DateTime
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match (&args[0], &args[1]) {
			(Value::Date(date), Value::Time(time)) => DateTime::new(
				date.year(),
				date.month(),
				date.day(),
				time.hour(),
				time.minute(),
				time.second(),
				time.nanosecond(),
			)
			.map(Value::DateTime)
			.ok_or_else(|| RoutineError::FunctionExecutionFailed {
				function: ctx.fragment.clone(),
				reason: "datetime out of range".to_string(),
			}),
			(Value::Date(_), other) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Time],
				actual: TypeSpec::bare(other.get_type()),
			}),
			(other, _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Date],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for DateTimeNew {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
