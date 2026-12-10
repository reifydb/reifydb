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

pub struct DateTimeTrunc {
	info: RoutineInfo,
}

impl Default for DateTimeTrunc {
	fn default() -> Self {
		Self::new()
	}
}

impl DateTimeTrunc {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("datetime::trunc"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DateTimeTrunc {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::DateTime
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match (&args[0], &args[1]) {
			(Value::DateTime(dt), Value::Utf8(precision)) => {
				let truncated = match precision.as_str() {
					"year" => DateTime::new(dt.year(), 1, 1, 0, 0, 0, 0),
					"month" => DateTime::new(dt.year(), dt.month(), 1, 0, 0, 0, 0),
					"day" => DateTime::new(dt.year(), dt.month(), dt.day(), 0, 0, 0, 0),
					"hour" => DateTime::new(dt.year(), dt.month(), dt.day(), dt.hour(), 0, 0, 0),
					"minute" => DateTime::new(
						dt.year(),
						dt.month(),
						dt.day(),
						dt.hour(),
						dt.minute(),
						0,
						0,
					),
					"second" => DateTime::new(
						dt.year(),
						dt.month(),
						dt.day(),
						dt.hour(),
						dt.minute(),
						dt.second(),
						0,
					),
					other => {
						return Err(RoutineError::FunctionExecutionFailed {
							function: ctx.fragment.clone(),
							reason: format!("invalid precision: '{}'", other),
						});
					}
				};
				truncated.map(Value::DateTime).ok_or_else(|| RoutineError::FunctionExecutionFailed {
					function: ctx.fragment.clone(),
					reason: "datetime out of range".to_string(),
				})
			}
			(Value::DateTime(_), other) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Utf8],
				actual: TypeSpec::bare(other.get_type()),
			}),
			(other, _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::DateTime],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for DateTimeTrunc {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
