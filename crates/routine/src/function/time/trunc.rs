// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	time::Time,
	value_type::{ValueType, type_spec::TypeSpec},
};

pub struct TimeTrunc {
	info: RoutineInfo,
}

impl Default for TimeTrunc {
	fn default() -> Self {
		Self::new()
	}
}

impl TimeTrunc {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("time::trunc"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for TimeTrunc {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Time
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match (&args[0], &args[1]) {
			(Value::Time(t), Value::Utf8(precision)) => {
				let truncated = match precision.as_str() {
					"hour" => Time::new(t.hour(), 0, 0, 0),
					"minute" => Time::new(t.hour(), t.minute(), 0, 0),
					"second" => Time::new(t.hour(), t.minute(), t.second(), 0),
					other => {
						return Err(RoutineError::FunctionExecutionFailed {
							function: ctx.fragment.clone(),
							reason: format!("invalid precision: '{}'", other),
						});
					}
				};
				Ok(Value::Time(truncated.unwrap_or_default()))
			}
			(Value::Time(_), other) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Utf8],
				actual: TypeSpec::bare(other.get_type()),
			}),
			(other, _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Time],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for TimeTrunc {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
