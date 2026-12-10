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

pub struct DateTrunc {
	info: RoutineInfo,
}

impl Default for DateTrunc {
	fn default() -> Self {
		Self::new()
	}
}

impl DateTrunc {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("date::trunc"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DateTrunc {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Date
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match (&args[0], &args[1]) {
			(Value::Date(d), Value::Utf8(precision)) => {
				let truncated = match precision.as_str() {
					"year" => Date::new(d.year(), 1, 1),
					"month" => Date::new(d.year(), d.month(), 1),
					other => {
						return Err(RoutineError::FunctionExecutionFailed {
							function: ctx.fragment.clone(),
							reason: format!("invalid precision: '{}'", other),
						});
					}
				};
				Ok(Value::Date(truncated.unwrap_or_default()))
			}
			(Value::Date(_), other) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Utf8],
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

impl Function for DateTrunc {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
