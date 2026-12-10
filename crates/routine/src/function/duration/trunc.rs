// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	duration::Duration,
	value_type::{ValueType, type_spec::TypeSpec},
};

pub struct DurationTrunc {
	info: RoutineInfo,
}

impl Default for DurationTrunc {
	fn default() -> Self {
		Self::new()
	}
}

impl DurationTrunc {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("duration::trunc"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DurationTrunc {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Duration
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match (&args[0], &args[1]) {
			(Value::Duration(dur), Value::Utf8(precision)) => {
				let months = dur.get_months();
				let days = dur.get_days();
				let nanos = dur.get_nanos();
				let truncated = match precision.as_str() {
					"year" => Duration::new((months / 12) * 12, 0, 0)?,
					"month" => Duration::new(months, 0, 0)?,
					"day" => Duration::new(months, days, 0)?,
					"hour" => Duration::new(
						months,
						days,
						(nanos / 3_600_000_000_000) * 3_600_000_000_000,
					)?,
					"minute" => {
						Duration::new(months, days, (nanos / 60_000_000_000) * 60_000_000_000)?
					}
					"second" => {
						Duration::new(months, days, (nanos / 1_000_000_000) * 1_000_000_000)?
					}
					"millis" => Duration::new(months, days, (nanos / 1_000_000) * 1_000_000)?,
					other => {
						return Err(RoutineError::FunctionExecutionFailed {
							function: ctx.fragment.clone(),
							reason: format!("invalid precision: '{}'", other),
						});
					}
				};
				Ok(Value::Duration(truncated))
			}
			(Value::Duration(_), other) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Utf8],
				actual: TypeSpec::bare(other.get_type()),
			}),
			(other, _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Duration],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for DurationTrunc {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
