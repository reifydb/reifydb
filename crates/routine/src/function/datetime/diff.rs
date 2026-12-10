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

pub struct DateTimeDiff {
	info: RoutineInfo,
}

impl Default for DateTimeDiff {
	fn default() -> Self {
		Self::new()
	}
}

impl DateTimeDiff {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("datetime::diff"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DateTimeDiff {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Duration
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match (&args[0], &args[1]) {
			(Value::DateTime(dt1), Value::DateTime(dt2)) => {
				let diff_nanos = dt1.to_nanos().checked_sub(dt2.to_nanos()).ok_or_else(|| {
					RoutineError::FunctionExecutionFailed {
						function: ctx.fragment.clone(),
						reason: "datetime difference out of range".to_string(),
					}
				})?;
				Ok(Value::Duration(Duration::from_nanoseconds(diff_nanos)?))
			}
			(Value::DateTime(_), other) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::DateTime],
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

impl Function for DateTimeDiff {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
