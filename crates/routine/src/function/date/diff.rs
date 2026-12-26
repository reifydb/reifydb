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

pub struct DateDiff {
	info: RoutineInfo,
}

impl Default for DateDiff {
	fn default() -> Self {
		Self::new()
	}
}

impl DateDiff {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("date::diff"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DateDiff {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Duration
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match (&args[0], &args[1]) {
			(Value::Date(d1), Value::Date(d2)) => {
				let diff_days = d1.to_days_since_epoch() as i64 - d2.to_days_since_epoch() as i64;
				Ok(Value::Duration(Duration::from_days(diff_days)?))
			}
			(Value::Date(_), other) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Date],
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

impl Function for DateDiff {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
