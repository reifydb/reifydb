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

const NANOS_PER_DAY: i64 = 86_400_000_000_000;

pub struct TimeSubtract {
	info: RoutineInfo,
}

impl Default for TimeSubtract {
	fn default() -> Self {
		Self::new()
	}
}

impl TimeSubtract {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("time::subtract"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for TimeSubtract {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Time
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match (&args[0], &args[1]) {
			(Value::Time(time), Value::Duration(dur)) => {
				let time_nanos = time.to_nanos_since_midnight() as i64;
				let dur_nanos = dur.get_nanos() + dur.get_days() as i64 * NANOS_PER_DAY;
				let result_nanos = (time_nanos - dur_nanos).rem_euclid(NANOS_PER_DAY);
				Ok(Value::Time(
					Time::from_nanos_since_midnight(result_nanos as u64).unwrap_or_default(),
				))
			}
			(Value::Time(_), other) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Duration],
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

impl Function for TimeSubtract {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
