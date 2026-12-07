// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{Value, duration::Duration, value_type::ValueType};

use crate::function::duration::integer::integer_i64;

pub struct DurationMillis {
	info: RoutineInfo,
}

impl Default for DurationMillis {
	fn default() -> Self {
		Self::new()
	}
}

impl DurationMillis {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("duration::millis"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DurationMillis {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Duration
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let value = integer_i64(&ctx.fragment, 0, &args[0])?;
		Ok(Value::Duration(Duration::from_milliseconds(value)?))
	}
}

impl Function for DurationMillis {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
