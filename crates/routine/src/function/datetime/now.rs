// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{Value, datetime::DateTime, value_type::ValueType};

pub struct DateTimeNow {
	info: RoutineInfo,
}

impl Default for DateTimeNow {
	fn default() -> Self {
		Self::new()
	}
}

impl DateTimeNow {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("datetime::now"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DateTimeNow {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::DateTime
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, _args: &[Value]) -> Result<Value, RoutineError> {
		let millis = ctx.statement.time.to_millis();
		Ok(Value::DateTime(DateTime::from_epoch_millis(millis)?))
	}
}

impl Function for DateTimeNow {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(0)
	}
}
