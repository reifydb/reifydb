// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{Value, datetime::DateTime, value_type::ValueType};

use crate::function::duration::integer::integer_i64;

pub struct DateTimeFromEpoch {
	info: RoutineInfo,
}

impl Default for DateTimeFromEpoch {
	fn default() -> Self {
		Self::new()
	}
}

impl DateTimeFromEpoch {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("datetime::from_epoch"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DateTimeFromEpoch {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::DateTime
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let value = integer_i64(&ctx.fragment, 0, &args[0])?;
		Ok(Value::DateTime(DateTime::from_epoch_secs(value)?))
	}
}

impl Function for DateTimeFromEpoch {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
