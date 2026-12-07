// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{Value, value_type::ValueType};

pub struct IsSome {
	info: RoutineInfo,
}

impl Default for IsSome {
	fn default() -> Self {
		Self::new()
	}
}

impl IsSome {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("is::some"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for IsSome {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Bool
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn execute(&self, _ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		Ok(Value::Bool(!matches!(args[0], Value::None { .. })))
	}
}

impl Function for IsSome {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
