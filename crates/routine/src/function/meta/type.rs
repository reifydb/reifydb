// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{Value, value_type::ValueType};

pub struct Type {
	info: RoutineInfo,
}

impl Default for Type {
	fn default() -> Self {
		Self::new()
	}
}

impl Type {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("meta::type"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Type {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Utf8
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let declared = match ctx.input_types.first() {
			Some(declared) => declared.clone(),
			None => args[0].get_type(),
		};
		Ok(Value::Utf8(declared.to_string()))
	}
}

impl Function for Type {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
