// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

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
		let reported = match ctx.input_types.first() {
			Some(TypeSpec {
				value_type: ValueType::Any,
				..
			})
			| None => match &args[0] {
				Value::None {
					inner,
				} => TypeSpec::optional(inner.clone()),
				Value::Any(inner) => TypeSpec::bare(inner.get_type()),
				other => TypeSpec::bare(other.get_type()),
			},
			Some(declared) => declared.clone(),
		};
		Ok(Value::Utf8(reported.to_string()))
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
