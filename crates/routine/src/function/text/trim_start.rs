// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

pub struct TextTrimStart {
	info: RoutineInfo,
}

impl Default for TextTrimStart {
	fn default() -> Self {
		Self::new()
	}
}

impl TextTrimStart {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("text::trim_start"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for TextTrimStart {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Utf8
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Utf8(text) => Ok(Value::Utf8(text.trim_start().to_string())),
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for TextTrimStart {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
