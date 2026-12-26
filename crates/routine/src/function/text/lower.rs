// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::function::text::value::{case_bytes, text_capacity};

pub struct TextLower {
	info: RoutineInfo,
}

impl Default for TextLower {
	fn default() -> Self {
		Self::new()
	}
}

impl TextLower {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("text::lower"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for TextLower {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Utf8
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Utf8(text) => {
				text_capacity(&ctx.fragment, Some(case_bytes(text, char::to_lowercase)))?;
				Ok(Value::Utf8(text.to_lowercase()))
			}
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for TextLower {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
