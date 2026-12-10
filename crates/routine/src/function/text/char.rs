// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

fn failed(ctx: &FunctionContext, reason: String) -> RoutineError {
	RoutineError::FunctionExecutionFailed {
		function: ctx.fragment.clone(),
		reason,
	}
}

pub struct TextChar {
	info: RoutineInfo,
}

impl Default for TextChar {
	fn default() -> Self {
		Self::new()
	}
}

impl TextChar {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("text::char"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for TextChar {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Utf8
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let code_point = match &args[0] {
			Value::Int8(v) => *v as i128,
			Value::Int16(v) => *v as i128,
			Value::Int32(v) => *v as i128,
			Value::Int64(v) => *v as i128,
			Value::Uint8(v) => *v as i128,
			Value::Uint16(v) => *v as i128,
			Value::Uint32(v) => *v as i128,
			other => {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index: 0,
					expected: vec![
						ValueType::Int8,
						ValueType::Int16,
						ValueType::Int32,
						ValueType::Int64,
						ValueType::Uint8,
						ValueType::Uint16,
						ValueType::Uint32,
					],
					actual: TypeSpec::bare(other.get_type()),
				});
			}
		};
		let ch = u32::try_from(code_point)
			.ok()
			.and_then(char::from_u32)
			.ok_or_else(|| failed(ctx, format!("{code_point} is not a character code point")))?;
		Ok(Value::Utf8(ch.to_string()))
	}
}

impl Function for TextChar {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
