// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::function::text::value::value_i32;

pub struct TextSubstring {
	info: RoutineInfo,
}

impl Default for TextSubstring {
	fn default() -> Self {
		Self::new()
	}
}

impl TextSubstring {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("text::substring"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for TextSubstring {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Utf8
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let Value::Utf8(text) = &args[0] else {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: TypeSpec::bare(args[0].get_type()),
			});
		};
		let start_pos = value_i32(&ctx.fragment, &args[1])?.unwrap_or(0);
		let length = value_i32(&ctx.fragment, &args[2])?.unwrap_or(0);

		let chars: Vec<char> = text.chars().collect();
		let chars_len = chars.len();

		let start_idx = if start_pos < 0 {
			chars_len.saturating_sub(start_pos.unsigned_abs() as usize)
		} else {
			start_pos as usize
		};
		let length_usize = if length < 0 {
			0
		} else {
			length as usize
		};

		if start_idx >= chars_len {
			return Ok(Value::Utf8(String::new()));
		}
		let end_idx = (start_idx + length_usize).min(chars_len);
		Ok(Value::Utf8(chars[start_idx..end_idx].iter().collect()))
	}
}

impl Function for TextSubstring {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(3)
	}
}
