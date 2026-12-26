// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::function::text::value::text_capacity;

pub struct TextPadRight {
	info: RoutineInfo,
}

impl Default for TextPadRight {
	fn default() -> Self {
		Self::new()
	}
}

impl TextPadRight {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("text::pad_right"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for TextPadRight {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Utf8
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let Value::Utf8(pad) = &args[2] else {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 2,
				expected: vec![ValueType::Utf8],
				actual: TypeSpec::bare(args[2].get_type()),
			});
		};
		let Value::Utf8(text) = &args[0] else {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: TypeSpec::bare(args[0].get_type()),
			});
		};
		let target_len = match &args[1] {
			Value::Int8(v) => *v as i64,
			Value::Int16(v) => *v as i64,
			Value::Int32(v) => *v as i64,
			Value::Int64(v) => *v,
			Value::Uint8(v) => *v as i64,
			Value::Uint16(v) => *v as i64,
			Value::Uint32(v) => *v as i64,
			other => {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index: 1,
					expected: vec![
						ValueType::Int8,
						ValueType::Int16,
						ValueType::Int32,
						ValueType::Int64,
					],
					actual: TypeSpec::bare(other.get_type()),
				});
			}
		};
		if target_len < 0 {
			return Ok(Value::Utf8(String::new()));
		}
		let char_count = text.chars().count();
		let target = target_len as usize;
		let pad_chars: Vec<char> = pad.chars().collect();
		if char_count >= target || pad_chars.is_empty() {
			return Ok(Value::Utf8(text.clone()));
		}
		let needed = target - char_count;
		let widest = pad_chars.iter().map(|c| c.len_utf8()).max().unwrap_or(0);
		let bytes = needed.checked_mul(widest).and_then(|padding| padding.checked_add(text.len()));
		let capacity = text_capacity(&ctx.fragment, bytes)?;
		let mut padded = String::with_capacity(capacity);
		padded.push_str(text);
		for j in 0..needed {
			padded.push(pad_chars[j % pad_chars.len()]);
		}
		Ok(Value::Utf8(padded))
	}
}

impl Function for TextPadRight {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(3)
	}
}
