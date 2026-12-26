// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::function::text::value::{is_integer, text_capacity, value_i64};

pub struct TextRepeat {
	info: RoutineInfo,
}

impl Default for TextRepeat {
	fn default() -> Self {
		Self::new()
	}
}

impl TextRepeat {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("text::repeat"),
		}
	}
}

fn is_integer_value_type(value_type: &ValueType) -> bool {
	matches!(
		value_type,
		ValueType::Int8
			| ValueType::Int16 | ValueType::Int32
			| ValueType::Int64 | ValueType::Int128
			| ValueType::Uint8 | ValueType::Uint16
			| ValueType::Uint32 | ValueType::Uint64
			| ValueType::Uint128
	)
}

impl<'a> Routine<FunctionContext<'a>> for TextRepeat {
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
		if !is_integer(&args[1]) {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![
					ValueType::Int8,
					ValueType::Int16,
					ValueType::Int32,
					ValueType::Int64,
					ValueType::Int128,
					ValueType::Uint8,
					ValueType::Uint16,
					ValueType::Uint32,
					ValueType::Uint64,
					ValueType::Uint128,
				],
				actual: TypeSpec::bare(args[1].get_type()),
			});
		}
		match value_i64(&ctx.fragment, &args[1])? {
			Some(n) if n >= 0 && !text.is_empty() => {
				text_capacity(&ctx.fragment, text.len().checked_mul(n as usize))?;
				Ok(Value::Utf8(text.repeat(n as usize)))
			}
			_ => Ok(Value::Utf8(String::new())),
		}
	}
}

impl Function for TextRepeat {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}

	fn check_types(&self, call: &Fragment, input_types: &[ValueType]) -> Result<(), RoutineError> {
		let (Some(text), Some(count)) = (input_types.first(), input_types.get(1)) else {
			return Ok(());
		};
		if *text != ValueType::Utf8 {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: call.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: TypeSpec::bare(text.clone()),
			});
		}
		if !is_integer_value_type(count) {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: call.clone(),
				argument_index: 1,
				expected: vec![
					ValueType::Int8,
					ValueType::Int16,
					ValueType::Int32,
					ValueType::Int64,
					ValueType::Int128,
					ValueType::Uint8,
					ValueType::Uint16,
					ValueType::Uint32,
					ValueType::Uint64,
					ValueType::Uint128,
				],
				actual: TypeSpec::bare(count.clone()),
			});
		}
		Ok(())
	}
}
