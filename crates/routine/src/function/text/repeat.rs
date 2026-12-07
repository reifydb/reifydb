// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef, LargeStringArray};
use arrow_schema::FieldRef;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		constraint::bytes::FieldBytes,
		value_type::ValueType,
	},
};

use crate::function::{
	support::{coerce::read_i64, column::utf8_column},
	text::value::{is_integer, value_i64},
};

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

fn is_integer_type(data: &ColumnView) -> bool {
	matches!(
		&data.data,
		ViewData::Int8(_)
			| ViewData::Int16(_) | ViewData::Int32(_)
			| ViewData::Int64(_) | ViewData::Int128(_)
			| ViewData::Uint8(_) | ViewData::Uint16(_)
			| ViewData::Uint32(_) | ViewData::Uint64(_)
			| ViewData::Uint128(_)
	)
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

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let str_data = ColumnView::try_from(&args[0])?;
		let count_data = ColumnView::try_from(&args[1])?;

		let row_count = ctx.row_count;

		match &str_data.data {
			ViewData::Utf8 {
				container: str_container,
				..
			} => {
				if !is_integer_type(&count_data) {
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
						actual: count_data.get_type(),
					});
				}

				let mut result_data = Vec::with_capacity(row_count);

				for i in 0..row_count {
					let count = read_i64(&ctx.fragment, &count_data, i)?;

					match count {
						Some(n) if n >= 0 => {
							let s = str_container.value(row_of(str_container.len(), i));
							result_data.push(s.repeat(n as usize));
						}
						Some(_) => {
							result_data.push(String::new());
						}
						None => {
							result_data.push(String::new());
						}
					}
				}

				Ok(utf8_column(
					ctx.fragment.text(),
					FieldBytes::MAX,
					LargeStringArray::from(result_data),
				))
			}
			_ => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: str_data.get_type(),
			}),
		}
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let Value::Utf8(text) = &args[0] else {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: args[0].get_type(),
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
				actual: args[1].get_type(),
			});
		}
		match value_i64(&ctx.fragment, &args[1])? {
			Some(n) if n >= 0 => Ok(Value::Utf8(text.repeat(n as usize))),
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
		let (text, count) = (text.inner_type(), count.inner_type());
		if *text != ValueType::Utf8 {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: call.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: text.clone(),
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
				actual: count.clone(),
			});
		}
		Ok(())
	}
}
