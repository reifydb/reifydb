// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef, LargeStringArray};
use arrow_schema::FieldRef;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	constraint::bytes::FieldBytes,
	value_type::ValueType,
};

use crate::function::support::column::utf8_column;

pub struct TextReplace {
	info: RoutineInfo,
}

impl Default for TextReplace {
	fn default() -> Self {
		Self::new()
	}
}

impl TextReplace {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("text::replace"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for TextReplace {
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
		let from_data = ColumnView::try_from(&args[1])?;
		let to_data = ColumnView::try_from(&args[2])?;

		let row_count = ctx.row_count;

		match (&str_data.data, &from_data.data, &to_data.data) {
			(
				ViewData::Utf8 {
					container: str_container,
					..
				},
				ViewData::Utf8 {
					container: from_container,
					..
				},
				ViewData::Utf8 {
					container: to_container,
					..
				},
			) => {
				let mut result_data = Vec::with_capacity(row_count);

				for i in 0..row_count {
					let s = str_container.value(row_of(str_container.len(), i));
					let from = from_container.value(row_of(from_container.len(), i));
					let to = to_container.value(row_of(to_container.len(), i));
					result_data.push(s.replace(from, to));
				}

				Ok(utf8_column(
					ctx.fragment.text(),
					FieldBytes::MAX,
					LargeStringArray::from(result_data),
				))
			}
			(
				ViewData::Utf8 {
					..
				},
				ViewData::Utf8 {
					..
				},
				_,
			) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 2,
				expected: vec![ValueType::Utf8],
				actual: to_data.get_type(),
			}),
			(
				ViewData::Utf8 {
					..
				},
				_,
				_,
			) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Utf8],
				actual: from_data.get_type(),
			}),
			(_, _, _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: str_data.get_type(),
			}),
		}
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match (&args[0], &args[1], &args[2]) {
			(Value::Utf8(text), Value::Utf8(from), Value::Utf8(to)) => {
				Ok(Value::Utf8(text.replace(from.as_str(), to)))
			}
			(Value::Utf8(_), Value::Utf8(_), other) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 2,
				expected: vec![ValueType::Utf8],
				actual: other.get_type(),
			}),
			(Value::Utf8(_), other, _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Utf8],
				actual: other.get_type(),
			}),
			(other, _, _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: other.get_type(),
			}),
		}
	}
}

impl Function for TextReplace {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(3)
	}
}
