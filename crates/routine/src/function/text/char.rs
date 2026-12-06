// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{ArrayRef, LargeStringArray};
use arrow_schema::FieldRef;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::value::{
	column_view::{ColumnView, ViewData},
	constraint::bytes::FieldBytes,
	value_type::ValueType,
};

use crate::function::support::column::utf8_column;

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

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let data = ColumnView::try_from(&args[0])?;
		let row_count = ctx.row_count;

		let result_data = match &data.data {
			ViewData::Int1(c) => convert_to_char(ctx, row_count, |i| {
				c.values().get(row_of(c.values().len(), i)).map(|&v| v as i128)
			})?,
			ViewData::Int16(c) => convert_to_char(ctx, row_count, |i| {
				c.values().get(row_of(c.values().len(), i)).map(|&v| v as i128)
			})?,
			ViewData::Int32(c) => convert_to_char(ctx, row_count, |i| {
				c.values().get(row_of(c.values().len(), i)).map(|&v| v as i128)
			})?,
			ViewData::Int64(c) => convert_to_char(ctx, row_count, |i| {
				c.values().get(row_of(c.values().len(), i)).map(|&v| v as i128)
			})?,
			ViewData::Uint1(c) => convert_to_char(ctx, row_count, |i| {
				c.values().get(row_of(c.values().len(), i)).map(|&v| v as i128)
			})?,
			ViewData::Uint16(c) => convert_to_char(ctx, row_count, |i| {
				c.values().get(row_of(c.values().len(), i)).map(|&v| v as i128)
			})?,
			ViewData::Uint32(c) => convert_to_char(ctx, row_count, |i| {
				c.values().get(row_of(c.values().len(), i)).map(|&v| v as i128)
			})?,
			_ => {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index: 0,
					expected: vec![
						ValueType::Int1,
						ValueType::Int16,
						ValueType::Int32,
						ValueType::Int64,
						ValueType::Uint1,
						ValueType::Uint16,
						ValueType::Uint32,
					],
					actual: data.get_type(),
				});
			}
		};

		Ok(utf8_column(ctx.fragment.text(), FieldBytes::MAX, result_data))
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

fn convert_to_char<F>(ctx: &FunctionContext, row_count: usize, get_value: F) -> Result<LargeStringArray, RoutineError>
where
	F: Fn(usize) -> Option<i128>,
{
	let mut result_data = Vec::with_capacity(row_count);

	for i in 0..row_count {
		match get_value(i) {
			Some(code_point) => {
				let ch = u32::try_from(code_point).ok().and_then(char::from_u32).ok_or_else(|| {
					failed(ctx, format!("{code_point} is not a character code point"))
				})?;
				result_data.push(ch.to_string());
			}
			None => {
				result_data.push(String::new());
			}
		}
	}

	Ok(LargeStringArray::from(result_data))
}
