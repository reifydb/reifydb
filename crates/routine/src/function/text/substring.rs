// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef, LargeStringArray};
use arrow_schema::FieldRef;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::value::{
	column_view::{ColumnView, ViewData},
	value_type::ValueType,
};

use crate::function::support::{coerce::read_i32, column::utf8_column};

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

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let text_data = ColumnView::try_from(&args[0])?;
		let start_data = ColumnView::try_from(&args[1])?;
		let length_data = ColumnView::try_from(&args[2])?;

		let row_count = ctx.row_count;

		match (&text_data.data, &start_data.data, &length_data.data) {
			(
				ViewData::Utf8 {
					container: text_container,
					bytes_max,
				},
				ViewData::Int32(start_container),
				ViewData::Int32(length_container),
			) => {
				let mut result_data = Vec::with_capacity(row_count);

				for i in 0..row_count {
					let original_str = text_container.value(row_of(text_container.len(), i));
					let start_pos = start_container
						.values()
						.get(row_of(start_container.values().len(), i))
						.copied()
						.unwrap_or(0);
					let length = length_container
						.values()
						.get(row_of(length_container.values().len(), i))
						.copied()
						.unwrap_or(0);

					let chars: Vec<char> = original_str.chars().collect();
					let chars_len = chars.len();

					let start_idx = if start_pos < 0 {
						chars_len.saturating_sub((-start_pos) as usize)
					} else {
						start_pos as usize
					};
					let length_usize = if length < 0 {
						0
					} else {
						length as usize
					};

					let substring = if start_idx >= chars_len {
						String::new()
					} else {
						let end_idx = (start_idx + length_usize).min(chars_len);
						chars[start_idx..end_idx].iter().collect()
					};

					result_data.push(substring);
				}

				Ok(utf8_column(ctx.fragment.text(), *bytes_max, LargeStringArray::from(result_data)))
			}

			(
				ViewData::Utf8 {
					container: text_container,
					bytes_max,
				},
				_,
				_,
			) => {
				let mut result_data = Vec::with_capacity(row_count);

				for i in 0..row_count {
					let original_str = text_container.value(row_of(text_container.len(), i));

					let start_pos = read_i32(&ctx.fragment, &start_data, i)?.unwrap_or(0);

					let length = read_i32(&ctx.fragment, &length_data, i)?.unwrap_or(0);

					let chars: Vec<char> = original_str.chars().collect();
					let chars_len = chars.len();

					let start_idx = if start_pos < 0 {
						chars_len.saturating_sub((-start_pos) as usize)
					} else {
						start_pos as usize
					};
					let length_usize = if length < 0 {
						0
					} else {
						length as usize
					};

					let substring = if start_idx >= chars_len {
						String::new()
					} else {
						let end_idx = (start_idx + length_usize).min(chars_len);
						chars[start_idx..end_idx].iter().collect()
					};

					result_data.push(substring);
				}

				Ok(utf8_column(ctx.fragment.text(), *bytes_max, LargeStringArray::from(result_data)))
			}
			(_, _, _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: text_data.get_type(),
			}),
		}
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
