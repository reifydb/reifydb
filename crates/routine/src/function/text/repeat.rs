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
	constraint::bytes::FieldBytes,
	value_type::ValueType,
};

use crate::function::support::{coerce::read_i64, column::utf8_column};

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
		ViewData::Int1(_)
			| ViewData::Int16(_) | ViewData::Int32(_)
			| ViewData::Int64(_) | ViewData::Int128(_)
			| ViewData::Uint1(_) | ViewData::Uint16(_)
			| ViewData::Uint32(_) | ViewData::Uint64(_)
			| ViewData::Uint128(_)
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
							ValueType::Int1,
							ValueType::Int16,
							ValueType::Int32,
							ValueType::Int64,
							ValueType::Int128,
							ValueType::Uint1,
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
}

impl Function for TextRepeat {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
