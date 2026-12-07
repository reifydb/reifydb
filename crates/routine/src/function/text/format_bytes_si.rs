// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{ArrayRef, LargeStringArray};
use arrow_schema::FieldRef;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	constraint::bytes::FieldBytes,
	container::decimal_array::decimals,
	value_type::ValueType,
};

use crate::function::{
	support::column::utf8_column,
	text::format_bytes::{
		format_bytes_internal, format_bytes_value, process_decimal_column, process_float_column,
		process_int_column,
	},
};

const SI_UNITS: [&str; 6] = ["B", "KB", "MB", "GB", "TB", "PB"];

pub struct FormatBytesSi {
	info: RoutineInfo,
}

impl Default for FormatBytesSi {
	fn default() -> Self {
		Self::new()
	}
}

impl FormatBytesSi {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("text::format_bytes_si"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for FormatBytesSi {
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
			ViewData::Int8(container) => process_int_column!(container, row_count, 1000.0, &SI_UNITS),
			ViewData::Int16(container) => process_int_column!(container, row_count, 1000.0, &SI_UNITS),
			ViewData::Int32(container) => process_int_column!(container, row_count, 1000.0, &SI_UNITS),
			ViewData::Int64(container) => process_int_column!(container, row_count, 1000.0, &SI_UNITS),
			ViewData::Uint8(container) => process_int_column!(container, row_count, 1000.0, &SI_UNITS),
			ViewData::Uint16(container) => process_int_column!(container, row_count, 1000.0, &SI_UNITS),
			ViewData::Uint32(container) => process_int_column!(container, row_count, 1000.0, &SI_UNITS),
			ViewData::Uint64(container) => process_int_column!(container, row_count, 1000.0, &SI_UNITS),
			ViewData::Float32(container) => {
				process_float_column!(container, row_count, 1000.0, &SI_UNITS)
			}
			ViewData::Float64(container) => {
				process_float_column!(container, row_count, 1000.0, &SI_UNITS)
			}
			ViewData::Decimal(container) => {
				process_decimal_column!(ctx, container, row_count, 1000.0, &SI_UNITS)
			}
			_ => {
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
						ValueType::Uint64,
						ValueType::Float32,
						ValueType::Float64,
						ValueType::DECIMAL,
					],
					actual: data.get_type(),
				});
			}
		};

		Ok(utf8_column(ctx.fragment.text(), FieldBytes::MAX, result_data))
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		format_bytes_value(ctx, &args[0], 1000.0, &SI_UNITS)
	}
}

impl Function for FormatBytesSi {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
