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

use crate::function::support::column::utf8_column;

const IEC_UNITS: [&str; 6] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];

pub(crate) fn format_bytes_internal(bytes: i64, base: f64, units: &[&str]) -> String {
	if bytes == 0 {
		return "0 B".to_string();
	}

	let bytes_abs = bytes.unsigned_abs() as f64;
	let sign = if bytes < 0 {
		"-"
	} else {
		""
	};

	let mut unit_index = 0;
	let mut value = bytes_abs;

	while value >= base && unit_index < units.len() - 1 {
		value /= base;
		unit_index += 1;
	}

	if unit_index == 0 {
		format!("{}{} {}", sign, bytes_abs as i64, units[0])
	} else if value == value.floor() {
		format!("{}{} {}", sign, value as i64, units[unit_index])
	} else {
		let formatted = format!("{:.2}", value);
		let trimmed = formatted.trim_end_matches('0').trim_end_matches('.');
		format!("{}{} {}", sign, trimmed, units[unit_index])
	}
}

pub(crate) fn format_bytes_value(
	ctx: &FunctionContext,
	value: &Value,
	base: f64,
	units: &[&str],
) -> Result<Value, RoutineError> {
	let bytes = match value {
		Value::Int8(v) => *v as i64,
		Value::Int16(v) => *v as i64,
		Value::Int32(v) => *v as i64,
		Value::Int64(v) => *v,
		Value::Uint8(v) => *v as i64,
		Value::Uint16(v) => *v as i64,
		Value::Uint32(v) => *v as i64,
		Value::Uint64(v) => *v as i64,
		Value::Float32(v) => v.value() as i64,
		Value::Float64(v) => v.value() as i64,
		Value::Decimal(v) => {
			v.trunc().to_i128().and_then(|bytes| i64::try_from(bytes).ok()).ok_or_else(|| {
				RoutineError::FunctionExecutionFailed {
					function: ctx.fragment.clone(),
					reason: format!("{v} is out of range for {}", ValueType::Int64),
				}
			})?
		}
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
					ValueType::Uint64,
					ValueType::Float32,
					ValueType::Float64,
					ValueType::DECIMAL,
				],
				actual: other.get_type(),
			});
		}
	};
	Ok(Value::Utf8(format_bytes_internal(bytes, base, units)))
}

#[macro_export]
macro_rules! process_int_column {
	($container:expr, $row_count:expr, $base:expr, $units:expr) => {{
		let mut result_data = Vec::with_capacity($row_count);

		for i in 0..$row_count {
			if let Some(&value) = $container
				.values()
				.get(reifydb_routine_abi::broadcast::row_of($container.values().len(), i))
			{
				result_data.push(format_bytes_internal(value as i64, $base, $units));
			} else {
				result_data.push(String::new());
			}
		}

		LargeStringArray::from(result_data)
	}};
}

#[macro_export]
macro_rules! process_float_column {
	($container:expr, $row_count:expr, $base:expr, $units:expr) => {{
		let mut result_data = Vec::with_capacity($row_count);

		for i in 0..$row_count {
			if let Some(&value) = $container
				.values()
				.get(reifydb_routine_abi::broadcast::row_of($container.values().len(), i))
			{
				result_data.push(format_bytes_internal(value as i64, $base, $units));
			} else {
				result_data.push(String::new());
			}
		}

		LargeStringArray::from(result_data)
	}};
}

#[macro_export]
macro_rules! process_decimal_column {
	($ctx:expr, $container:expr, $row_count:expr, $base:expr, $units:expr) => {{
		let mut result_data = Vec::with_capacity($row_count);

		let values = decimals($container);
		for i in 0..$row_count {
			let value = values[reifydb_routine_abi::broadcast::row_of(values.len(), i)].clone();
			let bytes = value.trunc().to_i128().and_then(|bytes| i64::try_from(bytes).ok()).ok_or_else(
				|| RoutineError::FunctionExecutionFailed {
					function: $ctx.fragment.clone(),
					reason: format!("{value} is out of range for {}", ValueType::Int64),
				},
			)?;
			result_data.push(format_bytes_internal(bytes, $base, $units));
		}

		LargeStringArray::from(result_data)
	}};
}

pub struct FormatBytes {
	info: RoutineInfo,
}

impl Default for FormatBytes {
	fn default() -> Self {
		Self::new()
	}
}

impl FormatBytes {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("text::format_bytes"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for FormatBytes {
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
			ViewData::Int8(container) => process_int_column!(container, row_count, 1024.0, &IEC_UNITS),
			ViewData::Int16(container) => process_int_column!(container, row_count, 1024.0, &IEC_UNITS),
			ViewData::Int32(container) => process_int_column!(container, row_count, 1024.0, &IEC_UNITS),
			ViewData::Int64(container) => process_int_column!(container, row_count, 1024.0, &IEC_UNITS),
			ViewData::Uint8(container) => process_int_column!(container, row_count, 1024.0, &IEC_UNITS),
			ViewData::Uint16(container) => process_int_column!(container, row_count, 1024.0, &IEC_UNITS),
			ViewData::Uint32(container) => process_int_column!(container, row_count, 1024.0, &IEC_UNITS),
			ViewData::Uint64(container) => process_int_column!(container, row_count, 1024.0, &IEC_UNITS),
			ViewData::Float32(container) => {
				process_float_column!(container, row_count, 1024.0, &IEC_UNITS)
			}
			ViewData::Float64(container) => {
				process_float_column!(container, row_count, 1024.0, &IEC_UNITS)
			}
			ViewData::Decimal(container) => {
				process_decimal_column!(ctx, container, row_count, 1024.0, &IEC_UNITS)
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
		format_bytes_value(ctx, &args[0], 1024.0, &IEC_UNITS)
	}
}

impl Function for FormatBytes {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}

pub(crate) use process_decimal_column;
pub(crate) use process_float_column;
pub(crate) use process_int_column;
