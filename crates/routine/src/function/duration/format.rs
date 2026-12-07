// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef};
use arrow_schema::FieldRef;
use reifydb_core::value::column::factory::utf8;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	container::{temporal_array::durations, varlen_array},
	value_type::ValueType,
};

pub struct DurationFormat {
	info: RoutineInfo,
}

impl Default for DurationFormat {
	fn default() -> Self {
		Self::new()
	}
}

impl DurationFormat {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("duration::format"),
		}
	}
}

fn format_duration(months: i32, days: i32, nanos: i64, fmt: &str) -> Result<String, String> {
	let years = months / 12;
	let remaining_months = months % 12;

	let total_seconds = nanos / 1_000_000_000;
	let remaining_nanos = (nanos % 1_000_000_000).unsigned_abs();

	let hours = (total_seconds / 3600) % 24;
	let minutes = (total_seconds % 3600) / 60;
	let seconds = total_seconds % 60;

	let mut result = String::new();
	let mut chars = fmt.chars().peekable();

	while let Some(ch) = chars.next() {
		if ch == '%' {
			match chars.next() {
				Some('Y') => result.push_str(&format!("{}", years)),
				Some('M') => result.push_str(&format!("{}", remaining_months)),
				Some('D') => result.push_str(&format!("{}", days)),
				Some('h') => result.push_str(&format!("{}", hours)),
				Some('m') => result.push_str(&format!("{}", minutes)),
				Some('s') => result.push_str(&format!("{}", seconds)),
				Some('f') => result.push_str(&format!("{:09}", remaining_nanos)),
				Some('%') => result.push('%'),
				Some(c) => return Err(format!("invalid format specifier: '%{}'", c)),
				None => return Err("unexpected end of format string after '%'".to_string()),
			}
		} else {
			result.push(ch);
		}
	}

	Ok(result)
}

impl<'a> Routine<FunctionContext<'a>> for DurationFormat {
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
		let dur_data = ColumnView::try_from(&args[0])?;
		let fmt_data = ColumnView::try_from(&args[1])?;

		match (&dur_data.data, &fmt_data.data) {
			(
				ViewData::Duration(dur_container),
				ViewData::Utf8 {
					container: fmt_container,
					..
				},
			) => {
				let row_count = ctx.row_count;
				let mut result_data = Vec::with_capacity(row_count);

				for i in 0..row_count {
					match (
						durations(dur_container).get(row_of(dur_container.len(), i)),
						varlen_array::get(fmt_container, row_of(fmt_container.len(), i)),
					) {
						(Some(d), Some(fmt_str)) => {
							match format_duration(
								d.get_months(),
								d.get_days(),
								d.get_nanos(),
								fmt_str,
							) {
								Ok(formatted) => {
									result_data.push(formatted);
								}
								Err(reason) => {
									return Err(
										RoutineError::FunctionExecutionFailed {
											function: ctx.fragment.clone(),
											reason,
										},
									);
								}
							}
						}
						_ => {
							result_data.push(String::new());
						}
					}
				}

				let final_data = utf8(ctx.fragment.text(), result_data);
				Ok(final_data)
			}
			(ViewData::Duration(_), _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Utf8],
				actual: fmt_data.get_type(),
			}),
			(_, _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Duration],
				actual: dur_data.get_type(),
			}),
		}
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match (&args[0], &args[1]) {
			(Value::Duration(d), Value::Utf8(fmt_str)) => {
				format_duration(d.get_months(), d.get_days(), d.get_nanos(), fmt_str)
					.map(Value::Utf8)
					.map_err(|reason| RoutineError::FunctionExecutionFailed {
						function: ctx.fragment.clone(),
						reason,
					})
			}
			(Value::Duration(_), other) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Utf8],
				actual: other.get_type(),
			}),
			(other, _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Duration],
				actual: other.get_type(),
			}),
		}
	}
}

impl Function for DurationFormat {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
