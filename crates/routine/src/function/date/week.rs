// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_arith::temporal::{DatePart, date_part};
use arrow_array::{Array, ArrayRef, Int32Array};
use arrow_schema::FieldRef;
use reifydb_core::value::column::factory::int32_with_bitvec;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		container::temporal_array::dates,
		date::Date,
		value_type::ValueType,
	},
};

use crate::function::support::column::array_column;

pub struct DateWeek {
	info: RoutineInfo,
}

impl Default for DateWeek {
	fn default() -> Self {
		Self::new()
	}
}

impl DateWeek {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("date::week"),
		}
	}
}

fn iso_week_number(date: &Date) -> Result<i32, RoutineError> {
	let days = date.to_days_since_epoch();

	let dow = ((days % 7 + 3) % 7 + 7) % 7 + 1;

	let thursday = days + (4 - dow);

	let thursday_ymd = {
		let d = Date::from_days_since_epoch(thursday).ok_or_else(|| RoutineError::FunctionExecutionFailed {
			function: Fragment::internal("date::week"),
			reason: "failed to compute date from days since epoch".to_string(),
		})?;
		d.year()
	};
	let jan1 = Date::new(thursday_ymd, 1, 1).ok_or_else(|| RoutineError::FunctionExecutionFailed {
		function: Fragment::internal("date::week"),
		reason: "failed to construct Jan 1 date".to_string(),
	})?;
	let jan1_days = jan1.to_days_since_epoch();

	Ok((thursday - jan1_days) / 7 + 1)
}

impl<'a> Routine<FunctionContext<'a>> for DateWeek {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int32
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let data = ColumnView::try_from(&args[0])?;
		let row_count = ctx.row_count;

		let result_data = match &data.data {
			ViewData::Date(container) => {
				let parts = date_part(*container, DatePart::Week).map_err(|err| {
					RoutineError::FunctionExecutionFailed {
						function: ctx.fragment.clone(),
						reason: err.to_string(),
					}
				})?;
				let parts = parts.as_any().downcast_ref::<Int32Array>().ok_or_else(|| {
					RoutineError::FunctionExecutionFailed {
						function: ctx.fragment.clone(),
						reason: "date part of a date column is not a 32 bit integer"
							.to_string(),
					}
				})?;

				if parts.null_count() == 0 && parts.len() == row_count {
					array_column(
						ctx.fragment.text(),
						ValueType::Int32,
						Arc::new(Int32Array::new(parts.values().clone(), None)),
					)
				} else {
					let values = dates(container);
					let mut result = Vec::with_capacity(row_count);
					let mut res_bitvec = Vec::with_capacity(row_count);

					for i in 0..row_count {
						let row = row_of(parts.len(), i);
						if parts.is_valid(row) {
							result.push(parts.value(row));
							res_bitvec.push(true);
						} else if let Some(date) = values.get(row) {
							result.push(iso_week_number(date)?);
							res_bitvec.push(true);
						} else {
							result.push(0);
							res_bitvec.push(false);
						}
					}

					int32_with_bitvec(ctx.fragment.text(), result, res_bitvec)
				}
			}
			_ => {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index: 0,
					expected: vec![ValueType::Date],
					actual: data.get_type(),
				});
			}
		};

		Ok(result_data)
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Date(date) => Ok(Value::Int32(iso_week_number(date)?)),
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Date],
				actual: other.get_type(),
			}),
		}
	}
}

impl Function for DateWeek {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
