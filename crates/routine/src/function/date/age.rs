// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::{
	error::TypeError,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		container::temporal_array::{dates, duration_array},
		date::Date,
		duration::Duration,
		value_type::ValueType,
	},
};

use crate::function::support::column::array_column;

pub struct DateAge {
	info: RoutineInfo,
}

impl Default for DateAge {
	fn default() -> Self {
		Self::new()
	}
}

impl DateAge {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("date::age"),
		}
	}
}

pub fn date_age(d1: &Date, d2: &Date) -> Result<Duration, Box<TypeError>> {
	let y1 = d1.year();
	let m1 = d1.month() as i32;
	let day1 = d1.day() as i32;

	let y2 = d2.year();
	let m2 = d2.month() as i32;
	let day2 = d2.day() as i32;

	let mut years = y1 - y2;
	let mut months = m1 - m2;
	let mut days = day1 - day2;

	if days < 0 {
		months -= 1;

		let borrow_month = if m1 - 1 < 1 {
			12
		} else {
			m1 - 1
		};
		let borrow_year = if m1 - 1 < 1 {
			y1 - 1
		} else {
			y1
		};
		days += Date::days_in_month(borrow_year, borrow_month as u32) as i32;
	}

	if months < 0 {
		years -= 1;
		months += 12;
	}

	let total_months = years * 12 + months;
	Duration::new(total_months, days, 0)
}

impl<'a> Routine<FunctionContext<'a>> for DateAge {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Duration
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let data1 = ColumnView::try_from(&args[0])?;
		let data2 = ColumnView::try_from(&args[1])?;
		let row_count = ctx.row_count;

		let result_data = match (&data1.data, &data2.data) {
			(ViewData::Date(container1), ViewData::Date(container2)) => {
				let mut container = Vec::with_capacity(row_count);

				for i in 0..row_count {
					match (
						dates(container1).get(row_of(data1.len(), i)),
						dates(container2).get(row_of(data2.len(), i)),
					) {
						(Some(d1), Some(d2)) => {
							container.push(date_age(d1, d2)?);
						}
						_ => container.push(Duration::default()),
					}
				}

				array_column(
					ctx.fragment.text(),
					ValueType::Duration,
					Arc::new(duration_array(container)),
				)
			}
			(ViewData::Date(_), _) => {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index: 1,
					expected: vec![ValueType::Date],
					actual: data2.get_type(),
				});
			}
			(_, _) => {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index: 0,
					expected: vec![ValueType::Date],
					actual: data1.get_type(),
				});
			}
		};

		Ok(result_data)
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match (&args[0], &args[1]) {
			(Value::Date(d1), Value::Date(d2)) => Ok(Value::Duration(date_age(d1, d2)?)),
			(Value::Date(_), other) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Date],
				actual: other.get_type(),
			}),
			(other, _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Date],
				actual: other.get_type(),
			}),
		}
	}
}

impl Function for DateAge {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
