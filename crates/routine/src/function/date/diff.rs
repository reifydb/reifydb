// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	container::temporal_array::{dates, duration_array},
	duration::Duration,
	value_type::ValueType,
};

use crate::function::support::column::array_column;

pub struct DateDiff {
	info: RoutineInfo,
}

impl Default for DateDiff {
	fn default() -> Self {
		Self::new()
	}
}

impl DateDiff {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("date::diff"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DateDiff {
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
							let diff_days = (d1.to_days_since_epoch()
								- d2.to_days_since_epoch()) as i64;
							container.push(Duration::from_days(diff_days)?);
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
			(Value::Date(d1), Value::Date(d2)) => {
				let diff_days = (d1.to_days_since_epoch() - d2.to_days_since_epoch()) as i64;
				Ok(Value::Duration(Duration::from_days(diff_days)?))
			}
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

impl Function for DateDiff {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
