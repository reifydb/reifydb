// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::factory::duration;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	container::temporal_array::datetimes,
	duration::Duration,
	value_type::ValueType,
};

pub struct DateTimeDiff {
	info: RoutineInfo,
}

impl Default for DateTimeDiff {
	fn default() -> Self {
		Self::new()
	}
}

impl DateTimeDiff {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("datetime::diff"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DateTimeDiff {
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
		let data1_len = data1.len();
		let data2_len = data2.len();
		let row_count = ctx.row_count;

		let result_data = match (&data1.data, &data2.data) {
			(ViewData::DateTime(container1), ViewData::DateTime(container2)) => {
				let mut container = Vec::with_capacity(row_count);

				for i in 0..row_count {
					match (
						datetimes(container1).get(row_of(data1_len, i)),
						datetimes(container2).get(row_of(data2_len, i)),
					) {
						(Some(dt1), Some(dt2)) => {
							let diff_nanos = dt1
								.to_nanos()
								.checked_sub(dt2.to_nanos())
								.ok_or_else(|| {
									RoutineError::FunctionExecutionFailed {
									function: ctx.fragment.clone(),
									reason: "datetime difference out of range".to_string(),
								}
								})?;
							container.push(Duration::from_nanoseconds(diff_nanos)?);
						}
						_ => container.push(Duration::default()),
					}
				}

				duration(ctx.fragment.text(), container)
			}
			(ViewData::DateTime(_), _) => {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index: 1,
					expected: vec![ValueType::DateTime],
					actual: data2.get_type(),
				});
			}
			(_, _) => {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index: 0,
					expected: vec![ValueType::DateTime],
					actual: data1.get_type(),
				});
			}
		};

		Ok(result_data)
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match (&args[0], &args[1]) {
			(Value::DateTime(dt1), Value::DateTime(dt2)) => {
				let diff_nanos = dt1.to_nanos().checked_sub(dt2.to_nanos()).ok_or_else(|| {
					RoutineError::FunctionExecutionFailed {
						function: ctx.fragment.clone(),
						reason: "datetime difference out of range".to_string(),
					}
				})?;
				Ok(Value::Duration(Duration::from_nanoseconds(diff_nanos)?))
			}
			(Value::DateTime(_), other) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::DateTime],
				actual: other.get_type(),
			}),
			(other, _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::DateTime],
				actual: other.get_type(),
			}),
		}
	}
}

impl Function for DateTimeDiff {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
