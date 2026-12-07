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
	container::{
		temporal_array::{time_array, times},
		varlen_array::get,
	},
	time::Time,
	value_type::ValueType,
};

use crate::function::support::column::array_column;

pub struct TimeTrunc {
	info: RoutineInfo,
}

impl Default for TimeTrunc {
	fn default() -> Self {
		Self::new()
	}
}

impl TimeTrunc {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("time::trunc"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for TimeTrunc {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Time
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let time_data = ColumnView::try_from(&args[0])?;
		let prec_data = ColumnView::try_from(&args[1])?;

		match (&time_data.data, &prec_data.data) {
			(
				ViewData::Time(time_container),
				ViewData::Utf8 {
					container: prec_container,
					..
				},
			) => {
				let row_count = ctx.row_count;
				let mut container = Vec::with_capacity(row_count);

				for i in 0..row_count {
					match (
						times(time_container).get(row_of(time_data.len(), i)),
						get(prec_container, row_of(prec_data.len(), i)).is_some(),
					) {
						(Some(t), true) => {
							let precision = get(prec_container, row_of(prec_data.len(), i))
								.unwrap();
							let truncated = match precision {
								"hour" => Time::new(t.hour(), 0, 0, 0),
								"minute" => Time::new(t.hour(), t.minute(), 0, 0),
								"second" => {
									Time::new(t.hour(), t.minute(), t.second(), 0)
								}
								other => {
									return Err(
										RoutineError::FunctionExecutionFailed {
											function: ctx.fragment.clone(),
											reason: format!(
												"invalid precision: '{}'",
												other
											),
										},
									);
								}
							};
							match truncated {
								Some(val) => container.push(val),
								None => container.push(Time::default()),
							}
						}
						_ => container.push(Time::default()),
					}
				}

				Ok(array_column(ctx.fragment.text(), ValueType::Time, Arc::new(time_array(container))))
			}
			(ViewData::Time(_), _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Utf8],
				actual: prec_data.get_type(),
			}),
			(_, _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Time],
				actual: time_data.get_type(),
			}),
		}
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match (&args[0], &args[1]) {
			(Value::Time(t), Value::Utf8(precision)) => {
				let truncated = match precision.as_str() {
					"hour" => Time::new(t.hour(), 0, 0, 0),
					"minute" => Time::new(t.hour(), t.minute(), 0, 0),
					"second" => Time::new(t.hour(), t.minute(), t.second(), 0),
					other => {
						return Err(RoutineError::FunctionExecutionFailed {
							function: ctx.fragment.clone(),
							reason: format!("invalid precision: '{}'", other),
						});
					}
				};
				Ok(Value::Time(truncated.unwrap_or_default()))
			}
			(Value::Time(_), other) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Utf8],
				actual: other.get_type(),
			}),
			(other, _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Time],
				actual: other.get_type(),
			}),
		}
	}
}

impl Function for TimeTrunc {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
