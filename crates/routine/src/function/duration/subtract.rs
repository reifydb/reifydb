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
	container::temporal_array::durations,
	duration::Duration,
	value_type::ValueType,
};

pub struct DurationSubtract {
	info: RoutineInfo,
}

impl Default for DurationSubtract {
	fn default() -> Self {
		Self::new()
	}
}

impl DurationSubtract {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("duration::subtract"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DurationSubtract {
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
		let lhs_data = ColumnView::try_from(&args[0])?;
		let rhs_data = ColumnView::try_from(&args[1])?;

		match (&lhs_data.data, &rhs_data.data) {
			(ViewData::Duration(lhs_container), ViewData::Duration(rhs_container)) => {
				let row_count = ctx.row_count;
				let mut container = Vec::with_capacity(row_count);

				for i in 0..row_count {
					let lhs = durations(lhs_container);
					let rhs = durations(rhs_container);
					match (lhs.get(row_of(lhs.len(), i)), rhs.get(row_of(rhs.len(), i))) {
						(Some(lv), Some(rv)) => {
							container.push(lv.try_sub(*rv)?);
						}
						_ => container.push(Duration::default()),
					}
				}

				let result_data = duration(ctx.fragment.text(), container);
				Ok(result_data)
			}
			(ViewData::Duration(_), _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Duration],
				actual: rhs_data.get_type(),
			}),
			(_, _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Duration],
				actual: lhs_data.get_type(),
			}),
		}
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match (&args[0], &args[1]) {
			(Value::Duration(lv), Value::Duration(rv)) => Ok(Value::Duration(lv.try_sub(*rv)?)),
			(Value::Duration(_), other) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Duration],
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

impl Function for DurationSubtract {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
