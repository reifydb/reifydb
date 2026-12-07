// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef};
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

use crate::function::{duration::integer::integer_i64, support::coerce::read_i64};

pub struct DurationScale {
	info: RoutineInfo,
}

impl Default for DurationScale {
	fn default() -> Self {
		Self::new()
	}
}

impl DurationScale {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("duration::scale"),
		}
	}
}

fn is_integer_type(data: &ColumnView) -> bool {
	matches!(
		&data.data,
		ViewData::Int8(_)
			| ViewData::Int16(_) | ViewData::Int32(_)
			| ViewData::Int64(_) | ViewData::Int128(_)
			| ViewData::Uint8(_) | ViewData::Uint16(_)
			| ViewData::Uint32(_) | ViewData::Uint64(_)
			| ViewData::Uint128(_)
	)
}

impl<'a> Routine<FunctionContext<'a>> for DurationScale {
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
		let dur_data = ColumnView::try_from(&args[0])?;
		let scalar_data = ColumnView::try_from(&args[1])?;

		match &dur_data.data {
			ViewData::Duration(dur_container) => {
				if !is_integer_type(&scalar_data) {
					return Err(RoutineError::FunctionInvalidArgumentType {
						function: ctx.fragment.clone(),
						argument_index: 1,
						expected: vec![
							ValueType::Int8,
							ValueType::Int16,
							ValueType::Int32,
							ValueType::Int64,
							ValueType::Int128,
							ValueType::Uint8,
							ValueType::Uint16,
							ValueType::Uint32,
							ValueType::Uint64,
							ValueType::Uint128,
						],
						actual: scalar_data.get_type(),
					});
				}

				let row_count = ctx.row_count;
				let mut container = Vec::with_capacity(row_count);

				for i in 0..row_count {
					match (
						durations(dur_container).get(row_of(dur_container.len(), i)),
						read_i64(&ctx.fragment, &scalar_data, i)?,
					) {
						(Some(dur), Some(scalar)) => {
							container.push(dur.try_mul(scalar)?);
						}
						_ => container.push(Duration::default()),
					}
				}

				let result_data = duration(ctx.fragment.text(), container);
				Ok(result_data)
			}
			_ => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Duration],
				actual: dur_data.get_type(),
			}),
		}
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Duration(dur) => {
				let scalar = integer_i64(&ctx.fragment, 1, &args[1])?;
				Ok(Value::Duration(dur.try_mul(scalar)?))
			}
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Duration],
				actual: other.get_type(),
			}),
		}
	}
}

impl Function for DurationScale {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
