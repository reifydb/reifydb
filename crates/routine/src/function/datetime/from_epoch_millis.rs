// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::factory::datetime;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	datetime::DateTime,
	value_type::ValueType,
};

use crate::function::{duration::integer::integer_i64, support::coerce::read_i64};

pub struct DateTimeFromEpochMillis {
	info: RoutineInfo,
}

impl Default for DateTimeFromEpochMillis {
	fn default() -> Self {
		Self::new()
	}
}

impl DateTimeFromEpochMillis {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("datetime::from_epoch_millis"),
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

impl<'a> Routine<FunctionContext<'a>> for DateTimeFromEpochMillis {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::DateTime
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let data = ColumnView::try_from(&args[0])?;
		let row_count = ctx.row_count;

		if !is_integer_type(&data) {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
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
				actual: data.get_type(),
			});
		}

		let mut container = Vec::with_capacity(row_count);

		for i in 0..row_count {
			if let Some(millis) = read_i64(&ctx.fragment, &data, i)? {
				container.push(DateTime::from_epoch_millis(millis)?);
			} else {
				container.push(DateTime::default());
			}
		}

		let result_data = datetime(ctx.fragment.text(), container);

		Ok(result_data)
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let value = integer_i64(&ctx.fragment, 0, &args[0])?;
		Ok(Value::DateTime(DateTime::from_epoch_millis(value)?))
	}
}

impl Function for DateTimeFromEpochMillis {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
