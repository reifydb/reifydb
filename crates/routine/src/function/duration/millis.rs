// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::factory::duration;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	duration::Duration,
	value_type::ValueType,
};

use crate::function::{duration::integer::integer_i64, support::coerce::read_i64};

pub struct DurationMillis {
	info: RoutineInfo,
}

impl Default for DurationMillis {
	fn default() -> Self {
		Self::new()
	}
}

impl DurationMillis {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("duration::millis"),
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

impl<'a> Routine<FunctionContext<'a>> for DurationMillis {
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
			match read_i64(&ctx.fragment, &data, i)? {
				Some(val) => container.push(Duration::from_milliseconds(val)?),
				None => container.push(Duration::default()),
			}
		}

		let result_data = duration(ctx.fragment.text(), container);
		Ok(result_data)
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let value = integer_i64(&ctx.fragment, 0, &args[0])?;
		Ok(Value::Duration(Duration::from_milliseconds(value)?))
	}
}

impl Function for DurationMillis {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
