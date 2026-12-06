// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::factory::duration;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	column_view::{ColumnView, ViewData},
	duration::Duration,
	value_type::ValueType,
};

use crate::function::support::coerce::read_i64;

pub struct DurationSeconds {
	info: RoutineInfo,
}

impl Default for DurationSeconds {
	fn default() -> Self {
		Self::new()
	}
}

impl DurationSeconds {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("duration::seconds"),
		}
	}
}

fn is_integer_type(data: &ColumnView) -> bool {
	matches!(
		&data.data,
		ViewData::Int1(_)
			| ViewData::Int16(_) | ViewData::Int32(_)
			| ViewData::Int64(_) | ViewData::Int128(_)
			| ViewData::Uint1(_) | ViewData::Uint16(_)
			| ViewData::Uint32(_) | ViewData::Uint64(_)
			| ViewData::Uint128(_)
	)
}

impl<'a> Routine<FunctionContext<'a>> for DurationSeconds {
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
					ValueType::Int1,
					ValueType::Int16,
					ValueType::Int32,
					ValueType::Int64,
					ValueType::Int128,
					ValueType::Uint1,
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
				Some(val) => container.push(Duration::from_seconds(val)?),
				None => container.push(Duration::default()),
			}
		}

		let result_data = duration(ctx.fragment.text(), container);
		Ok(result_data)
	}
}

impl Function for DurationSeconds {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
