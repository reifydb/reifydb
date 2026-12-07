// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray};
use arrow_buffer::BooleanBuffer;
use arrow_schema::FieldRef;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::is_constant, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::value::{Value, column_view::ColumnView, value_type::ValueType};

use crate::function::support::column::array_column;

pub struct IsSome {
	info: RoutineInfo,
}

impl Default for IsSome {
	fn default() -> Self {
		Self::new()
	}
}

impl IsSome {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("is::some"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for IsSome {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Bool
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let column = ColumnView::try_from(&args[0])?;
		let values = match column.logical_nulls() {
			None => BooleanBuffer::new_set(ctx.row_count),
			Some(nulls) if is_constant(nulls.len(), ctx.row_count) => {
				BooleanBuffer::collect_bool(ctx.row_count, |_| nulls.is_valid(0))
			}
			Some(nulls) => nulls.inner().clone(),
		};

		Ok(array_column(ctx.fragment.text(), ValueType::Bool, Arc::new(BooleanArray::new(values, None))))
	}

	fn execute_value(&self, _ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		Ok(Value::Bool(!matches!(args[0], Value::None { .. })))
	}
}

impl Function for IsSome {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
