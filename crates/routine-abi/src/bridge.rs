// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use arrow_array::{Array, ArrayRef};
use arrow_schema::FieldRef;
use reifydb_codec::row::view::Row;
use reifydb_core::value::column::{builder::ColumnBuilder, factory::none, view::group_by::GroupId};
use reifydb_value::{
	fragment::Fragment,
	value::{Value, column_view::ColumnView, value_type::ValueType},
};

use super::{Context, Function, Prepared, Routine, context::FunctionContext, error::RoutineError};

pub trait ValueBridge: Context {
	fn execute_value<R: Routine<Self> + ?Sized>(
		routine: &R,
		ctx: &mut Self,
		args: &[Value],
	) -> Result<Value, RoutineError>
	where
		Self: Sized;
}

impl ValueBridge for FunctionContext<'_> {
	fn execute_value<R: Routine<Self> + ?Sized>(
		routine: &R,
		ctx: &mut Self,
		args: &[Value],
	) -> Result<Value, RoutineError> {
		let columns = columns(args);
		let column = one_row(ctx, |ctx| routine.call(ctx, &columns))?;
		value_at(ctx, &column)
	}
}

pub(crate) fn columns(args: &[Value]) -> Vec<(FieldRef, ArrayRef)> {
	args.iter().enumerate().map(|(index, value)| column(index, value)).collect()
}

fn column(index: usize, value: &Value) -> (FieldRef, ArrayRef) {
	if *value == Value::none() {
		return none(&format!("arg{index}"), 1);
	}
	let mut builder = ColumnBuilder::with_capacity(value.get_type(), 1);
	builder.push_value(value.clone());
	builder.finish(&format!("arg{index}"))
}

fn one_row<'a, T>(ctx: &mut FunctionContext<'a>, call: impl FnOnce(&mut FunctionContext<'a>) -> T) -> T {
	let row_count = mem::replace(&mut ctx.row_count, 1);
	let result = call(ctx);
	ctx.row_count = row_count;
	result
}

fn value_at(ctx: &FunctionContext<'_>, column: &(FieldRef, ArrayRef)) -> Result<Value, RoutineError> {
	if column.1.len() != 1 {
		return Err(RoutineError::FunctionExecutionFailed {
			function: ctx.fragment.clone(),
			reason: format!("the column form returned {} rows for 1 input row", column.1.len()),
		});
	}
	Ok(ColumnView::try_from(column)?.get_value(0))
}

pub(crate) fn prepare<F: Function + ?Sized>(
	function: &F,
	ctx: &mut FunctionContext<'_>,
	constants: &[Option<&Value>],
) -> Result<Option<Prepared>, RoutineError> {
	let columns: Vec<Option<(FieldRef, ArrayRef)>> = constants
		.iter()
		.enumerate()
		.map(|(index, constant)| constant.map(|value| column(index, value)))
		.collect();
	let columns: Vec<Option<&(FieldRef, ArrayRef)>> = columns.iter().map(Option::as_ref).collect();
	one_row(ctx, |ctx| function.prepare(ctx, &columns))
}

pub(crate) fn execute_prepared<F: Function + ?Sized>(
	function: &F,
	ctx: &mut FunctionContext<'_>,
	args: &[Value],
	prepared: Option<&Prepared>,
) -> Result<Value, RoutineError> {
	let columns = columns(args);
	let column = one_row(ctx, |ctx| function.execute_prepared(ctx, &columns, prepared))?;
	value_at(ctx, &column)
}

pub(crate) fn generate<F: Function + ?Sized>(
	function: &F,
	ctx: &mut FunctionContext<'_>,
	args: &[Value],
) -> Result<Vec<Row>, RoutineError> {
	let columns = columns(args);
	let column = one_row(ctx, |ctx| function.call(ctx, &columns))?;
	let view = ColumnView::try_from(&column)?;
	Ok((0..view.len())
		.map(|row| Row::new(Default::default(), [view.get_value(row)].into_iter().collect()))
		.collect())
}

pub(crate) fn group_values(
	accumulator: &'static str,
	groups: Vec<GroupId>,
	column: &(FieldRef, ArrayRef),
) -> Result<(ValueType, Vec<(GroupId, Value)>), RoutineError> {
	let view = ColumnView::try_from(column)?;
	if view.len() != groups.len() {
		return Err(RoutineError::FunctionExecutionFailed {
			function: Fragment::internal(accumulator),
			reason: format!("finalize answered {} values for {} groups", view.len(), groups.len()),
		});
	}
	let values = groups.into_iter().enumerate().map(|(row, group)| (group, view.get_value(row))).collect();
	Ok((view.get_type(), values))
}
