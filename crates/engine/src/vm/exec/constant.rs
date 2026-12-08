// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_codec::row::layout::RowLayout;
use reifydb_core::{expression::Expression, internal_error, value::column::write::check_digest_write};
use reifydb_evaluate::{
	expression::{context::EvalContext, eval::cast_for_write},
	tree::row::{RowExpr, overlay_row},
};
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::{
	error::ValueError,
	value::{Value, column_view::ColumnView, value_type::field::FieldType},
};

use crate::vm::volcano::layout::NO_COLUMNS;

pub(crate) fn evaluate_constant(expression: &Expression, ctx: &EvalContext) -> Result<(Value, FieldType), ValueError> {
	let bound = RowExpr::bind(expression, &NO_COLUMNS, ctx)?;
	let value = bound.eval(&overlay_row([]), ctx.statement)?;
	Ok((value, bound.field_type()?))
}

pub(crate) fn evaluate_for_write(expression: &Expression, ctx: &EvalContext) -> Result<Value, ValueError> {
	let (value, field_type) = evaluate_constant(expression, ctx)?;
	let Some(target) = ctx.target.as_ref().map(|column| column.column_type()) else {
		return Ok(value);
	};
	let column = value_column("value", value, field_type)?;
	let view = ColumnView::try_from(&column)?;
	check_digest_write(&view, &target, expression.lazy_fragment())?;
	let cast = cast_for_write(ctx, &view, target, &expression.lazy_fragment())?;
	Ok(ColumnView::try_from(&cast)?.get_value(0))
}

pub(crate) fn value_column(
	name: &str,
	value: Value,
	field_type: FieldType,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let batch = collect_batch(&RowLayout::overlay([(name.to_string(), field_type)])?, &[overlay_row([value])])?;
	match (batch.schema_ref().fields().first(), batch.columns().first()) {
		(Some(field), Some(array)) => Ok((field.clone(), array.clone())),
		_ => Err(internal_error!("value column {} is a system column name", name)),
	}
}
