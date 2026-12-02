// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::BooleanBuffer;
use arrow_schema::FieldRef;
use reifydb_core::value::{
	batch::{batch, single_row},
	column::scatter::{merge_rows, scatter_merge},
};
use reifydb_evaluate::stack::Variable;
use reifydb_value::{
	error::{RuntimeErrorKind, TypeError, ValueError},
	reifydb_assertions,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		system_columns::user_columns,
		value_type::ValueType,
	},
};

use crate::vm::exec::mask::value_is_truthy;

pub(crate) fn merge_by_mask(
	existing: &RecordBatch,
	new_value: &RecordBatch,
	mask: &BooleanBuffer,
) -> Result<RecordBatch, ValueError> {
	let len = existing.num_rows();
	reifydb_assertions! {
		assert_eq!(new_value.num_rows(), len);
		assert_eq!(mask.len(), len);
	}

	let merged_columns: Vec<(FieldRef, ArrayRef)> = user_columns(existing)
		.zip(user_columns(new_value))
		.map(|((old_field, old_array), (new_field, new_array))| {
			merge_rows(
				&ColumnView::try_from((old_array, old_field.as_ref()))?,
				&ColumnView::try_from((new_array, new_field.as_ref()))?,
				mask,
				len,
				old_field.name(),
			)
		})
		.collect::<Result<_, ValueError>>()?;

	batch(merged_columns)
}

pub(crate) fn scatter_merge_batches(
	then_cols: &RecordBatch,
	else_cols: &RecordBatch,
	then_mask: &BooleanBuffer,
	else_mask: &BooleanBuffer,
	total_len: usize,
) -> Result<RecordBatch, ValueError> {
	let merged: Vec<(FieldRef, ArrayRef)> = user_columns(then_cols)
		.zip(user_columns(else_cols))
		.map(|((then_field, then_array), (else_field, else_array))| {
			scatter_merge(
				&ColumnView::try_from((then_array, then_field.as_ref()))?,
				&ColumnView::try_from((else_array, else_field.as_ref()))?,
				then_mask,
				else_mask,
				total_len,
				then_field.name(),
			)
		})
		.collect::<Result<_, ValueError>>()?;

	batch(merged)
}

pub(crate) fn scatter_merge_variables(
	then_var: &Variable,
	else_var: &Variable,
	then_mask: &BooleanBuffer,
	else_mask: &BooleanBuffer,
	total_len: usize,
) -> Result<Variable, ValueError> {
	let then_cols = variable_to_columns(then_var)?;
	let else_cols = variable_to_columns(else_var)?;

	Ok(Variable::columns(scatter_merge_batches(&then_cols, &else_cols, then_mask, else_mask, total_len)?))
}

pub(crate) fn named_types<'c>(
	columns: &'c RecordBatch,
	name: &'c str,
) -> Result<Vec<(&'c str, ValueType, bool)>, ValueError> {
	user_columns(columns)
		.map(|(field, array)| {
			let ty = ColumnView::try_from((array, field.as_ref()))?.get_type().inner_type().clone();
			let fits_any = ty == ValueType::Any;
			Ok((name, ty, fits_any))
		})
		.collect()
}

pub(crate) fn variable_columns(var: &Variable) -> Option<&RecordBatch> {
	match var {
		Variable::Columns {
			batch: c,
			..
		}
		| Variable::ForIterator {
			batch: c,
			..
		} => Some(c),
		Variable::Closure(_) => None,
	}
}

pub(crate) fn variable_to_columns(var: &Variable) -> Result<RecordBatch, ValueError> {
	match var {
		Variable::Columns {
			batch: c,
			..
		}
		| Variable::ForIterator {
			batch: c,
			..
		} => Ok(c.clone()),
		Variable::Closure(_) => single_row([("value", Value::none())]),
	}
}

pub(crate) fn extract_bool_bitvec(var: &Variable) -> Result<BooleanBuffer, ValueError> {
	let cols = match var {
		Variable::Columns {
			batch: c,
			..
		} => c,
		_ => {
			return Err(TypeError::Runtime {
				kind: RuntimeErrorKind::ExpectedSingleColumn {
					actual: 0,
				},
				message: "Expected a boolean value for conditional branch".to_string(),
			}
			.into());
		}
	};
	let Some((field, array)) = user_columns(cols).next() else {
		return Ok(BooleanBuffer::new_unset(0));
	};
	let col = ColumnView::try_from((array, field.as_ref()))?;
	match col.data {
		ViewData::Bool(container) => {
			let bv = container.values().clone();
			match col.logical_nulls() {
				Some(nulls) => Ok(&bv & nulls.inner()),
				None => Ok(bv),
			}
		}
		_ => {
			let len = col.len();
			Ok(BooleanBuffer::collect_bool(len, |i| value_is_truthy(&col.get_value(i))))
		}
	}
}
