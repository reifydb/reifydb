// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{Array, RecordBatch, RecordBatchOptions, UInt64Array, new_null_array};
use arrow_buffer::BooleanBuffer;
use arrow_select::take::take;
use reifydb_value::{
	error::ValueError,
	util::kernel,
	value::value_type::{
		ValueType,
		field::{from_field, to_field},
	},
};

use crate::value::{
	batch::{assemble, frame_error},
	column::nulls::none_filler,
};
pub fn head(batch: &RecordBatch, n: usize) -> RecordBatch {
	batch.slice(0, n.min(batch.num_rows()))
}

pub fn filter(batch: &RecordBatch, mask: &BooleanBuffer) -> Result<RecordBatch, ValueError> {
	let predicate = kernel::shared_predicate(mask, batch.num_rows());
	let columns = batch
		.columns()
		.iter()
		.map(|column| predicate.filter(column.as_ref()))
		.collect::<Result<Vec<_>, _>>()
		.map_err(frame_error)?;
	RecordBatch::try_new_with_options(
		batch.schema(),
		columns,
		&RecordBatchOptions::new().with_row_count(Some(predicate.count())),
	)
	.map_err(frame_error)
}

pub fn take_rows(batch: &RecordBatch, indices: &[usize]) -> Result<RecordBatch, ValueError> {
	kernel::rows_in_range(indices, batch.num_rows())?;
	let indices = UInt64Array::from_iter_values(indices.iter().map(|&index| index as u64));
	let columns = batch
		.columns()
		.iter()
		.map(|column| take(column.as_ref(), &indices, None))
		.collect::<Result<Vec<_>, _>>()
		.map_err(frame_error)?;
	RecordBatch::try_new_with_options(
		batch.schema(),
		columns,
		&RecordBatchOptions::new().with_row_count(Some(indices.len())),
	)
	.map_err(frame_error)
}

pub fn take_rows_or_none(batch: &RecordBatch, picks: &[Option<usize>]) -> Result<RecordBatch, ValueError> {
	kernel::rows_in_range(&picks.iter().flatten().copied().collect::<Vec<_>>(), batch.num_rows())?;
	let pairs: Vec<(usize, usize)> = picks.iter().map(|pick| pick.map_or((1, 0), |index| (0, index))).collect();
	let schema = batch.schema_ref();
	let mut columns = Vec::with_capacity(batch.num_columns());
	for (field, array) in schema.fields().iter().zip(batch.columns()) {
		let mut field_type = from_field(field)?;
		let filler = match &field_type.value_type {
			Some(ty) => none_filler(ty, array.data_type()),
			None => new_null_array(array.data_type(), 1),
		};
		let taken = kernel::picked(&[array.as_ref(), filler.as_ref()], &pairs);
		let field = match taken.logical_null_count() > 0 && !field.is_nullable() {
			true => {
				field_type.value_type =
					field_type.value_type.map(|value_type| ValueType::Option(Box::new(value_type)));
				Arc::new(to_field(field.name(), &field_type))
			}
			false => field.clone(),
		};
		columns.push((field, taken));
	}
	assemble(columns, schema.metadata().clone(), picks.len())
}
