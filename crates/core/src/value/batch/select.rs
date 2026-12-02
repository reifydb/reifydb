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
	batch::{assemble, combine::concat, empty_batch, frame_error},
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

pub(crate) fn gather(sources: &[&RecordBatch], picks: &[(usize, usize)]) -> Result<RecordBatch, ValueError> {
	let Some(lead) = sources.first() else {
		return Ok(empty_batch());
	};
	let schema = lead.schema_ref();
	if sources.iter().all(|source| source.schema_ref() == schema) {
		let columns = (0..lead.num_columns())
			.map(|index| {
				let arrays: Vec<&dyn Array> =
					sources.iter().map(|source| source.column(index).as_ref()).collect();
				kernel::picked(&arrays, picks)
			})
			.collect();
		return RecordBatch::try_new_with_options(
			schema.clone(),
			columns,
			&RecordBatchOptions::new().with_row_count(Some(picks.len())),
		)
		.map_err(frame_error);
	}
	let mut rows_of: Vec<Vec<usize>> = vec![Vec::new(); sources.len()];
	let mut slot_of: Vec<(usize, usize)> = Vec::with_capacity(picks.len());
	for &(source, row) in picks {
		slot_of.push((source, rows_of[source].len()));
		rows_of[source].push(row);
	}
	let mut offsets: Vec<usize> = Vec::with_capacity(sources.len());
	let mut parts: Vec<RecordBatch> = Vec::with_capacity(sources.len());
	let mut next = 0;
	for (source, rows) in sources.iter().zip(&rows_of) {
		offsets.push(next);
		next += rows.len();
		if !rows.is_empty() {
			parts.push(take_rows(source, rows)?);
		}
	}
	let glued = concat(&parts)?;
	let order: Vec<usize> = slot_of.iter().map(|&(source, at)| offsets[source] + at).collect();
	take_rows(&glued, &order)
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
