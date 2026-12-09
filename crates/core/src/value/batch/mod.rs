// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{ArrowError, FieldRef, Schema};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		column_view::ColumnView,
		sumtype::SumTypeId,
		value_type::{
			ValueType,
			field::{from_field, to_field},
		},
	},
};

use crate::{
	error::CoreError,
	internal_error,
	value::column::factory::from_one,
};
pub mod combine;
pub mod encoded;
pub mod group;
pub mod select;

pub fn batch(columns: Vec<(FieldRef, ArrayRef)>) -> Result<RecordBatch, ValueError> {
	let row_count = columns.first().map_or(0, |(_, array)| array.len());
	assemble(columns, HashMap::new(), row_count)
}

pub fn mark_field(field: &FieldRef, id: SumTypeId) -> Result<FieldRef, ValueError> {
	let mut field_type = from_field(field)?;
	if field_type.value_type.as_ref().map(ValueType::inner_type) != Some(&ValueType::Uint8) {
		return Err(internal_error!("sumtype tag column {} is not uint8", field.name()));
	}
	field_type.sumtype = Some(id);
	Ok(Arc::new(to_field(field.name(), &field_type).with_nullable(field.is_nullable())))
}

pub fn empty_batch() -> RecordBatch {
	RecordBatch::new_empty(Arc::new(Schema::empty()))
}

pub fn single_row<'a>(values: impl IntoIterator<Item = (&'a str, Value)>) -> Result<RecordBatch, ValueError> {
	batch(values.into_iter().map(|(name, value)| from_one(name, value)).collect())
}

pub fn views(batch: &RecordBatch) -> Result<Vec<ColumnView<'_>>, ValueError> {
	batch.schema_ref()
		.fields()
		.iter()
		.zip(batch.columns())
		.map(|(field, array)| ColumnView::try_from((array, field.as_ref())))
		.collect()
}

pub(crate) fn frame_error(error: ArrowError) -> ValueError {
	CoreError::FrameError {
		message: error.to_string(),
	}
	.into()
}

fn assemble(
	columns: Vec<(FieldRef, ArrayRef)>,
	metadata: HashMap<String, String>,
	row_count: usize,
) -> Result<RecordBatch, ValueError> {
	let (fields, arrays): (Vec<FieldRef>, Vec<ArrayRef>) = columns.into_iter().unzip();
	RecordBatch::try_new_with_options(
		Arc::new(Schema::new_with_metadata(fields, metadata)),
		arrays,
		&RecordBatchOptions::new().with_row_count(Some(row_count)),
	)
	.map_err(frame_error)
}

#[cfg(test)]
pub mod tests;
