// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{ArrowError, FieldRef, Schema};
use reifydb_value::{error::ValueError, value::Value};

use crate::{error::CoreError, value::column::factory::from_one};
pub mod encoded;
pub mod select;

pub fn batch(columns: Vec<(FieldRef, ArrayRef)>) -> Result<RecordBatch, ValueError> {
	let row_count = columns.first().map_or(0, |(_, array)| array.len());
	assemble(columns, HashMap::new(), row_count)
}

pub fn empty_batch() -> RecordBatch {
	RecordBatch::new_empty(Arc::new(Schema::empty()))
}

pub fn single_row<'a>(values: impl IntoIterator<Item = (&'a str, Value)>) -> Result<RecordBatch, ValueError> {
	batch(values.into_iter().map(|(name, value)| from_one(name, value)).collect())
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
