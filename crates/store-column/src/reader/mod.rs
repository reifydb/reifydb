// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_core::value::batch::{batch, combine::concat_columns};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::system_columns::{require_created_at, require_row_numbers, require_updated_at},
};
use vortex_session::VortexSession;

use crate::{
	block::{BlockData, ColumnChunks, Schema},
	convert::to_arrow,
	error::vortex,
};

pub struct BlockReader {
	data: Arc<BlockData>,
	batch_size: usize,
	offset: usize,
	row_count: usize,
	session: VortexSession,
}

impl BlockReader {
	pub fn new(data: Arc<BlockData>, batch_size: usize, session: VortexSession) -> Self {
		let row_count = data.columns.first().map(|c| c.len()).unwrap_or(0);
		Self {
			data,
			batch_size,
			offset: 0,
			row_count,
			session,
		}
	}

	fn read_next_batch(&mut self) -> Result<RecordBatch, ValueError> {
		let (start, end) = self.advance_batch_window();
		materialize_full(self.data.as_ref(), start, end, &self.session)
	}

	#[inline]
	fn advance_batch_window(&mut self) -> (usize, usize) {
		let start = self.offset;
		let end = (start + self.batch_size).min(self.row_count);
		self.offset = end;
		reifydb_assertions! {
			let row_count = self.row_count;
			assert!(
				start < end && end <= row_count,
				"read_next_batch produced an empty or out-of-bounds window, so a batch would \
				 materialize zero rows while the iterator's offset>=row_count guard still treats \
				 the reader as live, looping without progress (start={start}, end={end}, row_count={row_count})"
			);
		}
		(start, end)
	}
}

fn materialize(
	schema: &Schema,
	mut fetch: impl FnMut(&str, usize) -> Result<(FieldRef, ArrayRef), ValueError>,
) -> Result<RecordBatch, ValueError> {
	let mut columns: Vec<(FieldRef, ArrayRef)> = Vec::with_capacity(schema.len());
	for (i, (name, _ty, _nullable)) in schema.iter().enumerate() {
		columns.push(fetch(name, i)?);
	}
	let materialized = batch(columns)?;
	require_row_numbers(&materialized)?;
	require_created_at(&materialized)?;
	require_updated_at(&materialized)?;
	Ok(materialized)
}

fn materialize_full(
	data: &BlockData,
	start: usize,
	end: usize,
	session: &VortexSession,
) -> Result<RecordBatch, ValueError> {
	materialize(&data.schema, |name, i| read_range(name, &data.columns[i], start, end, session))
}

fn read_range(
	name: &str,
	column_chunks: &ColumnChunks,
	start: usize,
	end: usize,
	session: &VortexSession,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let ranges = column_chunks.iter_range_chunks(start, end);
	assert!(!ranges.is_empty(), "read_range called with empty range");
	let mut out: Vec<(FieldRef, ArrayRef)> = Vec::with_capacity(ranges.len());
	for (idx, s, e) in ranges {
		let sliced = column_chunks.chunks[idx].slice(s..e).map_err(vortex("read"))?;
		out.push(to_arrow(session, name, &column_chunks.field_type, sliced)?);
	}
	concat_columns(&out)
}

impl Iterator for BlockReader {
	type Item = Result<RecordBatch, ValueError>;

	fn next(&mut self) -> Option<Self::Item> {
		if self.offset >= self.row_count {
			return None;
		}
		Some(self.read_next_batch())
	}
}

#[cfg(test)]
mod tests;
