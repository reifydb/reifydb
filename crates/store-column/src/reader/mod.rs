// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::BooleanBuffer;
use arrow_schema::FieldRef;
use reifydb_core::value::batch::{batch, combine::concat_columns};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	util::bitmap,
	value::system_columns::{require_created_at, require_row_numbers, require_updated_at},
};
use vortex_buffer::BitBuffer;
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::{
	block::{BlockData, ColumnChunks, Schema},
	convert::to_arrow,
	error::vortex,
	predicate::{self, Predicate},
	selection::Selection,
};

pub struct BlockReader {
	data: Arc<BlockData>,
	batch_size: usize,
	offset: usize,
	row_count: usize,
	predicate: Option<Predicate>,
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
			predicate: None,
			session,
		}
	}

	pub fn with_predicate(mut self, predicate: Predicate) -> Self {
		self.predicate = Some(predicate);
		self
	}

	fn read_next_batch(&mut self) -> Result<Option<RecordBatch>, ValueError> {
		let (start, end) = self.advance_batch_window();
		let data = self.data.as_ref();

		let Some(predicate) = self.predicate.as_ref() else {
			return Ok(Some(materialize_full(data, start, end, &self.session)?));
		};

		evaluate_and_materialize(data, predicate, start, end, &self.session)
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

#[inline]
fn evaluate_and_materialize(
	data: &BlockData,
	predicate: &Predicate,
	start: usize,
	end: usize,
	session: &VortexSession,
) -> Result<Option<RecordBatch>, ValueError> {
	let schema = &data.schema;
	let view = data.view_range(start, end)?;
	let selection = predicate::evaluate(&view, predicate, session)?;
	match selection {
		Selection::None_ => Ok(None),
		Selection::All => Ok(Some(materialize_view_full(schema, &view, start, end, session)?)),
		Selection::Mask(mask) => Ok(Some(materialize_filtered(schema, &view, start, &mask, session)?)),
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

fn materialize_view_full(
	schema: &Schema,
	view: &BlockData,
	_start: usize,
	_end: usize,
	session: &VortexSession,
) -> Result<RecordBatch, ValueError> {
	materialize(schema, |name, i| concat_view_chunks(name, &view.columns[i], session))
}

fn materialize_filtered(
	schema: &Schema,
	view: &BlockData,
	_batch_start: usize,
	mask: &BooleanBuffer,
	session: &VortexSession,
) -> Result<RecordBatch, ValueError> {
	materialize(schema, |name, i| filter_view_column(name, &view.columns[i], mask, session))
}

fn filter_view_column(
	name: &str,
	view_chunks: &ColumnChunks,
	mask: &BooleanBuffer,
	session: &VortexSession,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let mut chunk_offset = 0usize;
	let mut out: Vec<(FieldRef, ArrayRef)> = Vec::with_capacity(view_chunks.chunks.len());
	for chunk in &view_chunks.chunks {
		let chunk_len = chunk.len();
		let chunk_end = chunk_offset + chunk_len;
		assert!(chunk_end <= mask.len(), "filter_view_column: mask end {chunk_end} > len {}", mask.len());
		let chunk_mask = bitmap::slice(mask, chunk_offset, chunk_end);
		chunk_offset += chunk_len;
		if chunk_mask.count_set_bits() == 0 {
			continue;
		}
		let filtered = chunk.filter(to_mask(&chunk_mask)).map_err(vortex("filter"))?;
		out.push(to_arrow(session, name, &view_chunks.field_type, filtered)?);
	}
	assert!(!out.is_empty(), "Selection::Mask guarantees at least one row survives");
	concat_columns(&out)
}

fn to_mask(bits: &BooleanBuffer) -> Mask {
	Mask::from(BitBuffer::from(bits.clone()))
}

fn concat_view_chunks(
	name: &str,
	view_chunks: &ColumnChunks,
	session: &VortexSession,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	assert!(!view_chunks.chunks.is_empty(), "concat_view_chunks called with empty chunks");
	let mut out: Vec<(FieldRef, ArrayRef)> = Vec::with_capacity(view_chunks.chunks.len());
	for chunk in &view_chunks.chunks {
		out.push(to_arrow(session, name, &view_chunks.field_type, chunk.clone())?);
	}
	concat_columns(&out)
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
		loop {
			if self.offset >= self.row_count {
				return None;
			}
			match self.read_next_batch() {
				Ok(Some(c)) => return Some(Ok(c)),
				Ok(None) => continue,
				Err(e) => return Some(Err(e)),
			}
		}
	}
}

#[cfg(test)]
mod tests;
