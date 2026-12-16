// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::view::Row;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{Value, system_columns::SystemColumn},
};
use vortex_session::VortexSession;

use crate::{
	block::{BlockData, ColumnChunks},
	error::{StoreColumnError, vortex},
	native::column_values,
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

	fn read_next_batch(&mut self) -> Result<Vec<Row>, ValueError> {
		let (start, end) = self.advance_batch_window();
		materialize(self.data.as_ref(), start, end, &self.session)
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

fn materialize(data: &BlockData, start: usize, end: usize, session: &VortexSession) -> Result<Vec<Row>, ValueError> {
	for required in [SystemColumn::RowNumbers, SystemColumn::CreatedAt, SystemColumn::UpdatedAt] {
		if !data.schema.iter().any(|(name, _, _)| name == required.name()) {
			return Err(StoreColumnError::ColumnNotInSchema {
				operation: "read",
				name: required.name().to_string(),
			}
			.into());
		}
	}
	let mut columns = Vec::with_capacity(data.columns.len());
	for ((name, _, _), chunks) in data.schema.iter().zip(&data.columns) {
		let values = read_range(chunks, start, end, session)?;
		if values.len() != end - start {
			return Err(StoreColumnError::PersistDeserialize {
				reason: format!(
					"column '{name}' gave {} rows for a window of {}",
					values.len(),
					end - start
				),
			}
			.into());
		}
		columns.push(values.into_iter());
	}
	Ok((start..end)
		.map(|_| {
			let cells = columns
				.iter_mut()
				.map(|cells| cells.next().expect("every column holds the whole window"));
			Row::new(Default::default(), cells.collect())
		})
		.collect())
}

fn read_range(
	column_chunks: &ColumnChunks,
	start: usize,
	end: usize,
	session: &VortexSession,
) -> Result<Vec<Value>, ValueError> {
	let ranges = column_chunks.iter_range_chunks(start, end);
	assert!(!ranges.is_empty(), "read_range called with empty range");
	let mut out = Vec::with_capacity(end - start);
	for (idx, s, e) in ranges {
		let sliced = column_chunks.chunks[idx].slice(s..e).map_err(|error| vortex("read").into_error(error))?;
		out.extend(column_values(&sliced, &column_chunks.field_type, session)?);
	}
	Ok(out)
}

impl Iterator for BlockReader {
	type Item = Result<Vec<Row>, ValueError>;

	fn next(&mut self) -> Option<Self::Item> {
		if self.offset >= self.row_count {
			return None;
		}
		Some(self.read_next_batch())
	}
}

#[cfg(test)]
mod tests;
