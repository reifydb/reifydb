// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::RecordBatch;
use reifydb_core::{error::diagnostic::internal::internal, interface::catalog::column_block::ColumnBlock};
use reifydb_extension::block_encoding::error::BlockEncodingError;
use reifydb_store_column::{device::BlockFileKey, reader::BlockReader, store::ColumnStore};
use reifydb_value::error::ValueError;

use crate::vm::volcano::scan::column_decode::BlockDecoder;

pub(crate) struct BlockSequenceReader {
	store: Arc<ColumnStore>,
	blocks: Vec<ColumnBlock>,
	batch_size: usize,
	index: usize,
	current: Option<BlockReader>,
	decoder: Option<BlockDecoder>,
}

impl BlockSequenceReader {
	pub(crate) fn new(store: Arc<ColumnStore>, blocks: Vec<ColumnBlock>, batch_size: usize) -> Self {
		Self {
			store,
			blocks,
			batch_size,
			index: 0,
			current: None,
			decoder: None,
		}
	}

	pub(crate) fn with_decoder(mut self, decoder: Option<BlockDecoder>) -> Self {
		self.decoder = decoder;
		self
	}

	pub(crate) fn next(&mut self) -> Result<Option<RecordBatch>, ValueError> {
		loop {
			if let Some(reader) = self.current.as_mut() {
				match reader.next() {
					Some(batch) => return batch.map(Some),
					None => self.current = None,
				}
			}

			if self.index >= self.blocks.len() {
				return Ok(None);
			}

			let block = &self.blocks[self.index];
			self.index += 1;

			let data = self
				.store
				.open(&BlockFileKey::of(block))?
				.ok_or_else(|| {
					ValueError(Box::new(internal(format!(
						"column block {} is missing from the column store",
						block.id
					))))
				})?
				.read(None)?;

			let data = match (&self.decoder, &data.block_encoding) {
				(_, None) => data,
				(None, Some(header)) => {
					return Err(BlockEncodingError::NoDecoder {
						name: header.name.clone(),
						block: block.id,
					}
					.into());
				}
				(Some(decoder), Some(_)) => decoder.decode(data)?,
			};

			self.current =
				Some(BlockReader::new(Arc::new(data), self.batch_size, self.store.session().clone()));
		}
	}
}

#[cfg(test)]
mod tests;
