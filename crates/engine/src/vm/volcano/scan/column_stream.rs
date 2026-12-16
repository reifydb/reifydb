// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Range, sync::Arc};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{error::diagnostic::internal::internal, interface::catalog::column_block::ColumnBlock};
use reifydb_extension::block_encoding::Lookback;
use reifydb_runtime::io::fs::File;
use reifydb_store_column::{device::BlockFileKey, persist::BlockHandle, reader::BlockReader, store::ColumnStore};
use reifydb_value::error::ValueError;
use vortex_session::VortexSession;

use crate::vm::volcano::scan::column_decode::BlockDecoder;

pub(crate) struct BlockStream {
	handle: BlockHandle<File>,
	decoder: BlockDecoder,
	lookback: Lookback,
	batch_size: usize,
	session: VortexSession,
	remaining: Range<usize>,
}

impl BlockStream {
	pub(crate) fn open(
		store: &ColumnStore,
		decoder: BlockDecoder,
		block: &ColumnBlock,
		batch_size: usize,
	) -> Result<Self, ValueError> {
		let handle = store.open(&BlockFileKey::of(block))?.ok_or_else(|| {
			ValueError(Box::new(internal(format!(
				"column block {} is missing from the column store",
				block.id
			))))
		})?;
		let lookback = decoder.lookback(handle.block_encoding())?;
		let remaining = 0..handle.rows();
		Ok(Self {
			handle,
			decoder,
			lookback,
			batch_size: batch_size.max(1),
			session: store.session().clone(),
			remaining,
		})
	}

	pub(crate) fn layout(&self) -> Result<RowLayout, ValueError> {
		self.decoder.decode_window(self.handle.read_rows(None, 0..0)?, 0..0)?.layout()
	}

	pub(crate) fn next_front(&mut self) -> Option<Result<Vec<Row>, ValueError>> {
		if self.remaining.is_empty() {
			return None;
		}
		let end = (self.remaining.start + self.batch_size).min(self.remaining.end);
		let window = self.remaining.start..end;
		self.remaining.start = end;
		Some(self.rows(window))
	}

	pub(crate) fn next_back(&mut self) -> Option<Result<Vec<Row>, ValueError>> {
		if self.remaining.is_empty() {
			return None;
		}
		let start = self.remaining.end.saturating_sub(self.batch_size).max(self.remaining.start);
		let window = start..self.remaining.end;
		self.remaining.end = start;
		Some(self.rows(window))
	}

	fn rows(&self, window: Range<usize>) -> Result<Vec<Row>, ValueError> {
		let start = match self.lookback {
			Lookback::Rows(back) => window.start.saturating_sub(back),
			Lookback::Block => 0,
		};
		let stored = self.handle.read_rows(None, start..window.end)?;
		let data = self.decoder.decode_window(stored, window.start - start..window.end - start)?;
		let mut reader = BlockReader::new(Arc::new(data), window.len(), self.session.clone());
		reader.next().unwrap_or_else(|| Ok(Vec::new()))
	}
}
