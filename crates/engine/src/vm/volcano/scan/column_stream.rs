// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, ops::Range, sync::Arc};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{error::diagnostic::internal::internal, interface::catalog::column_block::ColumnBlock};
use reifydb_extension::block_encoding::Lookback;
use reifydb_runtime::io::fs::File;
use reifydb_store_column::{
	block::BlockData,
	device::BlockFileKey,
	persist::{BlockHandle, ChunkRead},
	reader::BlockReader,
	store::ColumnStore,
};
use reifydb_value::error::ValueError;
use vortex_buffer::ByteBuffer;
use vortex_session::VortexSession;

#[cfg(test)]
use crate::vm::volcano::query::pending::read_pause;
use crate::vm::volcano::{query::WaitId, scan::column_decode::BlockDecoder};

pub(crate) enum Window {
	Rows(Vec<Row>),
	Pending(WaitId),
	Done,
}

struct InFlight {
	planned: VecDeque<ChunkRead>,
	fetched: Vec<(ChunkRead, ByteBuffer)>,
}

pub(crate) struct BlockStream {
	handle: BlockHandle<File>,
	decoder: BlockDecoder,
	lookback: Lookback,
	batch_size: usize,
	session: VortexSession,
	remaining: Range<usize>,
	in_flight: Option<InFlight>,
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
			in_flight: None,
		})
	}

	pub(crate) fn layout(&self) -> Result<RowLayout, ValueError> {
		self.decoder.decode_window(self.handle.read_rows(None, 0..0)?, 0..0)?.layout()
	}

	pub(crate) fn next_front(&mut self) -> Result<Window, ValueError> {
		let end = (self.remaining.start + self.batch_size).min(self.remaining.end);
		let window = self.read(self.remaining.start..end)?;
		if let Window::Rows(_) = window {
			self.remaining.start = end;
		}
		Ok(window)
	}

	pub(crate) fn next_back(&mut self) -> Result<Window, ValueError> {
		let start = self.remaining.end.saturating_sub(self.batch_size).max(self.remaining.start);
		let window = self.read(start..self.remaining.end)?;
		if let Window::Rows(_) = window {
			self.remaining.end = start;
		}
		Ok(window)
	}

	fn read(&mut self, window: Range<usize>) -> Result<Window, ValueError> {
		if window.is_empty() {
			return Ok(Window::Done);
		}
		let stored = self.stored(&window);
		let mut in_flight = match self.in_flight.take() {
			Some(in_flight) => in_flight,
			None => InFlight {
				planned: self.handle.plan_rows(None, stored.clone())?.into(),
				fetched: Vec::new(),
			},
		};
		while let Some(chunk) = in_flight.planned.pop_front() {
			if let Some(wait) = pause() {
				in_flight.planned.push_front(chunk);
				self.in_flight = Some(in_flight);
				return Ok(Window::Pending(wait));
			}
			let bytes = self.handle.fetch(&chunk)?;
			in_flight.fetched.push((chunk, bytes));
		}
		let loaded = self.handle.load_rows(None, stored.clone(), in_flight.fetched)?;
		Ok(Window::Rows(self.rows(loaded, window, stored.start)?))
	}

	fn stored(&self, window: &Range<usize>) -> Range<usize> {
		let start = match self.lookback {
			Lookback::Rows(back) => window.start.saturating_sub(back),
			Lookback::Block => 0,
		};
		start..window.end
	}

	fn rows(&self, loaded: BlockData, window: Range<usize>, start: usize) -> Result<Vec<Row>, ValueError> {
		let data = self.decoder.decode_window(loaded, window.start - start..window.end - start)?;
		let mut reader = BlockReader::new(Arc::new(data), window.len(), self.session.clone());
		reader.next().unwrap_or_else(|| Ok(Vec::new()))
	}
}

#[cfg(test)]
fn pause() -> Option<WaitId> {
	read_pause()
}

#[cfg(not(test))]
fn pause() -> Option<WaitId> {
	None
}
