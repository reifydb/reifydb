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
use crate::vm::volcano::query::tests::pending::read_pause;
use crate::vm::volcano::{
	query::{
		WaitId,
		io::{IoRequest, IoSlot},
	},
	scan::column_decode::BlockDecoder,
};

type Fetched = Result<Vec<(ChunkRead, ByteBuffer)>, WaitId>;

pub(crate) enum Window {
	Rows(Vec<Row>),
	Pending(WaitId),
	Done,
}

enum InFlight {
	Inline {
		planned: VecDeque<ChunkRead>,
		fetched: Vec<(ChunkRead, ByteBuffer)>,
	},
	Requested {
		io: IoSlot,
		reads: Vec<ChunkRead>,
		ids: Vec<WaitId>,
	},
}

pub(crate) struct BlockStream {
	key: BlockFileKey,
	handle: Arc<BlockHandle<File>>,
	io: Option<IoSlot>,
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
		io: Option<IoSlot>,
	) -> Result<Self, ValueError> {
		let key = BlockFileKey::of(block);
		let handle = store.open(&key)?.ok_or_else(|| {
			ValueError(Box::new(internal(format!(
				"column block {} is missing from the column store",
				block.id
			))))
		})?;
		let lookback = decoder.lookback(handle.block_encoding())?;
		let remaining = 0..handle.rows();
		Ok(Self {
			key,
			handle: Arc::new(handle),
			io,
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
		let in_flight = match self.in_flight.take() {
			Some(in_flight) => in_flight,
			None => self.plan(stored.clone())?,
		};
		let fetched = match in_flight {
			InFlight::Inline {
				planned,
				fetched,
			} => self.fetch_inline(planned, fetched)?,
			InFlight::Requested {
				io,
				reads,
				ids,
			} => self.collect_requested(io, reads, ids)?,
		};
		let fetched = match fetched {
			Ok(fetched) => fetched,
			Err(wait) => return Ok(Window::Pending(wait)),
		};
		let loaded = self.handle.load_rows(None, stored.clone(), fetched)?;
		Ok(Window::Rows(self.rows(loaded, window, stored.start)?))
	}

	fn plan(&self, stored: Range<usize>) -> Result<InFlight, ValueError> {
		let planned = self.handle.plan_rows(None, stored)?;
		let Some(io) = &self.io else {
			return Ok(InFlight::Inline {
				planned: planned.into(),
				fetched: Vec::new(),
			});
		};
		let requests = planned
			.iter()
			.map(|read| IoRequest::new(self.key.clone(), read.clone(), Arc::clone(&self.handle)))
			.collect();
		Ok(InFlight::Requested {
			ids: io.request(requests),
			io: io.clone(),
			reads: planned,
		})
	}

	fn fetch_inline(
		&mut self,
		mut planned: VecDeque<ChunkRead>,
		mut fetched: Vec<(ChunkRead, ByteBuffer)>,
	) -> Result<Fetched, ValueError> {
		while let Some(chunk) = planned.pop_front() {
			let paused: Option<WaitId> = None;
			#[cfg(test)]
			let paused = paused.or_else(read_pause);
			if let Some(wait) = paused {
				planned.push_front(chunk);
				self.in_flight = Some(InFlight::Inline {
					planned,
					fetched,
				});
				return Ok(Err(wait));
			}
			let bytes = self.handle.fetch(&chunk)?;
			fetched.push((chunk, bytes));
		}
		Ok(Ok(fetched))
	}

	fn collect_requested(
		&mut self,
		io: IoSlot,
		reads: Vec<ChunkRead>,
		ids: Vec<WaitId>,
	) -> Result<Fetched, ValueError> {
		let Some(results) = io.take(&ids) else {
			let wait = ids[0];
			self.in_flight = Some(InFlight::Requested {
				io,
				reads,
				ids,
			});
			return Ok(Err(wait));
		};
		let mut fetched = Vec::with_capacity(reads.len());
		for (read, bytes) in reads.into_iter().zip(results) {
			fetched.push((read, bytes?));
		}
		Ok(Ok(fetched))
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
