// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, ops::Range, sync::Arc};

use reifydb_codec::row::{
	layout::{RowLayout, names::NameLookup},
	view::Row,
};
use reifydb_extension::block_encoding::Lookback;
use reifydb_model::{
	error::diagnostic::internal::internal, interface::catalog::column_block::ColumnBlock, value::stats::ColumnBound,
};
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
	scan::{
		column_decode::BlockDecoder,
		column_prune::{intersect_rows, push_coalesced},
	},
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
	remaining: VecDeque<Range<usize>>,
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
		let remaining = [0..handle.rows()].into_iter().filter(|rows| !rows.is_empty()).collect();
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

	pub(crate) fn prune(&mut self, bounds: &[ColumnBound], passthrough: &[&str]) {
		let mut rows: Vec<Range<usize>> = self.remaining.iter().cloned().collect();
		let handle = self.handle.clone();
		let encoded = handle
			.block_encoding()
			.map(|encoding| NameLookup::new(encoding.user.iter().map(|user| user.name.as_str())));
		let has_stored_values = |column: &str| {
			passthrough.contains(&column)
				|| encoded.as_ref().is_none_or(|encoded| !encoded.contains(column))
		};
		for bound in bounds.iter().filter(|bound| has_stored_values(&bound.column)) {
			let Some(chunks) = self.handle.find_chunk_stats(&bound.column) else {
				continue;
			};
			let mut kept = Vec::with_capacity(chunks.len());
			for chunk in chunks
				.into_iter()
				.filter(|chunk| !chunk.range.is_some_and(|range| bound.excludes(range)))
			{
				push_coalesced(&mut kept, chunk.rows);
			}
			rows = intersect_rows(&rows, &kept);
		}
		self.remaining = rows.into_iter().filter(|rows| !rows.is_empty()).collect();
	}

	pub(crate) fn next_front(&mut self) -> Result<Window, ValueError> {
		let Some(front) = self.remaining.front().cloned() else {
			return Ok(Window::Done);
		};
		let end = (front.start + self.batch_size).min(front.end);
		let window = self.read(front.start..end)?;
		if let (Window::Rows(_), Some(front)) = (&window, self.remaining.front_mut()) {
			front.start = end;
		}
		if self.remaining.front().is_some_and(|front| front.is_empty()) {
			self.remaining.pop_front();
		}
		Ok(window)
	}

	pub(crate) fn next_back(&mut self) -> Result<Window, ValueError> {
		let Some(back) = self.remaining.back().cloned() else {
			return Ok(Window::Done);
		};
		let start = back.end.saturating_sub(self.batch_size).max(back.start);
		let window = self.read(start..back.end)?;
		if let (Window::Rows(_), Some(back)) = (&window, self.remaining.back_mut()) {
			back.end = start;
		}
		if self.remaining.back().is_some_and(|back| back.is_empty()) {
			self.remaining.pop_back();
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
		let chunk_start = self.handle.chunk_start(window.start);
		let start = match self.lookback {
			Lookback::Rows(back) => window.start.saturating_sub(back).max(chunk_start),
			Lookback::Chunk => chunk_start,
		};
		start..window.end
	}

	fn rows(&self, loaded: BlockData, window: Range<usize>, start: usize) -> Result<Vec<Row>, ValueError> {
		let data = self.decoder.decode_window(loaded, window.start - start..window.end - start)?;
		let mut reader = BlockReader::new(Arc::new(data), window.len(), self.session.clone());
		reader.next().unwrap_or_else(|| Ok(Vec::new()))
	}
}
