// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Reverse, collections::BinaryHeap};
#[cfg(feature = "column")]
use std::{collections::VecDeque, sync::Arc};

#[cfg(feature = "column")]
use reifydb_codec::row::shape::registered::RegisteredRowShape;
use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, view::Row},
};
#[cfg(feature = "column")]
use reifydb_model::interface::catalog::column_block::{ColumnBlock, ColumnBlockSource};
use reifydb_model::{internal_err, key::any::TaggedKey};
#[cfg(feature = "column")]
use reifydb_store_column::decode::BlockDecoder;
#[cfg(feature = "column")]
use reifydb_store_column::store::ColumnStore;
use reifydb_transaction_api::transaction::Transaction;
#[cfg(feature = "column")]
use reifydb_value::value::partition::PartitionSpan;
use reifydb_value::{error::ValueError, reifydb_assertions, value::partition::Partition};
use tracing::instrument;

use super::series::SeriesScanNode;
#[cfg(feature = "column")]
use super::{
	column_prune::{prune_by_bounds, prune_series_blocks},
	column_sealed::{SealedSeriesRows, column_store},
	column_stream::{BlockStream, Window},
	stored::Fetched,
};
use crate::vm::volcano::query::{Next, QueryContext, QueryNode, WaitId};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum MergeKey {
	Newest(EncodedKey),
	Oldest(Option<u8>, u64, u64, Option<Partition>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
	Load,
	Prime(usize),
	Merge,
}

enum Pulled {
	Row(TaggedKey, Row),
	#[cfg(feature = "column")]
	Pending(WaitId),
	Done,
}

pub struct TieredSeriesScanNode {
	rows: SeriesScanNode,
	#[cfg(feature = "column")]
	blocks: Vec<BlockHead>,
	phase: Phase,
	heads: BinaryHeap<Reverse<(MergeKey, usize)>>,
	pending: Vec<Option<Row>>,
	#[cfg(reifydb_assertions)]
	last: Option<MergeKey>,
}

impl TieredSeriesScanNode {
	pub fn new(rows: SeriesScanNode) -> Self {
		Self {
			rows,
			#[cfg(feature = "column")]
			blocks: Vec::new(),
			phase: Phase::Load,
			heads: BinaryHeap::new(),
			pending: Vec::new(),
			#[cfg(reifydb_assertions)]
			last: None,
		}
	}

	fn open<'a>(&mut self, rx: &mut Transaction<'a>) -> Result<Option<WaitId>, ValueError> {
		if self.phase == Phase::Load {
			#[cfg(feature = "column")]
			if !self.rows.exhausted {
				self.load_blocks(rx)?;
			}
			self.reset_pending();
			self.phase = Phase::Prime(0);
		}
		while let Phase::Prime(source) = self.phase {
			if let Some(wait) = self.pull(rx, source)? {
				return Ok(Some(wait));
			}
			self.phase = match source + 1 < self.pending.len() {
				true => Phase::Prime(source + 1),
				false => Phase::Merge,
			};
		}
		Ok(None)
	}

	#[cfg(feature = "column")]
	fn load_blocks(&mut self, rx: &mut Transaction<'_>) -> Result<(), ValueError> {
		let blocks = self.open_blocks(rx)?;
		self.blocks = blocks;
		Ok(())
	}

	fn reset_pending(&mut self) {
		let count = self.sources();
		self.pending.clear();
		self.pending.resize_with(count, Option::default);
	}

	fn sources(&self) -> usize {
		#[cfg(feature = "column")]
		let blocks = self.blocks.len();
		#[cfg(not(feature = "column"))]
		let blocks = 0;
		1 + blocks
	}

	fn pull<'a>(&mut self, rx: &mut Transaction<'a>, source: usize) -> Result<Option<WaitId>, ValueError> {
		match self.next_row(rx, source)? {
			Pulled::Row(key, row) => {
				let key = self.merge_key(key)?;
				self.hold(source, key, row);
				Ok(None)
			}
			#[cfg(feature = "column")]
			Pulled::Pending(wait) => Ok(Some(wait)),
			Pulled::Done => Ok(None),
		}
	}

	fn next_row(&mut self, rx: &mut Transaction<'_>, source: usize) -> Result<Pulled, ValueError> {
		match source {
			0 => Ok(match self.rows.next_keyed(rx)? {
				Some((key, row)) => Pulled::Row(key, row),
				None => Pulled::Done,
			}),
			#[cfg(feature = "column")]
			block => self.blocks[block - 1].next(rx, &mut self.rows),
			#[cfg(not(feature = "column"))]
			_ => Ok(Pulled::Done),
		}
	}

	fn hold(&mut self, source: usize, key: MergeKey, row: Row) {
		self.pending[source] = Some(row);
		self.heads.push(Reverse((key, source)));
	}

	fn merge_key(&self, key: TaggedKey) -> Result<MergeKey, ValueError> {
		if !self.rows.oldest_first {
			return Ok(MergeKey::Newest(key.encode()));
		}
		match key {
			TaggedKey::SeriesRow(key) => Ok(MergeKey::Oldest(key.variant_tag, key.key, key.sequence, None)),
			TaggedKey::PartitionedSeriesRow(key) => {
				Ok(MergeKey::Oldest(key.variant_tag, key.key, key.sequence, Some(key.partition)))
			}
			key => internal_err!("an oldest-first series scan yielded a foreign key {:?}", key),
		}
	}

	#[cfg(feature = "column")]
	fn open_blocks<'a>(&self, rx: &mut Transaction<'a>) -> Result<Vec<BlockHead>, ValueError> {
		let blocks = self.list_blocks(rx)?;
		let heads = Vec::new();
		if blocks.is_empty() {
			return Ok(heads);
		}
		self.open_heads(rx, blocks)
	}

	#[cfg(feature = "column")]
	fn list_blocks(&self, rx: &mut Transaction<'_>) -> Result<Vec<ColumnBlock>, ValueError> {
		let services = &self.rows.context.services;
		let def = self.rows.series.def();
		let blocks = match self.rows.partition.clone() {
			Some(partition) => {
				services.catalog.list_column_blocks_for_series_partition(rx, def.id, partition)?
			}
			None => services.catalog.list_column_blocks_for_series(rx, def.id)?,
		};
		let blocks = match &self.rows.span {
			Some(span) => blocks.into_iter().filter(|block| block_within(block, span)).collect(),
			None => blocks,
		};
		let blocks = prune_series_blocks(blocks, self.rows.key_range_start, self.rows.key_range_end);
		Ok(prune_by_bounds(blocks, &self.rows.bounds))
	}

	#[cfg(feature = "column")]
	fn open_heads(&self, rx: &mut Transaction<'_>, blocks: Vec<ColumnBlock>) -> Result<Vec<BlockHead>, ValueError> {
		let services = &self.rows.context.services;
		let def = self.rows.series.def();
		let opener = BlockOpener {
			rows: &self.rows,
			store: column_store(services, def)?,
			decoder: BlockDecoder::new(services.block_encodings.clone()),
			shape: services.catalog.find_series_shape(rx, def)?,
		};
		let mut heads = Vec::with_capacity(blocks.len());
		for block in &blocks {
			heads.push(opener.open_head(block)?);
		}
		Ok(heads)
	}
}

#[cfg(feature = "column")]
fn block_within(block: &ColumnBlock, span: &PartitionSpan) -> bool {
	match &block.source {
		ColumnBlockSource::Series {
			partition,
			..
		} => partition.as_ref().is_some_and(|partition| span.contains(partition)),
	}
}

#[cfg(feature = "column")]
struct BlockOpener<'a> {
	rows: &'a SeriesScanNode,
	store: Arc<ColumnStore>,
	decoder: BlockDecoder,
	shape: RegisteredRowShape,
}

#[cfg(feature = "column")]
impl BlockOpener<'_> {
	fn open_head(&self, block: &ColumnBlock) -> Result<BlockHead, ValueError> {
		let mut stream = BlockStream::open(
			&self.store,
			self.decoder.clone(),
			block,
			self.rows.context.batch_size as usize,
			self.rows.context.io.clone(),
		)?;
		if !self.rows.bounds.is_empty() {
			let def = self.rows.series.def();
			let passthrough: Vec<&str> =
				[def.key.column()].into_iter().chain(def.tag.map(|_| "tag")).collect();
			stream.prune(&self.rows.bounds, &passthrough);
		}
		let sealed =
			SealedSeriesRows::new(self.rows.series.def(), block, &stream.layout()?, self.shape.clone())?;
		Ok(BlockHead {
			stream,
			sealed,
			ready: VecDeque::new(),
		})
	}
}

#[cfg(feature = "column")]
#[derive(Default)]
struct EncodedRows {
	keys: Vec<TaggedKey>,
	fetched: Vec<Fetched>,
}

#[cfg(feature = "column")]
struct BlockHead {
	stream: BlockStream,
	sealed: SealedSeriesRows,
	ready: VecDeque<(TaggedKey, Row)>,
}

#[cfg(feature = "column")]
impl BlockHead {
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, rows: &mut SeriesScanNode) -> Result<Pulled, ValueError> {
		loop {
			let keyed = match rows.oldest_first {
				true => self.ready.pop_back(),
				false => self.ready.pop_front(),
			};
			if let Some((key, row)) = keyed {
				return Ok(Pulled::Row(key, row));
			}
			let window = match rows.oldest_first {
				true => self.stream.next_back()?,
				false => self.stream.next_front()?,
			};
			match window {
				Window::Rows(batch) => self.fill(rx, rows, batch)?,
				Window::Pending(wait) => return Ok(Pulled::Pending(wait)),
				Window::Done => return Ok(Pulled::Done),
			}
		}
	}

	fn fill<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		rows: &mut SeriesScanNode,
		batch: Vec<Row>,
	) -> Result<(), ValueError> {
		let encoded = self.encode_batch(rows, batch)?;
		if !encoded.fetched.is_empty() {
			self.store_rows(rx, rows, encoded)?;
		}
		Ok(())
	}

	fn store_rows(
		&mut self,
		rx: &mut Transaction<'_>,
		rows: &mut SeriesScanNode,
		encoded: EncodedRows,
	) -> Result<(), ValueError> {
		self.ready.extend(encoded.keys.into_iter().zip(rows.rows_of(rx, encoded.fetched)?));
		Ok(())
	}

	fn encode_batch(&self, rows: &SeriesScanNode, batch: Vec<Row>) -> Result<EncodedRows, ValueError> {
		let mut encoded = EncodedRows::default();
		for row in batch {
			self.encode(rows, &row, &mut encoded)?;
		}
		Ok(encoded)
	}

	fn encode(&self, rows: &SeriesScanNode, row: &Row, encoded: &mut EncodedRows) -> Result<(), ValueError> {
		let def = rows.series.def();
		let tag = self.sealed.tag(def, row)?;
		if rows.variant_tag.is_some() && rows.variant_tag != tag {
			return Ok(());
		}
		let key = self.sealed.key(def, row)?;
		if rows.key_range_start.is_some_and(|start| key < start)
			|| rows.key_range_end.is_some_and(|end| key >= end)
		{
			return Ok(());
		}
		let sealed = self.sealed.row(def, row)?;
		let fetched =
			rows.fetched(sealed.bytes, sealed.key_value, sealed.sequence, sealed.tag, sealed.partition)?;
		encoded.keys.push(sealed.key);
		encoded.fetched.push(fetched);
		Ok(())
	}
}

impl QueryNode for TieredSeriesScanNode {
	fn layout(&self) -> &RowLayout {
		self.rows.layout()
	}

	#[instrument(name = "volcano::scan::series_tiered::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if let Some(wait) = self.open(rx)? {
			return Ok(Next::Pending(wait));
		}
		let Some(Reverse((key, source))) = self.heads.pop() else {
			return Ok(Next::Done);
		};
		let row = self.pending[source].take();
		if let Some(wait) = self.pull(rx, source)? {
			self.pending[source] = row;
			self.heads.push(Reverse((key, source)));
			return Ok(Next::Pending(wait));
		}
		reifydb_assertions! {
			assert!(
				self.last.as_ref().is_none_or(|last| *last < key),
				"a series scan yielded a merge key that is not strictly after the previous one, so a row \
				 would come out twice or out of order across tiers (key={key:?}, previous={:?})",
				self.last
			);
			self.last = Some(key.clone());
		}
		let _ = key;
		Ok(row.into())
	}

	fn describe(&self) -> (&'static str, String) {
		("TieredSeriesScanNode", self.rows.describe().1)
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}

#[cfg(all(test, feature = "column"))]
mod tests;
