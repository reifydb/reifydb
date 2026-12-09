// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Reverse, collections::BinaryHeap};
#[cfg(feature = "column")]
use std::{collections::VecDeque, sync::Arc};

#[cfg(feature = "column")]
use reifydb_codec::row::shape::RowShape;
use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, view::Row},
};
#[cfg(feature = "column")]
use reifydb_core::interface::catalog::column_block::ColumnBlock;
use reifydb_core::{internal_err, key::any::TaggedKey};
#[cfg(feature = "column")]
use reifydb_store_column::{reader::BlockReader, store::ColumnStore};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, reifydb_assertions, value::partition::Partition};
use tracing::instrument;

use super::series::SeriesScanNode;
#[cfg(feature = "column")]
use super::{
	column_block_sequence::load_block,
	column_decode::BlockDecoder,
	column_prune::prune_series_blocks,
	column_sealed::{SealedSeriesRows, column_store},
	stored::Fetched,
};
use crate::vm::volcano::query::{QueryContext, QueryNode};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum MergeKey {
	Newest(EncodedKey),
	Oldest(Option<u8>, u64, u64, Option<Partition>),
}

pub struct TieredSeriesScanNode {
	rows: SeriesScanNode,
	#[cfg(feature = "column")]
	blocks: Vec<BlockHead>,
	opened: bool,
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
			opened: false,
			heads: BinaryHeap::new(),
			pending: Vec::new(),
			#[cfg(reifydb_assertions)]
			last: None,
		}
	}

	fn open<'a>(&mut self, rx: &mut Transaction<'a>) -> Result<(), ValueError> {
		#[cfg(feature = "column")]
		if !self.rows.exhausted {
			self.blocks = self.open_blocks(rx)?;
		}
		self.pending = (0..self.sources()).map(|_| None).collect();
		for source in 0..self.sources() {
			self.pull(rx, source)?;
		}
		self.opened = true;
		Ok(())
	}

	fn sources(&self) -> usize {
		#[cfg(feature = "column")]
		let blocks = self.blocks.len();
		#[cfg(not(feature = "column"))]
		let blocks = 0;
		1 + blocks
	}

	fn pull<'a>(&mut self, rx: &mut Transaction<'a>, source: usize) -> Result<(), ValueError> {
		let next = match source {
			0 => self.rows.next_keyed(rx)?,
			#[cfg(feature = "column")]
			block => self.blocks[block - 1].next(rx, &mut self.rows)?,
			#[cfg(not(feature = "column"))]
			_ => None,
		};
		if let Some((key, row)) = next {
			let key = self.merge_key(key)?;
			self.pending[source] = Some(row);
			self.heads.push(Reverse((key, source)));
		}
		Ok(())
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
		let services = &self.rows.context.services;
		let def = self.rows.series.def();
		let blocks = match self.rows.partition {
			Some(partition) => {
				services.catalog.list_column_blocks_for_series_partition(rx, def.id, partition)?
			}
			None => services.catalog.list_column_blocks_for_series(rx, def.id)?,
		};
		let blocks = prune_series_blocks(blocks, self.rows.key_range_start, self.rows.key_range_end);
		if blocks.is_empty() {
			return Ok(Vec::new());
		}
		let store = column_store(services, def)?;
		let decoder = BlockDecoder::new(services.block_encodings.clone());
		let shape = services.catalog.get_or_create_series_shape(rx, def)?;
		let mut heads = Vec::with_capacity(blocks.len());
		for block in &blocks {
			heads.push(BlockHead::new(&self.rows, &store, &decoder, block, shape.clone())?);
		}
		Ok(heads)
	}
}

#[cfg(feature = "column")]
struct BlockHead {
	reader: BlockReader,
	sealed: SealedSeriesRows,
	ready: VecDeque<(TaggedKey, Row)>,
	done: bool,
}

#[cfg(feature = "column")]
impl BlockHead {
	fn new(
		rows: &SeriesScanNode,
		store: &ColumnStore,
		decoder: &BlockDecoder,
		block: &ColumnBlock,
		shape: RowShape,
	) -> Result<Self, ValueError> {
		let data = load_block(store, decoder, block)?;
		let sealed = SealedSeriesRows::new(rows.series.def(), block, &data.layout()?, shape)?;
		Ok(Self {
			reader: BlockReader::new(
				Arc::new(data),
				rows.context.batch_size as usize,
				store.session().clone(),
			),
			sealed,
			ready: VecDeque::new(),
			done: false,
		})
	}

	fn next<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		rows: &mut SeriesScanNode,
	) -> Result<Option<(TaggedKey, Row)>, ValueError> {
		if rows.oldest_first {
			while self.fill(rx, rows)? {}
			return Ok(self.ready.pop_back());
		}
		loop {
			if let Some(keyed) = self.ready.pop_front() {
				return Ok(Some(keyed));
			}
			if !self.fill(rx, rows)? {
				return Ok(None);
			}
		}
	}

	fn fill<'a>(&mut self, rx: &mut Transaction<'a>, rows: &mut SeriesScanNode) -> Result<bool, ValueError> {
		if self.done {
			return Ok(false);
		}
		let Some(batch) = self.reader.next() else {
			self.done = true;
			return Ok(false);
		};
		let mut keys = Vec::new();
		let mut fetched = Vec::new();
		for row in batch? {
			let Some((key, fetch)) = self.encode(rows, &row)? else {
				continue;
			};
			keys.push(key);
			fetched.push(fetch);
		}
		if !fetched.is_empty() {
			self.ready.extend(keys.into_iter().zip(rows.rows_of(rx, fetched)?));
		}
		Ok(true)
	}

	fn encode(&self, rows: &SeriesScanNode, row: &Row) -> Result<Option<(TaggedKey, Fetched)>, ValueError> {
		let def = rows.series.def();
		let tag = self.sealed.tag(def, row)?;
		if rows.variant_tag.is_some() && rows.variant_tag != tag {
			return Ok(None);
		}
		let key = self.sealed.key(def, row)?;
		if rows.key_range_start.is_some_and(|start| key < start)
			|| rows.key_range_end.is_some_and(|end| key >= end)
		{
			return Ok(None);
		}
		let sealed = self.sealed.row(def, row)?;
		let fetched =
			rows.fetched(sealed.bytes, sealed.key_value, sealed.sequence, sealed.tag, sealed.partition)?;
		Ok(Some((sealed.key, fetched)))
	}
}

impl QueryNode for TieredSeriesScanNode {
	fn layout(&self) -> &RowLayout {
		self.rows.layout()
	}

	#[instrument(name = "volcano::scan::series_tiered::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		if !self.opened {
			self.open(rx)?;
		}
		let Some(Reverse((key, source))) = self.heads.pop() else {
			return Ok(None);
		};
		let row = self.pending[source].take();
		self.pull(rx, source)?;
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
		Ok(row)
	}
}
