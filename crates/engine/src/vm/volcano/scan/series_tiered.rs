// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(feature = "column")]
use std::{collections::VecDeque, sync::Arc};
use std::{cmp::Reverse, collections::BinaryHeap};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, view::Row},
};
#[cfg(feature = "column")]
use reifydb_codec::row::{bytes::EncodedBytes, shape::RowShape, view::RowSlot};
use reifydb_core::{internal_err, key::any::TaggedKey};
#[cfg(feature = "column")]
use reifydb_core::{
	common::TimeSource,
	error::diagnostic::internal::internal,
	interface::catalog::{column_block::ColumnBlock, storage::StorageId},
	key::series::{SeriesRowKey, partitioned::PartitionedSeriesRowKey},
};
#[cfg(feature = "column")]
use reifydb_store_column::{reader::BlockReader, store::ColumnStore};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, reifydb_assertions};
use reifydb_value::value::partition::Partition;
#[cfg(feature = "column")]
use reifydb_value::value::{datetime::DateTime, system_columns::SystemColumn};
use tracing::instrument;

#[cfg(feature = "column")]
use super::{
	column_block_sequence::load_block, column_decode::BlockDecoder, column_prune::prune_series_blocks,
	stored::Fetched,
};
use super::series::SeriesScanNode;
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
		let store = services.ioc.try_resolve::<Arc<ColumnStore>>().ok_or_else(|| {
			ValueError(Box::new(internal(format!(
				"column store is not registered, cannot read the sealed blocks of series {}",
				def.name
			))))
		})?;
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
	shape: RowShape,
	key: RowSlot,
	tag: Option<RowSlot>,
	data: Vec<RowSlot>,
	row_number: RowSlot,
	created_at: RowSlot,
	updated_at: RowSlot,
	time: Option<RowSlot>,
	partition: Option<RowSlot>,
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
		let def = rows.series.def();
		let data = load_block(store, decoder, block)?;
		let layout = data.layout()?;
		let slot = |name: &str| -> Result<RowSlot, ValueError> {
			let position = layout.position(name).ok_or_else(|| {
				ValueError(Box::new(internal(format!(
					"column block {} of series {} has no column {}",
					block.id, def.name, name
				))))
			})?;
			Ok(layout.columns()[position].slot)
		};
		let key = slot(def.key.column())?;
		let tag = match def.tag {
			Some(_) => Some(slot("tag")?),
			None => None,
		};
		let data_slots = def.data_columns().map(|column| slot(&column.name)).collect::<Result<Vec<_>, _>>()?;
		let row_number = slot(SystemColumn::RowNumbers.name())?;
		let created_at = slot(SystemColumn::CreatedAt.name())?;
		let updated_at = slot(SystemColumn::UpdatedAt.name())?;
		let time = match def.time {
			TimeSource::None => None,
			_ => Some(slot(SystemColumn::Time.name())?),
		};
		let partition = if def.partition_by.is_empty() {
			None
		} else {
			Some(slot(SystemColumn::Partitions.name())?)
		};
		Ok(Self {
			reader: BlockReader::new(Arc::new(data), rows.context.batch_size as usize, store.session().clone()),
			shape,
			key,
			tag,
			data: data_slots,
			row_number,
			created_at,
			updated_at,
			time,
			partition,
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

	fn encode(
		&self,
		rows: &SeriesScanNode,
		row: &Row,
	) -> Result<Option<(TaggedKey, Fetched)>, ValueError> {
		let def = rows.series.def();
		let tag = match self.tag {
			Some(slot) => Some(row.u8(slot).ok_or_else(|| corrupt(def.name.as_str(), "tag"))?),
			None => None,
		};
		if rows.variant_tag.is_some() && rows.variant_tag != tag {
			return Ok(None);
		}
		let key_value = row.value(self.key);
		let key = def.key_to_u64(key_value.clone()).ok_or_else(|| corrupt(def.name.as_str(), "key"))?;
		if rows.key_range_start.is_some_and(|start| key < start)
			|| rows.key_range_end.is_some_and(|end| key >= end)
		{
			return Ok(None);
		}
		let sequence = row.u64(self.row_number).ok_or_else(|| corrupt(def.name.as_str(), "row number"))?;
		let partition = match self.partition {
			Some(slot) => {
				Some(Partition(row.u128(slot).ok_or_else(|| corrupt(def.name.as_str(), "partition"))?))
			}
			None => None,
		};

		let mut values = Vec::with_capacity(1 + self.data.len());
		values.push(key_value);
		values.extend(self.data.iter().map(|slot| row.value(*slot)));
		let mut builder = self.shape.allocate_series();
		self.shape.set_values(&mut builder, &values);
		builder.set_timestamps(
			datetime(row, self.created_at, def.name.as_str())?,
			datetime(row, self.updated_at, def.name.as_str())?,
		);
		if let Some(slot) = self.time {
			builder.set_time(datetime(row, slot, def.name.as_str())?);
		}

		let storage = StorageId::series(def.id);
		let tagged = match partition {
			Some(partition) => TaggedKey::PartitionedSeriesRow(PartitionedSeriesRowKey {
				storage,
				partition,
				variant_tag: tag,
				key,
				sequence,
			}),
			None => TaggedKey::SeriesRow(SeriesRowKey {
				storage,
				variant_tag: tag,
				key,
				sequence,
			}),
		};
		let fetched = rows.fetched(EncodedBytes::from(builder.freeze()), key, sequence, tag, partition)?;
		Ok(Some((tagged, fetched)))
	}

}

#[cfg(feature = "column")]
fn datetime(row: &Row, slot: RowSlot, series: &str) -> Result<DateTime, ValueError> {
	row.datetime(slot).ok_or_else(|| corrupt(series, "timestamp"))
}

#[cfg(feature = "column")]
fn corrupt(series: &str, what: &str) -> ValueError {
	ValueError(Box::new(internal(format!("a column block row of series {series} has no {what}"))))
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
