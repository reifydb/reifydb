// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cmp::Reverse,
	collections::{BinaryHeap, VecDeque},
	sync::Arc,
};

use reifydb_codec::row::{bytes::EncodedBytes, ringbuffer::EncodedRingBufferRow, view::Row};
use reifydb_core::{
	common::TimeSource,
	interface::{
		catalog::{
			column::Column, object::ObjectId, ringbuffer::PartitionedMetadata, storage::StorageId,
			view::View,
		},
		resolved::{buffer::ResolvedRingBuffer, view::ResolvedView},
	},
	internal_error,
	key::{
		any::TaggedKey,
		partition::PartitionKey,
		row::{RowKey, partitioned::PartitionedRowKey},
	},
	partition::{partition_col_indices, registry_values},
};
use reifydb_flow::writer::ring::{collect_ring_rows, ring_row_range};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber, system_columns::SystemColumn},
};
use tracing::instrument;

use super::{
	guard_view_read, source_system_columns,
	stored::{Fetched, StoredRows, find_dictionaries, stored_entries, stored_reads, system_entries, system_stamps},
};
use crate::vm::volcano::{
	layout::RowLayout,
	query::{QueryContext, QueryNode},
};

const MERGE_WINDOW: usize = 64;

const SCAN_BATCH: usize = 1024;

struct RingSource {
	storage: StorageId,
	name: String,
	columns: Vec<Column>,
	registry: Option<ObjectId>,
	only: Option<Partition>,
	view: Option<ResolvedView>,
}

impl RingSource {
	fn key(&self, partition: Option<Partition>, row: RowNumber) -> TaggedKey {
		match partition {
			Some(partition) => PartitionedRowKey::new(self.storage, partition, row).into(),
			None => RowKey::new(self.storage, row).into(),
		}
	}

	fn list_partitions(
		&self,
		txn: &mut Transaction<'_>,
		ctx: &QueryContext,
	) -> Result<Vec<PartitionedMetadata>, ValueError> {
		let catalog = &ctx.services.catalog;
		let found = match self.only {
			Some(partition) => {
				catalog.find_ringbuffer_partition(txn, self.storage, partition)?.into_iter().collect()
			}
			None => catalog.list_ringbuffer_partitions(txn, self.storage)?,
		};
		let mut listed: Vec<PartitionedMetadata> =
			found.into_iter().filter(|listed| !listed.metadata.is_empty()).collect();
		if let Some(object) = self.registry
			&& listed.len() > 1
		{
			let keys: Vec<TaggedKey> = listed
				.iter()
				.map(|listed| PartitionKey::new(object, listed.partition.unwrap_or_default()).into())
				.collect();
			let values: Vec<_> = txn
				.get(&keys)?
				.into_iter()
				.map(|row| row.map(|row| registry_values(&row.bytes)).unwrap_or_default())
				.collect();
			let mut ordered: Vec<_> = values.into_iter().zip(listed).collect();
			ordered.sort_by(|left, right| left.0.cmp(&right.0));
			listed = ordered.into_iter().map(|(_, listed)| listed).collect();
		}
		Ok(listed)
	}

	fn oldest(
		&self,
		txn: &mut Transaction<'_>,
		partition: Option<Partition>,
		after: Option<RowNumber>,
		limit: usize,
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		let resume = after.map(|row| self.key(partition, row));
		let range = ring_row_range(self.storage, partition).resume_before(resume.as_ref());
		collect_ring_rows(txn.range_rev(range, RangeScope::All, limit.min(SCAN_BATCH))?, limit)
	}
}

fn head_cursor(listed: &PartitionedMetadata) -> Option<RowNumber> {
	listed.metadata.head.checked_sub(1).map(RowNumber)
}

struct MergeHead {
	partition: Option<Partition>,
	after: Option<RowNumber>,
	exhausted: bool,
	buffer: VecDeque<(RowNumber, EncodedBytes)>,
}

type MergeOrder = (DateTime, Option<Partition>, u64);

struct OldestFirstMerge {
	heads: Vec<MergeHead>,
	queue: BinaryHeap<Reverse<(MergeOrder, usize)>>,
}

impl OldestFirstMerge {
	fn open(
		txn: &mut Transaction<'_>,
		source: &RingSource,
		partitions: &[PartitionedMetadata],
	) -> Result<Self, ValueError> {
		let mut merge = Self {
			heads: partitions
				.iter()
				.map(|listed| MergeHead {
					partition: listed.partition,
					after: head_cursor(listed),
					exhausted: false,
					buffer: VecDeque::new(),
				})
				.collect(),
			queue: BinaryHeap::new(),
		};
		for index in 0..merge.heads.len() {
			merge.enqueue(txn, source, index)?;
		}
		Ok(merge)
	}

	fn enqueue(&mut self, txn: &mut Transaction<'_>, source: &RingSource, index: usize) -> Result<(), ValueError> {
		let head = &mut self.heads[index];
		if head.buffer.is_empty() && !head.exhausted {
			let window = source.oldest(txn, head.partition, head.after, MERGE_WINDOW)?;
			head.exhausted = window.len() < MERGE_WINDOW;
			head.after = window.last().map(|&(row, _)| row).or(head.after);
			head.buffer.extend(window);
		}
		if let Some((_, bytes)) = head.buffer.front() {
			let row = EncodedRingBufferRow::view(bytes);
			self.queue.push(Reverse(((row.created_at(), head.partition, row.sequence()), index)));
		}
		Ok(())
	}

	fn next(
		&mut self,
		txn: &mut Transaction<'_>,
		source: &RingSource,
		batch_size: usize,
	) -> Result<Vec<(Option<Partition>, RowNumber, EncodedBytes)>, ValueError> {
		let mut rows = Vec::new();
		while rows.len() < batch_size {
			let Some(Reverse((_, index))) = self.queue.pop() else {
				break;
			};
			let head = &mut self.heads[index];
			let Some((row, bytes)) = head.buffer.pop_front() else {
				return Err(
					internal_error!("a queued ring buffer merge head had no buffered row").into()
				);
			};
			rows.push((head.partition, row, bytes));
			self.enqueue(txn, source, index)?;
		}
		Ok(rows)
	}
}

pub struct RingBufferScan {
	source: RingSource,
	partitions: Vec<PartitionedMetadata>,
	current_partition_index: usize,
	stored: StoredRows,
	ready: VecDeque<Row>,
	current_partition_rows: Vec<(RowNumber, EncodedBytes)>,
	current_partition_cursor: usize,
	current_partition_loaded: bool,
	finished: bool,
	context: Arc<QueryContext>,
	opened: bool,
	system_columns: Vec<SystemColumn>,
	newest_first: bool,
	oldest_first: bool,
	merge: Option<OldestFirstMerge>,
}

impl RingBufferScan {
	pub fn new(
		ringbuffer: ResolvedRingBuffer,
		partition: Option<Partition>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		let def = ringbuffer.def();
		let partitioned = !partition_col_indices(ringbuffer.columns(), &def.partition_by).is_empty();
		let system_columns = source_system_columns(partitioned, def.time != TimeSource::None, false, true);
		let source = RingSource {
			storage: def.id.into(),
			name: def.name.clone(),
			columns: ringbuffer.columns().to_vec(),
			registry: Some(ObjectId::ringbuffer(def.id)),
			only: partition,
			view: None,
		};
		Self::over(source, system_columns, false, context, rx)
	}

	pub fn for_view(
		view: ResolvedView,
		partition: Option<Partition>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		let View::RingBuffer(def) = view.def() else {
			return Err(internal_error!(
				"view {} is not ring buffer backed and cannot be scanned as a ring",
				view.def().name()
			)
			.into());
		};
		let system_columns = source_system_columns(false, true, false, true);
		let source = RingSource {
			storage: view.def().storage_id(),
			name: def.name.clone(),
			columns: def.columns.clone(),
			registry: None,
			only: partition,
			view: Some(view.clone()),
		};
		Self::over(source, system_columns, true, context, rx)
	}

	fn over(
		source: RingSource,
		system_columns: Vec<SystemColumn>,
		newest_first: bool,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		if let Some(view) = &source.view {
			guard_view_read(view, rx, &context.services)?;
		}
		let dictionaries = find_dictionaries(&source.columns, &context, rx)?;
		let mut entries = stored_entries(&source.columns, 0, stored_reads(&source.columns, dictionaries))?;
		entries.extend(system_entries(&system_columns));
		let stored = StoredRows::new(format!("ring {}", source.name), entries)?;
		let partitions = source.list_partitions(rx, &context)?;
		Ok(Self {
			source,
			partitions,
			current_partition_index: 0,
			stored,
			ready: VecDeque::new(),
			current_partition_rows: Vec::new(),
			current_partition_cursor: 0,
			current_partition_loaded: false,
			finished: false,
			context,
			opened: false,
			system_columns,
			newest_first,
			oldest_first: false,
			merge: None,
		})
	}

	pub(crate) fn oldest_first(mut self) -> Self {
		self.newest_first = false;
		self.oldest_first = true;
		self
	}

	pub(crate) fn keep_dictionary_ids(mut self) -> Self {
		self.stored.keep_dictionary_ids();
		self
	}

	pub(crate) fn exhausted(mut self) -> Self {
		self.partitions = Vec::new();
		self.merge = None;
		self
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::ringbuffer::load_partition")]
	fn load_partition_rows(
		&self,
		txn: &mut Transaction<'_>,
		index: usize,
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		let listed = &self.partitions[index];
		let mut loaded = self.source.oldest(txn, listed.partition, head_cursor(listed), usize::MAX)?;
		if self.newest_first {
			loaded.reverse();
		}
		Ok(loaded)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::ringbuffer::drain")]
	fn drain_batch(
		&mut self,
		txn: &mut Transaction<'_>,
		batch_size: usize,
	) -> Result<Vec<(Option<Partition>, RowNumber, EncodedBytes)>, ValueError> {
		let mut drained = Vec::new();
		while drained.len() < batch_size && self.current_partition_index < self.partitions.len() {
			if !self.current_partition_loaded {
				self.current_partition_rows =
					self.load_partition_rows(txn, self.current_partition_index)?;
				self.current_partition_cursor = 0;
				self.current_partition_loaded = true;
			}
			let partition = self.partitions[self.current_partition_index].partition;
			while drained.len() < batch_size
				&& self.current_partition_cursor < self.current_partition_rows.len()
			{
				let (rn, row) = self.current_partition_rows[self.current_partition_cursor].clone();
				drained.push((partition, rn, row));
				self.current_partition_cursor += 1;
			}
			if self.current_partition_cursor >= self.current_partition_rows.len() {
				self.current_partition_index += 1;
				self.current_partition_loaded = false;
			}
		}
		Ok(drained)
	}
}

impl QueryNode for RingBufferScan {
	fn layout(&self) -> &RowLayout {
		self.stored.layout()
	}

	#[instrument(name = "volcano::scan::ringbuffer::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, txn: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		loop {
			if let Some(row) = self.ready.pop_front() {
				return Ok(Some(row));
			}
			if self.finished {
				return Ok(None);
			}
			self.fetch(txn)?;
		}
	}
}

impl RingBufferScan {
	#[instrument(name = "volcano::scan::ringbuffer::fetch", level = "trace", skip_all)]
	fn fetch(&mut self, txn: &mut Transaction<'_>) -> Result<(), ValueError> {
		if !self.opened {
			self.opened = true;
			if self.oldest_first && self.partitions.len() > 1 {
				self.merge = Some(OldestFirstMerge::open(txn, &self.source, &self.partitions)?);
			}
		}
		let batch_size = self.context.batch_size as usize;
		let drained = match self.merge.as_mut() {
			Some(merge) => merge.next(txn, &self.source, batch_size)?,
			None => self.drain_batch(txn, batch_size)?,
		};
		if drained.is_empty() {
			self.finished = true;
			return Ok(());
		}
		let mut fetched = Vec::with_capacity(drained.len());
		for (partition, row_number, bytes) in drained {
			fetched.push(Fetched {
				bytes,
				row_number,
				stamps: system_stamps(&self.system_columns, row_number, partition, None)?,
			});
		}
		self.ready = self.stored.rows(txn, &self.context, fetched)?;
		Ok(())
	}
}
