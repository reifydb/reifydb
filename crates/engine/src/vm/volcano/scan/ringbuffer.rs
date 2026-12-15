// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, sync::Arc};

use reifydb_codec::row::{bytes::EncodedBytes, layout::RowLayout, view::Row};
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
		bound::TaggedKeyBoundRange,
		partition::PartitionKey,
		row::{RowKey, partitioned::PartitionedRowKey},
	},
	partition::{PartitionError, partition_col_indices, registry_values},
};
use reifydb_flow::writer::ring::{collect_ring_rows, ring_row_range};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber, system_columns::SystemColumn},
};
use tracing::instrument;

use super::{
	guard_view_read,
	ring_merge::{OldestFirstMerge, RingRow},
	source_system_columns,
	stored::{Fetched, StoredRows, find_dictionaries, stored_entries, stored_reads, system_entries, system_stamps},
};
use crate::vm::volcano::query::{QueryContext, QueryNode};

const SCAN_BATCH: usize = 1024;

pub(crate) struct RingSource {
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
				.zip(&listed)
				.map(|(row, listed)| match row {
					Some(row) => Ok(registry_values(&row.bytes)),
					None => Err(PartitionError::MissingRegistry {
						object,
						partition: listed.partition.unwrap_or_default().0,
					}
					.into()),
				})
				.collect::<Result<_, ValueError>>()?;
			let mut ordered: Vec<_> = values.into_iter().zip(listed).collect();
			ordered.sort_by(|left, right| left.0.cmp(&right.0));
			listed = ordered.into_iter().map(|(_, listed)| listed).collect();
		}
		Ok(listed)
	}

	pub(crate) fn oldest(
		&self,
		txn: &mut Transaction<'_>,
		partition: Option<Partition>,
		after: Option<RowNumber>,
		limit: usize,
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		let range = self.oldest_range(partition, after);
		read_ring_rows(txn, range, limit)
	}

	fn oldest_range(&self, partition: Option<Partition>, after: Option<RowNumber>) -> TaggedKeyBoundRange {
		let resume = self.resume_key(partition, after);
		let resume = resume.as_ref();
		let range = ring_row_range(self.storage, partition);
		range.resume_before(resume)
	}

	fn resume_key(&self, partition: Option<Partition>, after: Option<RowNumber>) -> Option<TaggedKey> {
		let row = after?;
		let key = self.key(partition, row);
		Some(key)
	}
}

fn read_ring_rows(
	rx: &mut Transaction<'_>,
	range: TaggedKeyBoundRange,
	limit: usize,
) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
	collect_ring_rows(rx.range_rev(range, RangeScope::All, limit.min(SCAN_BATCH))?, limit)
}

pub(crate) fn head_cursor(listed: &PartitionedMetadata) -> Option<RowNumber> {
	listed.metadata.head.checked_sub(1).map(RowNumber)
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

fn ring_system_columns(ringbuffer: &ResolvedRingBuffer) -> Vec<SystemColumn> {
	let def = ringbuffer.def();
	let partitioned = !partition_col_indices(ringbuffer.columns(), &def.partition_by).is_empty();
	source_system_columns(partitioned, def.time != TimeSource::None, false, true)
}

fn ring_source(ringbuffer: &ResolvedRingBuffer, partition: Option<Partition>) -> RingSource {
	let def = ringbuffer.def();
	RingSource {
		storage: def.id.into(),
		name: def.name.clone(),
		columns: ringbuffer.columns().to_vec(),
		registry: Some(ObjectId::ringbuffer(def.id)),
		only: partition,
		view: None,
	}
}

fn view_source(view: &ResolvedView, partition: Option<Partition>) -> Result<RingSource, ValueError> {
	let View::RingBuffer(def) = view.def() else {
		return Err(internal_error!(
			"view {} is not ring buffer backed and cannot be scanned as a ring",
			view.def().name()
		)
		.into());
	};
	Ok(RingSource {
		storage: view.def().storage_id(),
		name: def.name.clone(),
		columns: def.columns.clone(),
		registry: None,
		only: partition,
		view: Some(view.clone()),
	})
}

impl RingBufferScan {
	pub fn new(
		ringbuffer: ResolvedRingBuffer,
		partition: Option<Partition>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		let system_columns = ring_system_columns(&ringbuffer);
		let source = ring_source(&ringbuffer, partition);
		Self::over(source, system_columns, false, context, rx)
	}

	pub fn for_view(
		view: ResolvedView,
		partition: Option<Partition>,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
	) -> Result<Self, ValueError> {
		let source = view_source(&view, partition)?;
		let system_columns = source_system_columns(false, true, false, true);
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
		let after = head_cursor(listed);
		let mut loaded = self.source.oldest(txn, listed.partition, after, usize::MAX)?;
		if self.newest_first {
			loaded.reverse();
		}
		Ok(loaded)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::ringbuffer::drain")]
	fn drain_batch(&mut self, txn: &mut Transaction<'_>, batch_size: usize) -> Result<Vec<RingRow>, ValueError> {
		let mut drained = Vec::new();
		while drained.len() < batch_size && self.current_partition_index < self.partitions.len() {
			self.drain_partition(txn, batch_size, &mut drained)?;
		}
		Ok(drained)
	}

	fn drain_partition(
		&mut self,
		rx: &mut Transaction<'_>,
		batch_size: usize,
		drained: &mut Vec<RingRow>,
	) -> Result<(), ValueError> {
		if !self.current_partition_loaded {
			self.load_partition(rx)?;
		}
		self.take_loaded(batch_size, drained);
		Ok(())
	}

	fn load_partition(&mut self, rx: &mut Transaction<'_>) -> Result<(), ValueError> {
		let rows = self.load_partition_rows(rx, self.current_partition_index)?;
		self.current_partition_rows = rows;
		self.current_partition_cursor = 0;
		self.current_partition_loaded = true;
		Ok(())
	}

	fn take_loaded(&mut self, batch_size: usize, drained: &mut Vec<RingRow>) {
		let partition = self.partitions[self.current_partition_index].partition;
		while drained.len() < batch_size && self.current_partition_cursor < self.current_partition_rows.len() {
			let (rn, row) = self.current_partition_rows[self.current_partition_cursor].clone();
			drained.push((partition, rn, row));
			self.current_partition_cursor += 1;
		}
		if self.current_partition_cursor >= self.current_partition_rows.len() {
			self.current_partition_index += 1;
			self.current_partition_loaded = false;
		}
	}

	fn needs_batch(&self) -> bool {
		self.ready.is_empty() && !self.finished
	}
}

impl QueryNode for RingBufferScan {
	fn layout(&self) -> &RowLayout {
		self.stored.layout()
	}

	#[instrument(name = "volcano::scan::ringbuffer::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, txn: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		while self.needs_batch() {
			self.fetch(txn)?;
		}
		let row = self.ready.pop_front();
		Ok(row)
	}
}

impl RingBufferScan {
	#[instrument(name = "volcano::scan::ringbuffer::fetch", level = "trace", skip_all)]
	fn fetch(&mut self, txn: &mut Transaction<'_>) -> Result<(), ValueError> {
		if !self.opened {
			self.open(txn)?;
		}
		let drained = self.drain(txn)?;
		if drained.is_empty() {
			return self.finish();
		}
		let fetched = self.stamp_rows(drained)?;
		self.store_rows(txn, fetched)
	}

	fn open(&mut self, rx: &mut Transaction<'_>) -> Result<(), ValueError> {
		self.opened = true;
		if self.oldest_first && self.partitions.len() > 1 {
			self.open_merge(rx)?;
		}
		Ok(())
	}

	fn open_merge(&mut self, rx: &mut Transaction<'_>) -> Result<(), ValueError> {
		let merge = OldestFirstMerge::open(rx, &self.source, &self.partitions)?;
		self.merge.replace(merge);
		Ok(())
	}

	fn drain(&mut self, rx: &mut Transaction<'_>) -> Result<Vec<RingRow>, ValueError> {
		let batch_size = self.batch_size();
		match self.merge.as_mut() {
			Some(merge) => merge.next(rx, &self.source, batch_size),
			None => self.drain_batch(rx, batch_size),
		}
	}

	fn batch_size(&self) -> usize {
		self.context.batch_size as usize
	}

	fn finish(&mut self) -> Result<(), ValueError> {
		self.finished = true;
		Ok(())
	}

	fn stamp_rows(&self, drained: Vec<RingRow>) -> Result<Vec<Fetched>, ValueError> {
		let mut fetched = Vec::with_capacity(drained.len());
		for (partition, row_number, bytes) in drained {
			fetched.push(Fetched {
				bytes,
				row_number,
				stamps: system_stamps(&self.system_columns, row_number, partition, None)?,
			});
		}
		Ok(fetched)
	}

	fn store_rows(&mut self, rx: &mut Transaction<'_>, fetched: Vec<Fetched>) -> Result<(), ValueError> {
		self.ready = self.stored.rows(rx, &self.context, fetched)?;
		Ok(())
	}
}
