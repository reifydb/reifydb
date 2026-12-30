// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cmp::Reverse,
	collections::{BinaryHeap, VecDeque},
	ops::{Bound, Range},
};

use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::{
	interface::catalog::storage::StorageId,
	internal_err,
	key::{
		any::TaggedKey, bound::TaggedKeyBoundRange, row::partitioned::PartitionedRowKey,
		series::partitioned::PartitionedSeriesRowKeyRange,
	},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{error::ValueError, value::partition::Partition};

#[derive(Clone, Copy)]
pub(crate) enum MergeLayout {
	Row,
	Series,
}

type MergeOrder = (Option<u8>, u64, u64);

impl MergeLayout {
	fn range(self, storage: StorageId, partition: Option<Partition>) -> TaggedKeyBoundRange {
		match (self, partition) {
			(MergeLayout::Row, Some(partition)) => PartitionedRowKey::partition_range(storage, partition),
			(MergeLayout::Row, None) => PartitionedRowKey::full_scan(storage),
			(MergeLayout::Series, Some(partition)) => {
				PartitionedSeriesRowKeyRange::partition_range(storage, partition)
			}
			(MergeLayout::Series, None) => PartitionedSeriesRowKeyRange::full_scan(storage),
		}
	}

	fn locate(self, key: &TaggedKey) -> Result<(Partition, MergeOrder), ValueError> {
		match (self, key) {
			(MergeLayout::Row, TaggedKey::PartitionedRow(key)) => {
				Ok((key.partition.clone(), (None, key.row.0, 0)))
			}
			(MergeLayout::Series, TaggedKey::PartitionedSeriesRow(key)) => {
				Ok((key.partition.clone(), (key.variant_tag, key.key, key.sequence)))
			}
			(_, key) => internal_err!("a partitioned oldest-first scan yielded a foreign key {:?}", key),
		}
	}
}

struct MergeHead {
	range: TaggedKeyBoundRange,
	last: Option<TaggedKey>,
	buffer: VecDeque<MultiVersionRow<TaggedKey>>,
	exhausted: bool,
}

impl MergeHead {
	fn over(range: TaggedKeyBoundRange) -> Self {
		Self {
			range,
			last: None,
			buffer: VecDeque::new(),
			exhausted: false,
		}
	}
}

pub(crate) struct PartitionMerge {
	layout: MergeLayout,
	storage: StorageId,
	fixed: Option<TaggedKeyBoundRange>,
	heads: Vec<MergeHead>,
	queue: BinaryHeap<Reverse<(MergeOrder, usize)>>,
	opened: bool,
}

impl PartitionMerge {
	pub(crate) fn new(layout: MergeLayout, storage: StorageId, fixed: Option<TaggedKeyBoundRange>) -> Self {
		Self {
			layout,
			storage,
			fixed,
			heads: Vec::new(),
			queue: BinaryHeap::new(),
			opened: false,
		}
	}

	pub(crate) fn next(
		&mut self,
		rx: &mut Transaction<'_>,
		batch_size: u64,
	) -> Result<Vec<MultiVersionRow<TaggedKey>>, ValueError> {
		if !self.opened {
			self.open(rx, batch_size)?;
		}
		let mut rows = Vec::new();
		while (rows.len() as u64) < batch_size && !self.queue.is_empty() {
			self.take_next(rx, batch_size, &mut rows)?;
		}
		Ok(rows)
	}

	fn take_next(
		&mut self,
		rx: &mut Transaction<'_>,
		batch_size: u64,
		rows: &mut Vec<MultiVersionRow<TaggedKey>>,
	) -> Result<(), ValueError> {
		let Some(Reverse((_, index))) = self.queue.pop() else {
			return Ok(());
		};
		let row = self.pop_head(index)?;
		rows.push(row);
		self.enqueue(rx, index, batch_size)
	}

	fn pop_head(&mut self, index: usize) -> Result<MultiVersionRow<TaggedKey>, ValueError> {
		let Some(row) = self.heads[index].buffer.pop_front() else {
			return internal_err!("a queued partition head of an oldest-first scan had no buffered row");
		};
		Ok(row)
	}

	fn open(&mut self, rx: &mut Transaction<'_>, batch_size: u64) -> Result<(), ValueError> {
		self.opened = true;
		let ranges = self.list_ranges(rx)?;
		for range in ranges {
			self.add_head(range);
		}
		for index in self.head_indexes() {
			self.enqueue(rx, index, batch_size)?;
		}
		Ok(())
	}

	fn add_head(&mut self, range: TaggedKeyBoundRange) {
		let head = MergeHead::over(range);
		self.heads.push(head);
	}

	fn head_indexes(&self) -> Range<usize> {
		0..self.heads.len()
	}

	fn list_ranges(&mut self, rx: &mut Transaction<'_>) -> Result<Vec<TaggedKeyBoundRange>, ValueError> {
		match self.fixed.take() {
			Some(range) => Self::only_range(range),
			None => self.discover(rx),
		}
	}

	fn only_range(range: TaggedKeyBoundRange) -> Result<Vec<TaggedKeyBoundRange>, ValueError> {
		Ok(vec![range])
	}

	fn discover(&self, rx: &mut Transaction<'_>) -> Result<Vec<TaggedKeyBoundRange>, ValueError> {
		let outer = self.layout.range(self.storage, None);
		let mut end = outer.end.clone();
		let mut ranges = Vec::new();
		loop {
			let remaining = TaggedKeyBoundRange {
				start: outer.start.clone(),
				end,
			};
			let Some(first) = rx.range_rev(remaining, RangeScope::All, 1)?.next().transpose()? else {
				return Ok(ranges);
			};
			let (partition, _) = self.layout.locate(&first.key)?;
			let range = self.layout.range(self.storage, Some(partition));
			let Bound::Included(prefix) = range.start.clone() else {
				return internal_err!(
					"a partition range of an oldest-first scan has no inclusive prefix start"
				);
			};
			end = Bound::Excluded(prefix);
			ranges.push(range);
		}
	}

	fn enqueue(&mut self, rx: &mut Transaction<'_>, index: usize, batch_size: u64) -> Result<(), ValueError> {
		let head = &mut self.heads[index];
		if head.buffer.is_empty() && !head.exhausted {
			let range = head.range.clone().resume_before(head.last.as_ref());
			head.buffer = rx
				.range_rev(range, RangeScope::All, batch_size as usize)?
				.take(batch_size as usize)
				.collect::<Result<VecDeque<_>, ValueError>>()?;
			head.exhausted = (head.buffer.len() as u64) < batch_size;
			if let Some(row) = head.buffer.back() {
				head.last = Some(row.key.clone());
			}
		}
		if let Some(row) = head.buffer.front() {
			let (_, order) = self.layout.locate(&row.key)?;
			self.queue.push(Reverse((order, index)));
		}
		Ok(())
	}
}
