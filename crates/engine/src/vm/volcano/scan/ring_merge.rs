// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cmp::Reverse,
	collections::{BinaryHeap, VecDeque},
	ops::Range,
};

use reifydb_codec::row::{bytes::EncodedBytes, ringbuffer::EncodedRingBufferRow};
use reifydb_core::{interface::catalog::ringbuffer::PartitionedMetadata, internal_error};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};

use crate::vm::volcano::scan::ringbuffer::{RingSource, head_cursor};

const MERGE_WINDOW: usize = 64;

struct MergeHead {
	partition: Option<Partition>,
	after: Option<RowNumber>,
	exhausted: bool,
	buffer: VecDeque<(RowNumber, EncodedBytes)>,
}

type MergeOrder = (DateTime, Option<Partition>, u64);

pub(crate) type RingRow = (Option<Partition>, RowNumber, EncodedBytes);

pub(crate) struct OldestFirstMerge {
	heads: Vec<MergeHead>,
	queue: BinaryHeap<Reverse<(MergeOrder, usize)>>,
}

impl OldestFirstMerge {
	pub(crate) fn open(
		txn: &mut Transaction<'_>,
		source: &RingSource,
		partitions: &[PartitionedMetadata],
	) -> Result<Self, ValueError> {
		let heads = Self::list_heads(partitions);
		let queue = BinaryHeap::new();
		let mut merge = Self {
			heads,
			queue,
		};
		merge.enqueue_all(txn, source)?;
		Ok(merge)
	}

	fn list_heads(partitions: &[PartitionedMetadata]) -> Vec<MergeHead> {
		partitions
			.iter()
			.map(|listed| MergeHead {
				partition: listed.partition.clone(),
				after: head_cursor(listed),
				exhausted: false,
				buffer: VecDeque::new(),
			})
			.collect()
	}

	fn enqueue_all(&mut self, rx: &mut Transaction<'_>, source: &RingSource) -> Result<(), ValueError> {
		for index in self.head_indexes() {
			self.enqueue(rx, source, index)?;
		}
		Ok(())
	}

	fn head_indexes(&self) -> Range<usize> {
		0..self.heads.len()
	}

	fn enqueue(&mut self, txn: &mut Transaction<'_>, source: &RingSource, index: usize) -> Result<(), ValueError> {
		let head = &mut self.heads[index];
		if head.buffer.is_empty() && !head.exhausted {
			let window = source.oldest(txn, head.partition.clone(), head.after, MERGE_WINDOW)?;
			head.exhausted = window.len() < MERGE_WINDOW;
			head.after = window.last().map(|&(row, _)| row).or(head.after);
			head.buffer.extend(window);
		}
		if let Some((_, bytes)) = head.buffer.front() {
			let row = EncodedRingBufferRow::view(bytes);
			self.queue.push(Reverse(((row.created_at(), head.partition.clone(), row.sequence()), index)));
		}
		Ok(())
	}

	pub(crate) fn next(
		&mut self,
		txn: &mut Transaction<'_>,
		source: &RingSource,
		batch_size: usize,
	) -> Result<Vec<RingRow>, ValueError> {
		let mut rows = Vec::new();
		while rows.len() < batch_size && !self.queue.is_empty() {
			self.take_next(txn, source, &mut rows)?;
		}
		Ok(rows)
	}

	fn take_next(
		&mut self,
		rx: &mut Transaction<'_>,
		source: &RingSource,
		rows: &mut Vec<RingRow>,
	) -> Result<(), ValueError> {
		let Some(Reverse((_, index))) = self.queue.pop() else {
			return Ok(());
		};
		let row = self.pop_head(index)?;
		rows.push(row);
		self.enqueue(rx, source, index)
	}

	fn pop_head(&mut self, index: usize) -> Result<RingRow, ValueError> {
		let head = &mut self.heads[index];
		let Some((row, bytes)) = head.buffer.pop_front() else {
			return Err(internal_error!("a queued ring buffer merge head had no buffered row").into());
		};
		Ok((head.partition.clone(), row, bytes))
	}
}
