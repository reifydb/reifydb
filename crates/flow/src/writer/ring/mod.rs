// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::{key::encoded::EncodedKey, row::bytes::EncodedBytes};
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::{
	delta::SetPre,
	interface::catalog::{ringbuffer::RingBufferMetadata, storage::StorageId},
	key::{
		any::TaggedKey,
		bound::{TaggedKeyBound, TaggedKeyBoundRange},
		row::{RowKey, partitioned::PartitionedRowKey},
	},
	return_internal_error,
	ring::{MetadataWrite, Placement, Ring, RingRead, RingStore},
};
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber},
};

use crate::{
	txn::{FlowStorageTransaction, Range, StorageTransaction},
	writer::{Written, table::TableRowAddress},
};

pub fn ring_row_encoded(storage: StorageId, partition: Option<Partition>, row: RowNumber) -> EncodedKey {
	TableRowAddress {
		storage,
		partition,
		row,
	}
	.encoded()
}

pub fn ring_row_tagged(storage: StorageId, partition: Option<Partition>, row: RowNumber) -> TaggedKey {
	TableRowAddress {
		storage,
		partition,
		row,
	}
	.tagged()
}

pub fn ring_row_range(storage: StorageId, partition: Option<Partition>) -> TaggedKeyBoundRange {
	match partition {
		Some(partition) => PartitionedRowKey::partition_range(storage, partition),
		None => RowKey::full_scan(storage),
	}
}

pub fn ring_row_number(key: &TaggedKey) -> Result<RowNumber, ValueError> {
	match key {
		TaggedKey::Row(key) => Ok(key.row),
		TaggedKey::PartitionedRow(key) => Ok(key.row),
		other => return_internal_error!("a ring buffer row range yielded a non-row key {:?}", other),
	}
}

pub fn collect_ring_rows(
	range: impl Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>>,
	limit: usize,
) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
	let mut rows = Vec::new();
	for row in range.take(limit) {
		let row = row?;
		rows.push((ring_row_number(&row.key)?, row.bytes));
	}
	Ok(rows)
}

pub trait RingCounters<T> {
	fn metadata(
		&self,
		txn: &mut T,
		partitions: &[Option<Partition>],
	) -> Result<Vec<Option<RingBufferMetadata>>, ValueError>;

	fn reserve(&self, txn: &mut T, batch_count: u64) -> Result<u64, ValueError>;
}

pub trait RingMetadataWriter<T>: RingCounters<T> {
	fn save_metadata(
		&self,
		txn: &mut T,
		entries: &[(Option<Partition>, RingBufferMetadata)],
	) -> Result<(), ValueError>;

	fn remove_metadata(&self, txn: &mut T, partitions: &[Option<Partition>]) -> Result<(), ValueError>;
}

pub struct RingAdapter<'a, T, C> {
	pub txn: &'a mut T,
	pub counters: &'a C,
	pub storage: StorageId,
}

impl<T: StorageTransaction + Range, C: RingCounters<T>> RingRead for RingAdapter<'_, T, C> {
	fn metadata(
		&mut self,
		partitions: &[Option<Partition>],
	) -> Result<Vec<Option<RingBufferMetadata>>, ValueError> {
		self.counters.metadata(self.txn, partitions)
	}

	fn rows(&mut self, rows: &[(Option<Partition>, RowNumber)]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		if rows.is_empty() {
			return Ok(Vec::new());
		}
		let keys: Vec<TaggedKey> = rows
			.iter()
			.map(|(partition, row)| ring_row_tagged(self.storage, partition.clone(), *row))
			.collect();
		self.txn.get_tagged(&keys)
	}

	fn oldest(
		&mut self,
		partition: Option<Partition>,
		after: Option<RowNumber>,
		limit: usize,
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		let resume = after.map(|row| ring_row_tagged(self.storage, partition.clone(), row));
		let range = ring_row_range(self.storage, partition.clone()).resume_before(resume.as_ref());
		let rows = collect_ring_rows(self.txn.range_rev_untracked(range.clone(), limit)?, limit)?;
		let marked = match rows.last() {
			Some(&(last, _)) if rows.len() == limit => TaggedKeyBoundRange {
				start: Bound::Included(TaggedKeyBound::Key(ring_row_tagged(
					self.storage,
					partition,
					last,
				))),
				end: range.end,
			},
			_ => range,
		};
		self.txn.mark_range(marked)?;
		Ok(rows)
	}
}

impl<T: StorageTransaction + Range, C: RingCounters<T>> RingStore for RingAdapter<'_, T, C> {
	fn reserve(&mut self, batch_count: u64) -> Result<u64, ValueError> {
		self.counters.reserve(self.txn, batch_count)
	}
}

pub struct RingMetadata<'a, T: StorageTransaction + Range> {
	txn: &'a mut T,
	storage: StorageId,
}

impl<'a, T: StorageTransaction + Range> RingMetadata<'a, T> {
	pub fn new(txn: &'a mut T, storage: StorageId) -> Self {
		Self {
			txn,
			storage,
		}
	}

	fn adapter<'b, C: RingCounters<T>>(&'b mut self, counters: &'b C) -> RingAdapter<'b, T, C> {
		RingAdapter {
			txn: &mut *self.txn,
			counters,
			storage: self.storage,
		}
	}

	pub fn place<C: RingCounters<T>>(
		&mut self,
		counters: &C,
		ring: &mut Ring,
		requests: &[(Option<Partition>, Vec<RowNumber>)],
	) -> Result<Vec<Vec<Placement>>, ValueError> {
		ring.place(&mut self.adapter(counters), requests)
	}

	pub fn reserve<C: RingCounters<T>>(&mut self, counters: &C, count: usize) -> Result<u64, ValueError> {
		self.adapter(counters).reserve(count as u64)
	}

	pub fn release<C: RingCounters<T>>(
		&mut self,
		counters: &C,
		ring: &mut Ring,
		requests: &[(Option<Partition>, Vec<RowNumber>)],
	) -> Result<Vec<Vec<Option<EncodedBytes>>>, ValueError> {
		ring.remove(&mut self.adapter(counters), requests)
	}

	pub fn save<C: RingMetadataWriter<T>>(&mut self, counters: &C, ring: &Ring) -> Result<(), ValueError> {
		let mut saved = Vec::new();
		let mut dropped = Vec::new();
		for write in ring.writes() {
			match write {
				MetadataWrite::Save(partition, metadata) => saved.push((partition, metadata)),
				MetadataWrite::Remove(partition) => dropped.push(partition),
			}
		}
		if !saved.is_empty() {
			counters.save_metadata(self.txn, &saved)?;
		}
		if !dropped.is_empty() {
			counters.remove_metadata(self.txn, &dropped)?;
		}
		Ok(())
	}
}

pub struct RingWriter<'a, T: StorageTransaction> {
	txn: &'a mut T,
}

impl<'a, T: StorageTransaction> RingWriter<'a, T> {
	pub fn new(txn: &'a mut T) -> Self {
		Self {
			txn,
		}
	}

	pub fn insert(&mut self, rows: Vec<(TaggedKey, EncodedBytes, SetPre)>) -> Result<Written, ValueError> {
		self.set_tagged(rows)
	}

	pub fn update(&mut self, rows: Vec<(TaggedKey, EncodedBytes, SetPre)>) -> Result<Written, ValueError> {
		self.set_tagged(rows)
	}

	pub fn delete(&mut self, rows: Vec<(TaggedKey, EncodedBytes)>) -> Result<Written, ValueError> {
		let replaced = rows.iter().map(|(_, pre)| pre.clone()).collect();
		self.txn.remove_with_pre(rows)?;
		Ok(Written {
			written: Vec::new(),
			replaced,
		})
	}

	fn set_tagged(&mut self, rows: Vec<(TaggedKey, EncodedBytes, SetPre)>) -> Result<Written, ValueError> {
		let written = rows.iter().map(|(_, row, _)| row.clone()).collect();
		self.txn.set_with_pre(rows)?;
		Ok(Written {
			written,
			replaced: Vec::new(),
		})
	}
}

pub struct FlowRingWriter<'a, T: FlowStorageTransaction> {
	txn: &'a mut T,
}

impl<'a, T: FlowStorageTransaction> FlowRingWriter<'a, T> {
	pub fn new(txn: &'a mut T) -> Self {
		Self {
			txn,
		}
	}

	pub fn insert(&mut self, keys: Vec<EncodedKey>, rows: Vec<EncodedBytes>) -> Result<(), ValueError> {
		self.txn.set(keys, rows)
	}

	pub fn update(&mut self, keys: Vec<EncodedKey>, rows: Vec<EncodedBytes>) -> Result<(), ValueError> {
		self.txn.set(keys, rows)
	}

	pub fn delete(&mut self, keys: Vec<EncodedKey>) -> Result<(), ValueError> {
		self.txn.remove(keys)
	}
}

#[cfg(test)]
mod tests;
