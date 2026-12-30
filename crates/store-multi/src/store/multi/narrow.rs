// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, btree_map::Entry},
	ops::Bound,
	sync::Arc,
};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::interface::store::{EntryKind, MultiVersionBatch, MultiVersionRow};
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{id::durability::Durability, storage::StorageId},
	key::row::{StorageRowKey, partitioned::StoragePartitionedRowKey},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store_commit::{MultiVersionScope, RangeCursor, RawEntry};
use reifydb_value::{
	error::ValueError,
	util::cowvec::CowVec,
	value::{partition::Partition, row_number::RowNumber},
};

#[cfg(test)]
use crate::store::multi::tests;
use crate::{
	store::{
		StandardMultiStore,
		multi::{
			MultiVersionPartitionedRowRangeIter, MultiVersionRowRangeIter, NarrowRangeCursor,
			NarrowRangeIter, RowRangeCursor, TIER_SCAN_CHUNK_SIZE,
		},
	},
	tier::{
		persistent::{NarrowRangeRequest, PersistentRangeLayout},
		range::NarrowLayout,
	},
};

impl StandardMultiStore {
	pub fn range_row(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StorageRowKey>,
		end: Bound<StorageRowKey>,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> MultiVersionRowRangeIter {
		self.range_narrow::<StorageRowKey>(ctx, storage, start, end, scope, batch_size)
	}

	pub fn range_partitioned_row(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StoragePartitionedRowKey>,
		end: Bound<StoragePartitionedRowKey>,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> MultiVersionPartitionedRowRangeIter {
		self.range_narrow::<StoragePartitionedRowKey>(ctx, storage, start, end, scope, batch_size)
	}

	pub fn newest_partitioned_rows(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		partitions: &[Partition],
		scope: MultiVersionScope,
	) -> Result<Vec<Option<MultiVersionRow<StoragePartitionedRowKey>>>, ValueError> {
		if partitions.is_empty() {
			return Ok(Vec::new());
		}
		let table = StoragePartitionedRowKey::kind(storage);
		let buffered: Vec<BufferedPartition> = partitions
			.iter()
			.map(|partition| self.buffered_partition(table, storage, partition, scope))
			.collect();

		#[cfg(test)]
		tests::pass_interlock();

		let stored = match &self.persistent {
			Some(persistent) if table.durability() == Durability::Persistent => {
				persistent.newest_partitioned_rows(ctx, table, partitions, scope)?
			}
			_ => vec![None; partitions.len()],
		};

		partitions
			.iter()
			.zip(buffered.into_iter().zip(stored))
			.map(|(partition, (buffered, stored))| match buffered.newest_with(stored) {
				Newest::Settled(row) => Ok(row),
				Newest::Unsettled => {
					let (start, end) = partition_bounds(partition);
					self.range_partitioned_row(ctx, storage, start, end, scope, 1)
						.next()
						.transpose()
				}
			})
			.collect()
	}

	fn buffered_partition(
		&self,
		table: EntryKind,
		storage: StorageId,
		partition: &Partition,
		scope: MultiVersionScope,
	) -> BufferedPartition {
		let widen = |bound: Bound<StoragePartitionedRowKey>| {
			bound.map(|key| StoragePartitionedRowKey::widen(storage, &key))
		};
		let (start, end) = partition_bounds(partition);
		let (start, end) = (widen(start), widen(end));
		let mut entries = Vec::new();
		let more = self.commit.range_next_into(
			table,
			&mut RangeCursor::new(),
			start.as_ref().map(|key| key.as_slice()),
			end.as_ref().map(|key| key.as_slice()),
			scope,
			TIER_SCAN_CHUNK_SIZE,
			&mut entries,
		);
		BufferedPartition {
			rows: entries
				.into_iter()
				.filter_map(|entry| {
					StoragePartitionedRowKey::narrow(table, &entry.key).map(|key| RawEntry {
						key,
						version: entry.version,
						value: entry.value,
					})
				})
				.collect(),
			more,
		}
	}

	pub fn range_narrow<L: PersistentRangeLayout>(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<L>,
		end: Bound<L>,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> NarrowRangeIter<L> {
		NarrowRangeIter {
			store: self.clone(),
			ctx: ctx.clone(),
			cursor: NarrowRangeCursor::default(),
			storage,
			start,
			end,
			scope,
			batch_size,
			current_batch: Vec::new().into_iter(),
		}
	}
}
impl StandardMultiStore {
	pub fn range_next_row(
		&self,
		ctx: &TransactionContext,
		cursor: &mut RowRangeCursor,
		storage: StorageId,
		start: Bound<StorageRowKey>,
		end: Bound<StorageRowKey>,
		scope: MultiVersionScope,
		batch_size: u64,
	) -> Result<MultiVersionBatch<StorageRowKey>, ValueError> {
		self.range_next_narrow::<StorageRowKey>(ctx, cursor, storage, start, end, scope, batch_size)
	}

	pub fn range_next_narrow<L: PersistentRangeLayout>(
		&self,
		ctx: &TransactionContext,
		cursor: &mut NarrowRangeCursor<L>,
		storage: StorageId,
		start: Bound<L>,
		end: Bound<L>,
		scope: MultiVersionScope,
		batch_size: u64,
	) -> Result<MultiVersionBatch<L>, ValueError> {
		if cursor.exhausted {
			return Ok(MultiVersionBatch {
				items: Vec::new(),
				has_more: false,
			});
		}

		let table = L::kind(storage);
		let persistent = self.persistent.as_ref().filter(|_| table.durability() == Durability::Persistent);
		if persistent.is_none() {
			cursor.persistent.finish();
		}
		let batch_size = batch_size as usize;

		let enc_start = match &start {
			Bound::Included(k) | Bound::Excluded(k) => L::widen(storage, k),
			Bound::Unbounded => L::storage_start(storage),
		};
		let enc_end = match &end {
			Bound::Included(k) | Bound::Excluded(k) => L::widen(storage, k),
			Bound::Unbounded => L::storage_end(storage),
		};
		let commit_start = match &start {
			Bound::Excluded(_) => Bound::Excluded(enc_start.as_slice()),
			_ => Bound::Included(enc_start.as_slice()),
		};
		let commit_end = match &end {
			Bound::Excluded(_) => Bound::Excluded(enc_end.as_slice()),
			_ => Bound::Included(enc_end.as_slice()),
		};

		let mut collected: BTreeMap<L, (CommitVersion, Option<CowVec<u8>>)> = BTreeMap::new();

		while collected.len() < batch_size {
			if !cursor.commit.is_exhausted() {
				self.commit.range_next_into(
					table,
					&mut cursor.commit,
					commit_start,
					commit_end,
					scope,
					TIER_SCAN_CHUNK_SIZE,
					&mut cursor.commit_buf,
				);
				for entry in cursor.commit_buf.drain(..) {
					let Some(key) = L::narrow(table, &entry.key) else {
						continue;
					};
					merge_row(&mut collected, key, entry.version, entry.value);
				}
			}

			if let Some(persistent) = persistent
				&& !cursor.persistent.is_exhausted()
			{
				let batch = L::range_next(
					ctx,
					persistent,
					&mut cursor.persistent,
					NarrowRangeRequest {
						table,
						start: bound_ref(&start),
						end: bound_ref(&end),
						scope,
						batch_size: TIER_SCAN_CHUNK_SIZE,
						descending: false,
					},
				)?;
				for entry in batch.entries {
					merge_row(&mut collected, entry.key, entry.version, entry.value);
				}
			}

			if let Some(h) = forward_horizon_narrow(table, cursor) {
				collected.retain(|k, _| *k <= h);
				if let Some(last) = cursor.commit.last_key()
					&& L::narrow(table, last).is_some_and(|n| n > h)
				{
					cursor.commit.resume(L::widen(storage, &h));
				}
				if cursor.persistent.last_key().is_some_and(|last| *last > h)
					|| (persistent.is_some()
						&& cursor.persistent.is_exhausted() && !cursor.commit.is_exhausted())
				{
					cursor.persistent.resume(h);
				}
			}

			#[cfg(test)]
			tests::pass_interlock();

			if cursor.commit.is_exhausted() && cursor.persistent.is_exhausted() {
				cursor.exhausted = true;
				break;
			}
		}

		let items: Vec<MultiVersionRow<L>> = collected
			.into_iter()
			.filter_map(|(key, (v, value))| {
				value.map(|val| MultiVersionRow {
					key,
					bytes: EncodedBytes(val),
					version: v,
				})
			})
			.collect();

		Ok(MultiVersionBatch {
			items,
			has_more: !cursor.exhausted,
		})
	}
}

struct BufferedPartition {
	rows: Vec<RawEntry<StoragePartitionedRowKey>>,
	more: bool,
}

enum Newest {
	Settled(Option<MultiVersionRow<StoragePartitionedRowKey>>),
	Unsettled,
}

impl BufferedPartition {
	fn newest_with(self, stored: Option<RawEntry<StoragePartitionedRowKey>>) -> Newest {
		let settled = |entry: RawEntry<StoragePartitionedRowKey>| {
			Newest::Settled(entry.value.map(|value| MultiVersionRow {
				key: entry.key,
				bytes: EncodedBytes(value),
				version: entry.version,
			}))
		};
		let live = self.rows.iter().position(|entry| entry.value.is_some());
		let Some(stored) = stored else {
			return match live {
				Some(live) => self.rows.into_iter().nth(live).map_or(Newest::Unsettled, settled),
				None if self.more => Newest::Unsettled,
				None => Newest::Settled(None),
			};
		};
		if let Some(live) = live {
			let newest = &self.rows[live];
			if newest.key < stored.key || (newest.key == stored.key && newest.version >= stored.version) {
				return self.rows.into_iter().nth(live).map_or(Newest::Unsettled, settled);
			}
		}
		let covered = !self.more || self.rows.last().is_some_and(|last| last.key >= stored.key);
		let overwritten =
			self.rows.iter().any(|entry| entry.key == stored.key && entry.version > stored.version);
		match covered && !overwritten {
			true => settled(stored),
			false => Newest::Unsettled,
		}
	}
}

fn partition_bounds(partition: &Partition) -> (Bound<StoragePartitionedRowKey>, Bound<StoragePartitionedRowKey>) {
	let key = |row: u64| StoragePartitionedRowKey::new(partition.clone(), RowNumber(row));
	(Bound::Included(key(u64::MAX)), Bound::Included(key(0)))
}

fn forward_horizon_narrow<L: NarrowLayout>(table: EntryKind, cursor: &NarrowRangeCursor<L>) -> Option<L> {
	let mut horizon: Option<L> = None;
	if !cursor.commit.is_exhausted() {
		horizon = Some(L::narrow(table, cursor.commit.last_key()?)?);
	}
	if !cursor.persistent.is_exhausted() {
		let last = cursor.persistent.last_key()?.clone();
		horizon = Some(match horizon {
			None => last,
			Some(prev) => {
				if last < prev {
					last
				} else {
					prev
				}
			}
		});
	}
	horizon
}

fn bound_ref<K>(bound: &Bound<K>) -> Bound<&K> {
	match bound {
		Bound::Included(k) => Bound::Included(k),
		Bound::Excluded(k) => Bound::Excluded(k),
		Bound::Unbounded => Bound::Unbounded,
	}
}

fn merge_row<K: Ord>(
	collected: &mut BTreeMap<K, (CommitVersion, Option<CowVec<u8>>)>,
	key: K,
	version: CommitVersion,
	value: Option<CowVec<u8>>,
) {
	match collected.entry(key) {
		Entry::Vacant(slot) => {
			slot.insert((version, value));
		}
		Entry::Occupied(mut slot) => {
			if version > slot.get().0 {
				slot.insert((version, value));
			}
		}
	}
}
