// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, iter, ops::Bound, sync::Arc, vec};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::{
	interface::catalog::storage::StorageId,
	key::{
		any::TaggedKey,
		bound::{TaggedKeyBound, TaggedKeyBoundRange},
		row::{StorageRowKey, partitioned::StoragePartitionedRowKey},
	},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_transaction_api::multi::{RangeScope, types::DeltaEntry};
use reifydb_value::error::ValueError;

use crate::multi::{
	into_multi_scope,
	transaction::write::{
		MultiWriteTransactionImpl, partitioned_row_bounds_to_typed, row_bounds_to_typed, whole_partition,
	},
};

impl MultiWriteTransactionImpl {
	pub fn range(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		if let Some(counters) = &self.counters {
			counters.range_call();
		}
		let multi_scope = into_multi_scope(scope, self.version());
		let encoded = range.encode();
		let (mut marker, pw) = self.marker_with_pending_writes();

		marker.mark_range(range.clone());

		let pending: Vec<(TaggedKey, DeltaEntry)> = pw
			.range((range.start.as_ref(), range.end.as_ref()))
			.map(|(_, v)| (v.delta.key().clone(), v.clone()))
			.collect();

		let storage_iter = self.engine.store.range(ctx, encoded, multi_scope, batch_size);

		Box::new(MergePendingIterator::new(pending, storage_iter, false))
	}

	pub fn range_row(
		&mut self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StorageRowKey>,
		end: Bound<StorageRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<StorageRowKey>, ValueError>> + Send + '_> {
		if let Some(counters) = &self.counters {
			counters.range_call();
		}
		let multi_scope = into_multi_scope(scope, self.version());
		let range = row_bounds_to_typed(storage, &start, &end);
		let (mut marker, pw) = self.marker_with_pending_writes();

		marker.mark_range(range.clone());

		let pending: Vec<(StorageRowKey, DeltaEntry)> = pw
			.range((range.start.as_ref(), range.end.as_ref()))
			.filter_map(|(k, v)| {
				let TaggedKeyBound::Key(TaggedKey::Row(decoded)) = k else {
					return None;
				};
				(decoded.storage == storage).then(|| (StorageRowKey::new(decoded.row), v.clone()))
			})
			.collect();

		let storage_iter = self.engine.store.range_row(ctx, storage, start, end, multi_scope, batch_size);

		Box::new(MergePendingIterator::new(pending, storage_iter, false))
	}

	pub fn range_partitioned_row(
		&mut self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StoragePartitionedRowKey>,
		end: Bound<StoragePartitionedRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<StoragePartitionedRowKey>, ValueError>> + Send + '_> {
		if let Some(counters) = &self.counters {
			counters.range_call();
		}
		let multi_scope = into_multi_scope(scope, self.version());
		let range = partitioned_row_bounds_to_typed(storage, &start, &end);
		let whole_partition = whole_partition(&start, &end);
		let (mut marker, pw) = self.marker_with_pending_writes();

		match whole_partition {
			Some(partition) => marker.mark_member(storage, partition),
			None => marker.mark_range(range.clone()),
		}

		let pending: Vec<(StoragePartitionedRowKey, DeltaEntry)> = pw
			.range((range.start.as_ref(), range.end.as_ref()))
			.filter_map(|(k, v)| {
				let TaggedKeyBound::Key(TaggedKey::PartitionedRow(decoded)) = k else {
					return None;
				};
				(decoded.storage == storage).then(|| {
					(
						StoragePartitionedRowKey::new(decoded.partition.clone(), decoded.row),
						v.clone(),
					)
				})
			})
			.collect();

		let storage_iter =
			self.engine.store.range_partitioned_row(ctx, storage, start, end, multi_scope, batch_size);

		Box::new(MergePendingIterator::new(pending, storage_iter, false))
	}

	pub fn range_persistence(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		if let Some(counters) = &self.counters {
			counters.range_call();
		}
		let multi_scope = into_multi_scope(scope, self.version());
		let encoded = range.encode();
		let (mut marker, pw) = self.marker_with_pending_writes();

		marker.mark_range(range.clone());

		let pending: Vec<(TaggedKey, DeltaEntry)> = pw
			.range((range.start.as_ref(), range.end.as_ref()))
			.map(|(_, v)| (v.delta.key().clone(), v.clone()))
			.collect();

		let storage_iter = self.engine.store.range_persistence(ctx, encoded, multi_scope, batch_size);

		Box::new(MergePendingIterator::new(pending, storage_iter, false))
	}

	pub fn range_rev(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		if let Some(counters) = &self.counters {
			counters.range_call();
		}
		let multi_scope = into_multi_scope(scope, self.version());
		let encoded = range.encode();
		let (mut marker, pw) = self.marker_with_pending_writes();

		marker.mark_range(range.clone());

		let pending: Vec<(TaggedKey, DeltaEntry)> = pw
			.range((range.start.as_ref(), range.end.as_ref()))
			.rev()
			.map(|(_, v)| (v.delta.key().clone(), v.clone()))
			.collect();

		let storage_iter = self.engine.store.range_rev(ctx, encoded, multi_scope, batch_size);

		Box::new(MergePendingIterator::new(pending, storage_iter, true))
	}

	pub fn range_rev_untracked(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		if let Some(counters) = &self.counters {
			counters.range_call();
		}
		let multi_scope = into_multi_scope(scope, self.version());
		let encoded = range.encode();
		let (_, pw) = self.marker_with_pending_writes();

		let pending: Vec<(TaggedKey, DeltaEntry)> = pw
			.range((range.start.as_ref(), range.end.as_ref()))
			.rev()
			.map(|(_, v)| (v.delta.key().clone(), v.clone()))
			.collect();

		let storage_iter = self.engine.store.range_rev(ctx, encoded, multi_scope, batch_size);

		Box::new(MergePendingIterator::new(pending, storage_iter, true))
	}

	pub fn range_rev_persistence(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		if let Some(counters) = &self.counters {
			counters.range_call();
		}
		let multi_scope = into_multi_scope(scope, self.version());
		let encoded = range.encode();
		let (mut marker, pw) = self.marker_with_pending_writes();

		marker.mark_range(range.clone());

		let pending: Vec<(TaggedKey, DeltaEntry)> = pw
			.range((range.start.as_ref(), range.end.as_ref()))
			.rev()
			.map(|(_, v)| (v.delta.key().clone(), v.clone()))
			.collect();

		let storage_iter = self.engine.store.range_rev_persistence(ctx, encoded, multi_scope, batch_size);

		Box::new(MergePendingIterator::new(pending, storage_iter, true))
	}
}

pub(crate) struct MergePendingIterator<I, K = EncodedKey> {
	pending_iter: iter::Peekable<vec::IntoIter<(K, DeltaEntry)>>,
	storage_iter: I,
	next_storage: Option<MultiVersionRow<K>>,
	reverse: bool,
}

impl<I, K> MergePendingIterator<I, K>
where
	K: Ord,
	I: Iterator<Item = Result<MultiVersionRow<K>, ValueError>>,
{
	pub(crate) fn new(pending: Vec<(K, DeltaEntry)>, storage_iter: I, reverse: bool) -> Self {
		Self {
			pending_iter: pending.into_iter().peekable(),
			storage_iter,
			next_storage: None,
			reverse,
		}
	}
}

impl<I, K> Iterator for MergePendingIterator<I, K>
where
	K: Ord,
	I: Iterator<Item = Result<MultiVersionRow<K>, ValueError>>,
{
	type Item = Result<MultiVersionRow<K>, ValueError>;

	fn next(&mut self) -> Option<Self::Item> {
		loop {
			if self.next_storage.is_none() {
				self.next_storage = match self.storage_iter.next() {
					Some(Ok(v)) => Some(v),
					Some(Err(e)) => return Some(Err(e)),
					None => None,
				};
			}

			match (self.pending_iter.peek(), &self.next_storage) {
				(Some((pending_key, _)), Some(storage_val)) => {
					let cmp = pending_key.cmp(&storage_val.key);
					let should_yield_pending = if self.reverse {
						matches!(cmp, Ordering::Greater)
					} else {
						matches!(cmp, Ordering::Less)
					};

					if should_yield_pending {
						let (key, value) = self.pending_iter.next().unwrap();
						if let Some(bytes) = value.bytes() {
							return Some(Ok(MultiVersionRow {
								key,
								bytes: bytes.clone(),
								version: value.version,
							}));
						}
					} else if matches!(cmp, Ordering::Equal) {
						let (key, value) = self.pending_iter.next().unwrap();
						self.next_storage = None;
						if let Some(bytes) = value.bytes() {
							return Some(Ok(MultiVersionRow {
								key,
								bytes: bytes.clone(),
								version: value.version,
							}));
						}
					} else {
						return Some(Ok(self.next_storage.take().unwrap()));
					}
				}
				(Some(_), None) => {
					let (key, value) = self.pending_iter.next().unwrap();
					if let Some(bytes) = value.bytes() {
						return Some(Ok(MultiVersionRow {
							key,
							bytes: bytes.clone(),
							version: value.version,
						}));
					}
				}
				(None, Some(_)) => {
					return Some(Ok(self.next_storage.take().unwrap()));
				}
				(None, None) => return None,
			}
		}
	}
}
