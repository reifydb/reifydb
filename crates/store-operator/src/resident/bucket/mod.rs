// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod bytes;
mod encoded;
mod flush;
mod range;
pub mod write;

use std::{any::Any, collections::HashMap, ops::Bound};

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::{
		state::{GroupStateKey, KeyspaceId, group::GroupId},
		traits::Keyspace,
	},
};
use reifydb_value::byte_size::ByteSize;
use smallvec::SmallVec;

use crate::{
	bound::KeyspaceIds,
	resident::bucket::write::{StandardBucket, WriteEntry},
	types::Scan,
};

pub type GroupIds = SmallVec<[GroupId; 4]>;

pub trait FrozenRows: Send + Sync {
	fn for_each(&self, visit: &mut dyn FnMut(GroupId, &[u8], &Option<EncodedPodRow>));
}

pub trait Bucket: Any + Send + Sync {
	fn footprint(&self) -> ByteSize;

	fn len(&self) -> usize;

	fn tombstone_len(&self) -> usize;

	fn dirty_len(&self) -> usize;

	fn dirty_footprint(&self) -> ByteSize;

	fn totals(&self) -> BucketTotals {
		BucketTotals {
			footprint: self.footprint(),
			entries: self.len(),
			tombstones: self.tombstone_len(),
			dirty: self.dirty_len(),
			dirty_footprint: self.dirty_footprint(),
		}
	}

	fn freeze(&mut self) -> Option<(Box<dyn FrozenRows>, usize, ByteSize)>;

	fn forget_group(&mut self, group: GroupId) -> (usize, usize, ByteSize);

	#[cfg(test)]
	fn flushing_len(&self) -> usize;

	fn evict_clean(&mut self, bytes: &mut ByteSize, tombstones: &mut usize) -> (usize, ByteSize);

	fn take_evicted(&mut self) -> Vec<WriteEntry> {
		Vec::new()
	}

	fn settle_flushing(&mut self);

	fn is_empty(&self) -> bool {
		self.len() == 0
	}

	fn for_each(&self, visit: &mut dyn FnMut(GroupId, &[u8], &WriteEntry));

	fn groups_in_range(&self, lower: &Bound<GroupId>, upper: &Bound<GroupId>) -> GroupIds;

	fn encoded_range_in(
		&self,
		group: GroupId,
		start: &Bound<Vec<u8>>,
		end: &Bound<Vec<u8>>,
		scan: Scan,
		limit: usize,
		tombstones: bool,
	) -> Vec<(GroupStateKey, WriteEntry)>;

	fn as_any(&self) -> &dyn Any;

	fn as_any_mut(&mut self) -> &mut dyn Any;
}

#[derive(Default)]
pub struct BucketMap {
	buckets: HashMap<(OperatorId, KeyspaceId), Box<dyn Bucket>>,
	evicted: Vec<WriteEntry>,
	totals: BucketTotals,
}

impl BucketMap {
	pub fn bucket<K: Keyspace>(&mut self, operator: OperatorId) -> &mut StandardBucket<K> {
		self.buckets
			.entry((operator, K::ID))
			.or_insert_with(|| Box::new(StandardBucket::<K>::new(operator)))
			.as_any_mut()
			.downcast_mut()
			.expect("a keyspace id must map to exactly one key type")
	}

	pub fn buckets(&self) -> impl Iterator<Item = (&(OperatorId, KeyspaceId), &dyn Bucket)> {
		self.buckets.iter().map(|(address, bucket)| (address, bucket.as_ref()))
	}

	pub fn keyspaces_of(&self, operator: OperatorId) -> KeyspaceIds {
		let mut ids: KeyspaceIds =
			self.buckets.keys().filter(|(id, _)| *id == operator).map(|(_, keyspace)| *keyspace).collect();
		ids.sort_by_key(|keyspace| keyspace.0);
		ids
	}

	pub fn entry_count(&self) -> usize {
		self.totals.entries
	}

	pub fn tombstone_count(&self) -> usize {
		self.totals.tombstones
	}

	pub fn footprint(&self) -> ByteSize {
		self.totals.footprint
	}

	pub fn totals(&self) -> BucketTotals {
		self.totals
	}

	#[cfg(any(test, reifydb_assertions))]
	pub fn walked_totals(&self) -> BucketTotals {
		let mut walked = BucketTotals::default();
		for bucket in self.buckets.values() {
			walked.shift(BucketTotals::default(), bucket.totals());
		}
		walked
	}
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct BucketTotals {
	pub footprint: ByteSize,
	pub entries: usize,
	pub tombstones: usize,
	pub dirty: usize,
	pub dirty_footprint: ByteSize,
}

impl BucketTotals {
	pub fn shift(&mut self, before: Self, after: Self) {
		self.footprint = self.footprint.saturating_add(after.footprint).saturating_sub(before.footprint);
		self.entries = self.entries + after.entries - before.entries;
		self.tombstones = self.tombstones + after.tombstones - before.tombstones;
		self.dirty = self.dirty + after.dirty - before.dirty;
		self.dirty_footprint = self
			.dirty_footprint
			.saturating_add(after.dirty_footprint)
			.saturating_sub(before.dirty_footprint);
	}
}

#[cfg(test)]
mod tests;
