// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::due::{ForgetAtFlush, ForgetPassQueue, ForgetPassQueueKey},
			state::{KeyspaceId, group::GroupId},
			traits::Keyspace,
		},
		typed::direction::Desc,
	},
};
use reifydb_value::byte_size::ByteSize;
use tracing::instrument;

use crate::resident::bucket::{Bucket, BucketMap, FrozenRows, StandardBucket, write::WriteEntry};

impl BucketMap {
	pub fn dirty_count(&self) -> usize {
		self.totals.dirty
	}

	pub fn settle_flushing(&mut self) {
		for bucket in self.buckets.values_mut() {
			let before = bucket.totals();
			bucket.settle_flushing();
			self.totals.shift(before, bucket.totals());
		}
	}

	pub fn evict_clean(&mut self, bytes: &mut ByteSize, tombstones: &mut usize) -> (usize, ByteSize) {
		let mut evicted = 0usize;
		let mut freed = ByteSize::ZERO;
		for bucket in self.buckets.values_mut() {
			if bytes.as_bytes() == 0 && *tombstones == 0 {
				break;
			}
			let before = bucket.totals();
			let (count, released) = bucket.evict_clean(bytes, tombstones);
			self.totals.shift(before, bucket.totals());
			self.evicted.append(&mut bucket.take_evicted());
			evicted += count;
			freed = freed.saturating_add(released);
		}
		self.buckets.retain(|_, bucket| !bucket.is_empty());
		(evicted, freed)
	}

	pub fn take_evicted(&mut self) -> Vec<WriteEntry> {
		mem::take(&mut self.evicted)
	}

	pub fn forget_groups(&mut self, operator: OperatorId, groups: &[GroupId]) -> (usize, usize, ByteSize) {
		let (mut entries, mut tombstones, mut freed) = (0usize, 0usize, ByteSize::ZERO);
		for bucket in self.buckets.values_mut() {
			let before = bucket.totals();
			for group in groups {
				let (e, t, f) = bucket.forget_group(*group);
				entries += e;
				tombstones += t;
				freed = freed.saturating_add(f);
			}
			self.totals.shift(before, bucket.totals());
		}
		if let Some(queue) = self.buckets.get_mut(&(operator, ForgetPassQueue::ID)) {
			let queue = queue
				.as_any_mut()
				.downcast_mut::<StandardBucket<ForgetPassQueue>>()
				.expect("a keyspace id must map to exactly one key type");
			let before = queue.totals();
			for group in groups {
				let (e, f) = queue.forget_clean_row(
					GroupId::ROOT,
					&ForgetPassQueueKey {
						group: Desc(*group),
					},
				);
				entries += e;
				freed = freed.saturating_add(f);
			}
			self.totals.shift(before, queue.totals());
		}
		if let Some(spent) = self.buckets.get_mut(&(operator, ForgetAtFlush::ID)) {
			let spent = spent
				.as_any_mut()
				.downcast_mut::<StandardBucket<ForgetAtFlush>>()
				.expect("a keyspace id must map to exactly one key type");
			let before = spent.totals();
			let (e, f) = spent.forget_clean_rows();
			entries += e;
			freed = freed.saturating_add(f);
			self.totals.shift(before, spent.totals());
		}
		self.buckets.retain(|_, bucket| !bucket.is_empty());
		(entries, tombstones, freed)
	}

	#[instrument(name = "store::operator::bucket::freeze", level = "trace", skip_all)]
	pub fn freeze(&mut self) -> Frozen {
		let mut frozen = Frozen::default();
		for ((_, keyspace), bucket) in self.buckets.iter_mut() {
			let before = bucket.totals();
			if let Some((rows, count, bytes)) = bucket.freeze() {
				self.totals.shift(before, bucket.totals());
				frozen.rows.push((*keyspace, rows));
				frozen.count += count;
				frozen.bytes = frozen.bytes.saturating_add(bytes);
			}
		}
		frozen
	}
}

#[derive(Default)]
pub struct Frozen {
	pub rows: Vec<(KeyspaceId, Box<dyn FrozenRows>)>,
	pub count: usize,
	pub bytes: ByteSize,
}

#[cfg(test)]
mod tests;
