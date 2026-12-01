// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(test)]
use std::cell::RefCell;

use crate::tier::range::{RangeDomain, RangeTier, Shard};

#[cfg(test)]
thread_local! {
	static ABSENCE_INTERLOCK: RefCell<Option<Box<dyn Fn()>>> =
		const { RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn arm_absence_interlock(hook: impl Fn() + 'static) {
	ABSENCE_INTERLOCK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

#[cfg(test)]
fn absence_interlock() {
	let hook = ABSENCE_INTERLOCK.with(|slot| slot.borrow_mut().take());
	if let Some(hook) = hook {
		hook();
	}
}

impl<D: RangeDomain> RangeTier<D> {
	pub fn lookup(&self, dimension: D::Dimension, key: &D::Key) -> Option<Option<D::Row>> {
		self.lookup_within(dimension, None, key)
	}

	pub fn lookup_in(
		&self,
		dimension: D::Dimension,
		partition: D::Partition,
		key: &D::Key,
	) -> Option<Option<D::Row>> {
		self.lookup_within(dimension, Some(partition), key)
	}

	fn lookup_within(
		&self,
		dimension: D::Dimension,
		confined: Option<D::Partition>,
		key: &D::Key,
	) -> Option<Option<D::Row>> {
		let partition = confined.unwrap_or_else(|| D::partition(dimension, key));
		if !D::caches_ranges(&partition) {
			return None;
		}
		let index = self.shard_index(&partition);
		if let Some(resident) = self.resolve(index, &partition, key) {
			return Some(resident);
		}

		let before = self.retractions();
		let claimed = self.coverage().read().contains(dimension, key);
		if !claimed {
			self.record_point_miss(index, &partition);
			return None;
		}
		#[cfg(test)]
		absence_interlock();
		if let Some(resident) = self.resolve(index, &partition, key) {
			return Some(resident);
		}
		if !self.retractions_unchanged(before) {
			self.record_point_miss(index, &partition);
			return None;
		}
		self.record_point_hit(index, &partition);
		Some(None)
	}

	pub fn lookup_run(&self, partition: D::Partition, keys: &[D::Key]) -> Vec<Option<Option<D::Row>>> {
		let mut answers = vec![None; keys.len()];
		if keys.is_empty() || !D::caches_ranges(&partition) {
			return answers;
		}
		let index = self.shard_index(&partition);
		let mut pending = Vec::new();
		{
			let mut shard = self.shard(index).lock();
			for (key_index, key) in keys.iter().enumerate() {
				match Self::resolve_locked(&mut shard, &partition, key) {
					Some(resident) => answers[key_index] = Some(resident),
					None => pending.push(key_index),
				}
			}
		}
		if pending.is_empty() {
			return answers;
		}

		let dimension = D::dimension(&partition);
		let before = self.retractions();
		let claimed: Vec<(usize, bool)> = {
			let coverage = self.coverage().read();
			pending.into_iter()
				.map(|key_index| (key_index, coverage.contains(dimension, &keys[key_index])))
				.collect()
		};
		#[cfg(test)]
		absence_interlock();
		let mut shard = self.shard(index).lock();
		for (key_index, claimed) in claimed {
			if !claimed {
				Self::record_point_miss_locked(&mut shard, &partition);
				continue;
			}
			if let Some(resident) = Self::resolve_locked(&mut shard, &partition, &keys[key_index]) {
				answers[key_index] = Some(resident);
				continue;
			}
			if !self.retractions_unchanged(before) {
				Self::record_point_miss_locked(&mut shard, &partition);
				continue;
			}
			Self::record_point_hit_locked(&mut shard, &partition);
			answers[key_index] = Some(None);
		}
		answers
	}

	fn resolve(&self, index: usize, partition: &D::Partition, key: &D::Key) -> Option<Option<D::Row>> {
		Self::resolve_locked(&mut self.shard(index).lock(), partition, key)
	}

	fn resolve_locked(shard: &mut Shard<D>, partition: &D::Partition, key: &D::Key) -> Option<Option<D::Row>> {
		let next = shard.next_tick;
		let bucket = D::metric_bucket(partition);
		let mut answer = None;
		{
			let Shard {
				partitions,
				metrics,
				bucket_metrics,
				..
			} = &mut *shard;
			if let Some(target) = partitions.get_mut(partition)
				&& let Some(entry) = target.entries.get(key)
			{
				answer = Some(entry.value().cloned());
				target.tick = next;
				metrics.point_hits += 1;
				bucket_metrics[bucket].point_hits += 1;
			}
		}
		if answer.is_some() {
			shard.next_tick = next + 1;
		}
		answer
	}

	fn record_point_hit(&self, index: usize, partition: &D::Partition) {
		Self::record_point_hit_locked(&mut self.shard(index).lock(), partition);
	}

	fn record_point_hit_locked(shard: &mut Shard<D>, partition: &D::Partition) {
		let bucket = D::metric_bucket(partition);
		shard.metrics.point_hits += 1;
		shard.metrics.point_absences += 1;
		shard.bucket_metrics[bucket].point_hits += 1;
		shard.bucket_metrics[bucket].point_absences += 1;
	}

	fn record_point_miss(&self, index: usize, partition: &D::Partition) {
		Self::record_point_miss_locked(&mut self.shard(index).lock(), partition);
	}

	fn record_point_miss_locked(shard: &mut Shard<D>, partition: &D::Partition) {
		let bucket = D::metric_bucket(partition);
		shard.metrics.point_misses += 1;
		shard.bucket_metrics[bucket].point_misses += 1;
	}
}

#[cfg(test)]
mod tests;
