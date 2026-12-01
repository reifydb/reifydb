// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(test)]
use std::cell::RefCell;
use std::{collections::BTreeMap, slice};

use reifydb_core::{key::typed::Edge, util::budget::MemoryBudget};
use reifydb_value::byte_size::ByteSize;

use crate::{
	coverage::entry::Entry,
	tier::range::{
		Partition, PinnedCount, RangeDomain, RangeTier, Shard, account, entry_footprint, head::in_head_band,
		partition_overhead,
	},
};

pub(super) const MARKER_SWEEP_LIMIT: usize = 1024;

#[cfg(test)]
thread_local! {
	static WRITE_INTERLOCK: RefCell<Option<Box<dyn Fn()>>> = const { RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn arm_write_interlock(hook: impl Fn() + 'static) {
	WRITE_INTERLOCK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

#[cfg(test)]
fn write_interlock() {
	let hook = WRITE_INTERLOCK.with(|slot| slot.borrow_mut().take());
	if let Some(hook) = hook {
		hook();
	}
}

impl<D: RangeDomain> RangeTier<D> {
	pub fn insert(&self, dimension: D::Dimension, key: D::Key, row: D::Row) {
		self.insert_within(dimension, None, key, row)
	}

	pub fn insert_in(&self, dimension: D::Dimension, partition: D::Partition, key: D::Key, row: D::Row) {
		self.insert_within(dimension, Some(partition), key, row)
	}

	fn insert_within(&self, dimension: D::Dimension, confined: Option<D::Partition>, key: D::Key, row: D::Row) {
		self.lower_head(dimension, &key);
		let Some(partition) = self.cacheable(dimension, confined, &key) else {
			return;
		};
		let index = self.shard_index(&partition);
		let token = self.retractions();
		if !self.place(index, &partition, key.clone(), Entry::row(row)) {
			return;
		}
		#[cfg(test)]
		write_interlock();
		self.claim_island(dimension, &key, token);
		self.evict_to_capacity(index);
	}

	pub fn retract(&self, dimension: D::Dimension, key: &D::Key) {
		if let Some(partition) = self.cacheable(dimension, None, key) {
			self.retract_run(partition, slice::from_ref(key));
		}
	}

	pub fn retract_run(&self, partition: D::Partition, keys: &[D::Key]) {
		if keys.is_empty() || !D::caches_ranges(&partition) {
			return;
		}
		let index = self.shard_index(&partition);
		if self.place_absences(index, &partition, keys) {
			self.evict_to_capacity(index);
		}
	}

	pub fn overwrite_run(&self, partition: D::Partition, rows: Vec<(D::Key, D::Row)>) {
		if rows.is_empty() {
			return;
		}
		let dimension = D::dimension(&partition);
		for (key, _) in &rows {
			self.lower_head(dimension, key);
		}
		if !D::caches_ranges(&partition) {
			return;
		}
		let index = self.shard_index(&partition);
		let placed = {
			let mut shard = self.shard(index).lock();
			let mut placed = false;
			for (key, row) in rows {
				placed |= self.place_locked(&mut shard, &partition, key, Entry::row(row));
			}
			placed
		};
		if placed {
			self.evict_to_capacity(index);
		}
	}

	pub fn insert_run(&self, partition: D::Partition, rows: Vec<(D::Key, D::Row)>) {
		if rows.is_empty() {
			return;
		}
		let dimension = D::dimension(&partition);
		for (key, _) in &rows {
			self.lower_head(dimension, key);
		}
		if !D::caches_ranges(&partition) {
			return;
		}
		let index = self.shard_index(&partition);
		let mut claims: Vec<(D::Key, u64)> = Vec::with_capacity(rows.len());
		{
			let mut shard = self.shard(index).lock();
			for (key, row) in rows {
				let token = self.retractions();
				if self.place_locked(&mut shard, &partition, key.clone(), Entry::row(row)) {
					claims.push((key, token));
				}
			}
		}
		if claims.is_empty() {
			return;
		}
		#[cfg(test)]
		write_interlock();
		for (key, token) in &claims {
			self.claim_island(dimension, key, *token);
		}
		self.evict_to_capacity(index);
	}

	pub fn mark_deleted_run(&self, partition: D::Partition, keys: &[D::Key]) {
		if keys.is_empty() || !D::caches_ranges(&partition) {
			return;
		}
		let dimension = D::dimension(&partition);
		let index = self.shard_index(&partition);
		let claimed: Vec<bool> = {
			let coverage = self.coverage().read();
			keys.iter().map(|key| coverage.contains(dimension, key)).collect()
		};
		let placed = {
			let mut shard = self.shard(index).lock();
			if !shard.partitions.get(&partition).is_some_and(|target| target.covered) {
				return;
			}
			let mut placed = false;
			for (key, _) in keys.iter().zip(&claimed).filter(|(_, claimed)| **claimed) {
				placed |= self.place_locked(&mut shard, &partition, key.clone(), Entry::deleted());
			}
			placed
		};
		let unclaimed: Vec<&D::Key> =
			keys.iter().zip(&claimed).filter(|(_, claimed)| !**claimed).map(|(key, _)| key).collect();
		if !unclaimed.is_empty() {
			self.withdraw_run(dimension, &unclaimed);
			#[cfg(test)]
			write_interlock();
			let mut shard = self.shard(index).lock();
			for key in unclaimed {
				Self::discard_locked(&mut shard, &partition, key);
			}
		}
		if placed {
			self.evict_to_capacity(index);
		}
	}

	fn place_absences(&self, index: usize, partition: &D::Partition, keys: &[D::Key]) -> bool {
		let mut shard = self.shard(index).lock();
		let first = match shard.partitions.get(partition).map(|target| target.covered) {
			_ if D::admits_unproven_writes() => Some(0),
			Some(covered) => covered.then_some(0),
			None => keys.iter().position(|key| self.claims(partition, key)),
		};
		let next = shard.next_tick;
		let writes = shard.writes;
		let Some(first) = first else {
			let Shard {
				partitions,
				budget,
				..
			} = &mut *shard;
			if let Some(target) = partitions.get_mut(partition) {
				for key in keys {
					if let Some(previous) = target.entries.remove(key) {
						target.pinned.remove(&previous);
						account(&mut target.bytes, budget, entry_footprint(key, &previous), 0);
					}
				}
			}
			return false;
		};
		let placed = (keys.len() - first) as u64;
		{
			let Shard {
				partitions,
				budget,
				..
			} = &mut *shard;
			let fresh = !partitions.contains_key(partition);
			let target = partitions.entry(*partition).or_insert_with(|| Partition {
				entries: BTreeMap::new(),
				pinned: PinnedCount::new(),
				bytes: partition_overhead::<D>(),
				tick: next,
				created: next,
				materializes: 0,
				last_write: 0,
				covered: true,
				unswept: 0,
			});
			if fresh {
				budget.charge(ByteSize::from_bytes(partition_overhead::<D>() as u64));
			}
			let mut run: Vec<&D::Key> = keys[first..].iter().collect();
			run.sort();
			run.dedup();
			let mut markers = Vec::new();
			for key in run {
				let marker = Entry::absent();
				let new = entry_footprint(key, &marker);
				match target.entries.get_mut(key) {
					Some(previous) => {
						if !matches!(previous, Entry::Absent) {
							target.unswept += 1;
						}
						let old = entry_footprint(key, previous);
						target.pinned.replace(previous, &marker);
						account(&mut target.bytes, budget, old, new);
						*previous = marker;
					}
					None => {
						target.unswept += 1;
						target.pinned.insert(&marker);
						account(&mut target.bytes, budget, 0, new);
						markers.push((key.clone(), marker));
					}
				}
			}
			target.entries.extend(markers);
			target.tick = next + placed - 1;
			target.last_write = writes + placed;
			if target.unswept >= MARKER_SWEEP_LIMIT && self.sweep_markers(partition, target, budget) {
				self.record_retraction();
			}
		}
		shard.next_tick = next + placed;
		shard.writes = writes + placed;
		true
	}

	fn sweep_markers(
		&self,
		partition: &D::Partition,
		target: &mut Partition<D::Key, D::Row>,
		budget: &MemoryBudget,
	) -> bool {
		target.unswept = 0;
		let dimension = D::dimension(partition);
		let coverage = self.coverage().read();
		let Partition {
			entries,
			pinned,
			bytes,
			..
		} = target;
		let before = entries.len();
		entries.retain(|key, entry| {
			if !matches!(entry, Entry::Absent) || !coverage.contains(dimension, key) {
				return true;
			}
			pinned.remove(entry);
			account(bytes, budget, entry_footprint(key, entry), 0);
			false
		});
		entries.len() < before
	}

	pub fn invalidate(&self, dimension: D::Dimension, key: &D::Key) {
		self.invalidate_within(dimension, None, key)
	}

	fn invalidate_within(&self, dimension: D::Dimension, confined: Option<D::Partition>, key: &D::Key) {
		let Some(partition) = self.cacheable(dimension, confined, key) else {
			return;
		};
		let index = self.shard_index(&partition);
		self.withdraw(dimension, key);
		#[cfg(test)]
		write_interlock();
		self.discard(index, &partition, key);
		self.withdraw(dimension, key);
	}

	pub fn release_partition(&self, dimension: D::Dimension, partition: D::Partition) {
		let index = self.shard_index(&partition);
		let claimed = {
			let coverage = self.coverage().read();
			coverage.set(dimension).is_some() || coverage.head(dimension).is_some()
		};
		if !claimed && !self.shard(index).lock().partitions.contains_key(&partition) {
			return;
		}
		{
			let mut coverage = self.coverage().write();
			coverage.remove(dimension);
			self.record_retraction();
		}
		let mut shard = self.shard(index).lock();
		let Shard {
			partitions,
			budget,
			..
		} = &mut *shard;
		if let Some(target) = partitions.remove(&partition) {
			budget.release(ByteSize::from_bytes(target.bytes as u64));
		}
	}

	pub fn invalidate_dimensions_where(&self, victim: impl Fn(&D::Dimension) -> bool) {
		{
			let mut coverage = self.coverage().write();
			coverage.retain(|candidate| !victim(candidate));
			self.record_retraction();
		}
		for shard in self.all_shards() {
			let mut shard = shard.lock();
			let Shard {
				partitions,
				budget,
				..
			} = &mut *shard;
			let victims: Vec<D::Partition> =
				partitions.keys().filter(|id| victim(&D::dimension(id))).copied().collect();
			for target in victims {
				if let Some(target) = partitions.remove(&target) {
					budget.release(ByteSize::from_bytes(target.bytes as u64));
				}
			}
		}
	}

	fn cacheable(
		&self,
		dimension: D::Dimension,
		confined: Option<D::Partition>,
		key: &D::Key,
	) -> Option<D::Partition> {
		Some(confined.unwrap_or_else(|| D::partition(dimension, key))).filter(D::caches_ranges)
	}

	fn place(&self, index: usize, partition: &D::Partition, key: D::Key, entry: Entry<D::Row>) -> bool {
		let mut shard = self.shard(index).lock();
		self.place_locked(&mut shard, partition, key, entry)
	}

	fn place_locked(
		&self,
		shard: &mut Shard<D>,
		partition: &D::Partition,
		key: D::Key,
		entry: Entry<D::Row>,
	) -> bool {
		let resident = shard.partitions.get(partition).map(|target| target.covered);
		let admit = D::admits_unproven_writes()
			|| match resident {
				Some(covered) => covered,
				None => self.claims(partition, &key),
			};
		if !admit {
			return false;
		}

		if let Some(target) = shard.partitions.get(partition)
			&& let Some(resident) = target.entries.get(&key)
			&& !supersedes::<D>(resident, &entry)
		{
			return false;
		}
		let next = shard.next_tick;
		let stamp = shard.writes + 1;
		{
			let Shard {
				partitions,
				budget,
				..
			} = &mut *shard;
			let fresh = !partitions.contains_key(partition);
			let target = partitions.entry(*partition).or_insert_with(|| Partition {
				entries: BTreeMap::new(),
				pinned: PinnedCount::new(),
				bytes: partition_overhead::<D>(),
				tick: next,
				created: next,
				materializes: 0,
				last_write: 0,
				covered: true,
				unswept: 0,
			});
			if fresh {
				budget.charge(ByteSize::from_bytes(partition_overhead::<D>() as u64));
			}
			let new = entry_footprint(&key, &entry);
			let old = match target.entries.get(&key) {
				Some(previous) => {
					let old = entry_footprint(&key, previous);
					target.pinned.replace(previous, &entry);
					old
				}
				None => {
					target.pinned.insert(&entry);
					0
				}
			};
			target.entries.insert(key, entry);
			account(&mut target.bytes, budget, old, new);
			target.tick = next;
			target.last_write = stamp;
		}
		shard.next_tick = next + 1;
		shard.writes = stamp;
		true
	}

	fn claims(&self, partition: &D::Partition, key: &D::Key) -> bool {
		self.coverage().read().contains(D::dimension(partition), key)
	}

	fn discard(&self, index: usize, partition: &D::Partition, key: &D::Key) {
		let mut shard = self.shard(index).lock();
		Self::discard_locked(&mut shard, partition, key);
	}

	fn discard_locked(shard: &mut Shard<D>, partition: &D::Partition, key: &D::Key) {
		let Shard {
			partitions,
			budget,
			..
		} = shard;
		let Some(target) = partitions.get_mut(partition) else {
			return;
		};
		let Some(previous) = target.entries.remove(key) else {
			return;
		};
		target.pinned.remove(&previous);
		account(&mut target.bytes, budget, entry_footprint(key, &previous), 0);
	}

	pub(super) fn withdraw(&self, dimension: D::Dimension, key: &D::Key) {
		let mut coverage = self.coverage().write();
		coverage.shrink_range(dimension, &Edge::Key(key.clone()), &D::just_past(key));
		if in_head_band::<D>(dimension, key) {
			if coverage.head(dimension).is_some_and(|current| current.covers(key)) {
				coverage.set_head(dimension, Edge::Key(key.clone()));
			}
			self.record_head_change();
		}
		self.record_retraction();
	}

	fn withdraw_run(&self, dimension: D::Dimension, keys: &[&D::Key]) {
		let mut coverage = self.coverage().write();
		for key in keys {
			coverage.shrink_range(dimension, &Edge::Key((*key).clone()), &D::just_past(key));
			if in_head_band::<D>(dimension, key) {
				if coverage.head(dimension).is_some_and(|current| current.covers(key)) {
					coverage.set_head(dimension, Edge::Key((*key).clone()));
				}
				self.record_head_change();
			}
			self.record_retraction();
		}
	}

	fn claim_island(&self, dimension: D::Dimension, key: &D::Key, token: u64) {
		if self.coverage().read().contains(dimension, key) {
			return;
		}
		let mut coverage = self.coverage().write();
		if !self.retractions_unchanged(token) {
			return;
		}
		coverage.extend(dimension, Edge::Key(key.clone()), D::just_past(key));
		self.enforce_coverage_limits(&mut coverage, dimension);
	}
}

fn supersedes<D: RangeDomain>(resident: &Entry<D::Row>, incoming: &Entry<D::Row>) -> bool {
	match (resident, incoming) {
		(Entry::Row(resident), Entry::Row(incoming)) => D::supersedes(resident, incoming),
		_ => true,
	}
}

#[cfg(test)]
mod tests;
