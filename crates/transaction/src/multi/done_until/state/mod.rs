// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::sync::{
	Arc,
	atomic::{AtomicU64, Ordering},
	waiter::WaiterHandle,
};
use reifydb_value::reifydb_assertions;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use super::{MAX_WAITERS, OLD_VERSION_THRESHOLD};

type WaiterList = SmallVec<[Arc<WaiterHandle>; 1]>;

const MAX_ORPHANED: usize = 10000;

const ORPHAN_CLEANUP_THRESHOLD: u64 = 1000;

const INITIAL_SLOTS: usize = 1024;

#[repr(align(64))]
pub struct DoneUntilShared {
	pub done_until: AtomicU64,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AdvanceBudget {
	Unlimited,
	Capped(usize),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AdvanceOutcome {
	Complete,
	MoreWork,
}

#[derive(Clone, Copy, Default)]
struct Slot {
	refcount: i32,
	begun: bool,
}

impl Slot {
	fn vacant(&self) -> bool {
		!self.begun && self.refcount == 0
	}
}

pub struct DoneUntilState {
	ring: Box<[Slot]>,
	tail: u64,
	head: u64,
	orphaned_done: FxHashSet<u64>,
	waiters: FxHashMap<u64, WaiterList>,
	last_swept: u64,
}

impl Default for DoneUntilState {
	fn default() -> Self {
		Self {
			ring: vec![Slot::default(); INITIAL_SLOTS].into_boxed_slice(),
			tail: 1,
			head: 0,
			orphaned_done: FxHashSet::default(),
			waiters: FxHashMap::default(),
			last_swept: 0,
		}
	}
}

impl DoneUntilState {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn process_begin(
		&mut self,
		version: u64,
		done_until: &AtomicU64,
		out: &mut Vec<Arc<WaiterHandle>>,
		budget: AdvanceBudget,
	) -> AdvanceOutcome {
		if budget == AdvanceBudget::Unlimited {
			self.cleanup_if_needed(done_until, out);
		}

		let cancelled = !self.orphaned_done.is_empty() && self.orphaned_done.remove(&version);

		self.admit(version);
		let slot = self.slot(version);
		if cancelled {
			slot.refcount = 0;
		} else {
			slot.refcount += 1;
		}
		slot.begun = true;

		self.advance_with_deferred_cleanup(done_until, out, budget)
	}

	pub fn process_done(
		&mut self,
		version: u64,
		done_until: &AtomicU64,
		out: &mut Vec<Arc<WaiterHandle>>,
		budget: AdvanceBudget,
	) -> AdvanceOutcome {
		if budget == AdvanceBudget::Unlimited {
			self.cleanup_if_needed(done_until, out);
		}

		if !self.is_begun(version) {
			self.orphaned_done.insert(version);
			return AdvanceOutcome::Complete;
		}

		self.slot(version).refcount -= 1;

		self.advance_with_deferred_cleanup(done_until, out, budget)
	}

	pub fn advance_chunk(
		&mut self,
		done_until: &AtomicU64,
		out: &mut Vec<Arc<WaiterHandle>>,
		chunk: usize,
	) -> AdvanceOutcome {
		self.cleanup_if_needed(done_until, out);
		self.try_advance(done_until, out, AdvanceBudget::Capped(chunk))
	}

	pub fn drain_remaining(&mut self, done_until: &AtomicU64, out: &mut Vec<Arc<WaiterHandle>>) {
		self.cleanup_if_needed(done_until, out);
		self.try_advance(done_until, out, AdvanceBudget::Unlimited);
	}

	fn advance_with_deferred_cleanup(
		&mut self,
		done_until: &AtomicU64,
		out: &mut Vec<Arc<WaiterHandle>>,
		budget: AdvanceBudget,
	) -> AdvanceOutcome {
		let outcome = self.try_advance(done_until, out, budget);
		if matches!(budget, AdvanceBudget::Capped(_)) && self.needs_cleanup() {
			return AdvanceOutcome::MoreWork;
		}
		outcome
	}

	fn needs_cleanup(&self) -> bool {
		self.waiters.len() > MAX_WAITERS || self.orphaned_done.len() > MAX_ORPHANED
	}

	pub fn register_waiter(
		&mut self,
		version: u64,
		waiter: Arc<WaiterHandle>,
		done_until: &AtomicU64,
		out: &mut Vec<Arc<WaiterHandle>>,
	) {
		let current = done_until.load(Ordering::SeqCst);
		if current >= version || version < current.saturating_sub(OLD_VERSION_THRESHOLD) {
			out.push(waiter);
		} else {
			self.waiters.entry(version).or_default().push(waiter);
		}
	}

	fn empty(&self) -> bool {
		self.head < self.tail
	}

	#[cfg(reifydb_assertions)]
	pub(crate) fn min_live_in_flight(&self) -> Option<u64> {
		if self.empty() {
			return None;
		}
		(self.tail..=self.head).find(|&version| {
			let slot = self.ring[(version & self.mask()) as usize];
			slot.begun && slot.refcount > 0
		})
	}

	fn mask(&self) -> u64 {
		(self.ring.len() - 1) as u64
	}

	fn slot(&mut self, version: u64) -> &mut Slot {
		let index = (version & self.mask()) as usize;
		&mut self.ring[index]
	}

	fn is_begun(&self, version: u64) -> bool {
		!self.empty()
			&& version >= self.tail
			&& version <= self.head
			&& self.ring[(version & self.mask()) as usize].begun
	}

	fn admit(&mut self, version: u64) {
		if self.empty() {
			self.tail = version;
			self.head = version;
			return;
		}

		if version >= self.tail && version <= self.head {
			return;
		}

		let tail = self.tail.min(version);
		let head = self.head.max(version);
		if head - tail >= self.ring.len() as u64 {
			self.grow(head - tail + 1);
		}
		self.tail = tail;
		self.head = head;

		reifydb_assertions! {
			assert!(
				self.head - self.tail < self.ring.len() as u64,
				"the done-until ring window {}..={} exceeds its {} slots; two distinct versions \
				 would alias onto one slot and merge their refcounts, letting the done-until mark pass \
				 a version that still has a live holder",
				self.tail,
				self.head,
				self.ring.len()
			);
		}
	}

	fn grow(&mut self, span: u64) {
		let mut slots = self.ring.len();
		while (slots as u64) < span {
			slots = slots.checked_mul(2).expect("done-until ring capacity overflowed usize");
		}

		let old_mask = self.mask();
		let new_mask = (slots - 1) as u64;
		let mut grown = vec![Slot::default(); slots].into_boxed_slice();
		for version in self.tail..=self.head {
			let slot = self.ring[(version & old_mask) as usize];
			if !slot.vacant() {
				grown[(version & new_mask) as usize] = slot;
			}
		}
		self.ring = grown;
	}

	fn try_advance(
		&mut self,
		done_until: &AtomicU64,
		out: &mut Vec<Arc<WaiterHandle>>,
		budget: AdvanceBudget,
	) -> AdvanceOutcome {
		let old_done_until = done_until.load(Ordering::SeqCst);
		let mut until = old_done_until;
		let mut visits: usize = 0;
		let mut capped_out = false;

		while !self.empty() {
			if let AdvanceBudget::Capped(cap) = budget
				&& visits >= cap
			{
				capped_out = true;
				break;
			}

			let version = self.tail;
			let index = (version & self.mask()) as usize;
			let slot = self.ring[index];

			if slot.begun && slot.refcount > 0 {
				break;
			}

			reifydb_assertions! {
				assert_eq!(
					slot.refcount,
					0,
					"version {version} is being consumed by done until with a negative refcount, \
					 meaning mark_finished ran more often than register_in_flight for it; the \
					 done-until mark may have advanced past a version that a later register believed \
					 was still protected"
				);
			}

			self.ring[index] = Slot::default();
			self.tail += 1;
			visits += 1;
			if slot.begun {
				until = version;
			}
		}

		if self.empty() && self.ring.len() > INITIAL_SLOTS {
			self.ring = vec![Slot::default(); INITIAL_SLOTS].into_boxed_slice();
		}

		if until > old_done_until {
			done_until.fetch_max(until, Ordering::SeqCst);

			reifydb_assertions! {
				assert!(
					done_until.load(Ordering::SeqCst) >= old_done_until,
					"done_until moved backwards across try_advance; the GC cutoff regressing \
					 re-exposes evicted history to readers that already observed the higher done-until mark"
				);
			}

			self.notify_waiters(old_done_until, until, out);
		} else {
			let current = done_until.load(Ordering::SeqCst);
			if current != self.last_swept && !self.waiters.is_empty() {
				self.last_swept = current;
				self.waiters.retain(|&idx, waiters_list| {
					if idx <= current {
						out.extend(waiters_list.drain(..));
						false
					} else {
						true
					}
				});
			}
		}

		if capped_out {
			AdvanceOutcome::MoreWork
		} else {
			AdvanceOutcome::Complete
		}
	}

	fn notify_waiters(&mut self, from: u64, to: u64, out: &mut Vec<Arc<WaiterHandle>>) {
		if self.waiters.is_empty() {
			return;
		}

		if (self.waiters.len() as u64) < to - from {
			self.waiters.retain(|&idx, waiters_list| {
				if idx > from && idx <= to {
					out.extend(waiters_list.drain(..));
					false
				} else {
					true
				}
			});
			return;
		}

		(from + 1..=to).for_each(|idx| {
			if let Some(mut waiters_list) = self.waiters.remove(&idx) {
				out.extend(waiters_list.drain(..));
			}
		});
	}

	fn cleanup_if_needed(&mut self, done_until: &AtomicU64, out: &mut Vec<Arc<WaiterHandle>>) {
		if self.waiters.len() > MAX_WAITERS {
			let current = done_until.load(Ordering::SeqCst);
			let cutoff = current.saturating_sub(OLD_VERSION_THRESHOLD);
			self.waiters.retain(|&k, waiters_list| {
				if k <= cutoff {
					out.extend(waiters_list.drain(..));
					false
				} else {
					true
				}
			});
		}

		if self.orphaned_done.len() > MAX_ORPHANED {
			let current = done_until.load(Ordering::SeqCst);
			let cutoff = current.saturating_sub(ORPHAN_CLEANUP_THRESHOLD);
			self.orphaned_done.retain(|&v| v > cutoff);
		}
	}

	#[cfg(test)]
	fn refcount(&self, version: u64) -> i32 {
		self.ring[(version & self.mask()) as usize].refcount
	}

	#[cfg(test)]
	fn live_range(&self) -> Option<(u64, u64)> {
		if self.empty() {
			None
		} else {
			Some((self.tail, self.head))
		}
	}
}

#[cfg(test)]
mod tests;
