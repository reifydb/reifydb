// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod commits;
pub mod store_capacity;

use std::{
	collections::{HashMap, VecDeque},
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use commits::Commits;
use dashmap::{DashMap, DashSet};
use reifydb_model::interface::catalog::{
	ephemeral_subscription::EphemeralSubscriptionStats, id::ephemeral_subscription::EphemeralSubscriptionId,
};
use reifydb_runtime::sync::{
	mutex::{Mutex, MutexGuard},
	rwlock::{RwLock, RwLockReadGuard},
};
use reifydb_transaction_api::staged::StagedCommit;
use reifydb_value::{error::Diagnostic, reifydb_assertions};
use store_capacity::StoreCapacity;
use tokio::sync::Notify;
use tracing::instrument;

struct EphemeralSubscriptionBuffer {
	queue: VecDeque<StagedCommit>,
	capacity: usize,
	overrun: Option<u16>,
	failed: Option<Diagnostic>,
}

fn saturating_u16(value: usize) -> u16 {
	value.min(u16::MAX as usize) as u16
}

pub struct EphemeralSubscriptionStore {
	inner: DashMap<EphemeralSubscriptionId, EphemeralSubscriptionBuffer>,
	next_id: AtomicU64,
	capacity_default: StoreCapacity,

	coord: RwLock<()>,
	wakers: Mutex<Vec<Arc<Notify>>>,
	registration: Mutex<()>,

	hydrating: DashSet<EphemeralSubscriptionId>,
}

pub struct HydrationGuard<'a> {
	store: &'a EphemeralSubscriptionStore,
	id: EphemeralSubscriptionId,
}

impl<'a> HydrationGuard<'a> {
	pub fn new(store: &'a EphemeralSubscriptionStore, id: EphemeralSubscriptionId) -> Self {
		store.begin_hydration(id);
		Self {
			store,
			id,
		}
	}
}

impl Drop for HydrationGuard<'_> {
	fn drop(&mut self) {
		self.store.end_hydration(&self.id);
	}
}

impl EphemeralSubscriptionStore {
	pub fn new(capacity_default: StoreCapacity) -> Self {
		Self {
			inner: DashMap::new(),
			next_id: AtomicU64::new(1),
			capacity_default,
			coord: RwLock::new(()),
			wakers: Mutex::new(Vec::new()),
			registration: Mutex::new(()),
			hydrating: DashSet::new(),
		}
	}

	pub fn hold_registrations(&self) -> MutexGuard<'_, ()> {
		self.registration.lock()
	}

	pub fn begin_hydration(&self, id: EphemeralSubscriptionId) {
		self.hydrating.insert(id);
	}

	pub fn end_hydration(&self, id: &EphemeralSubscriptionId) {
		self.hydrating.remove(id);
	}

	pub fn is_hydrating(&self, id: &EphemeralSubscriptionId) -> bool {
		self.hydrating.contains(id)
	}

	pub fn register_waker(&self, waker: Arc<Notify>) {
		self.wakers.lock().push(waker);
	}

	pub fn next_id(&self) -> EphemeralSubscriptionId {
		let raw = self.next_id.fetch_add(1, Ordering::Relaxed);
		reifydb_assertions! {
			assert_ne!(raw, 0,"the subscription id counter wrapped past u64::MAX and issued 0, so a new subscriber collides with the reserved initial id and would receive another subscriber's delivery stream (issued={})", raw);
		}
		EphemeralSubscriptionId(raw)
	}

	pub fn register(&self, id: EphemeralSubscriptionId) {
		self.inner.insert(
			id,
			EphemeralSubscriptionBuffer {
				queue: VecDeque::with_capacity(self.capacity_default.capacity()),
				capacity: self.capacity_default.capacity(),
				overrun: None,
				failed: None,
			},
		);
	}

	pub fn contains(&self, id: &EphemeralSubscriptionId) -> bool {
		self.inner.contains_key(id)
	}

	pub fn unregister(&self, id: &EphemeralSubscriptionId) -> bool {
		self.inner.remove(id).is_some()
	}

	pub fn drain(&self, id: &EphemeralSubscriptionId, commits_max: Commits) -> Vec<StagedCommit> {
		match self.inner.get_mut(id) {
			Some(mut buf) => {
				let count = commits_max.commits().min(buf.queue.len());
				buf.queue.drain(..count).collect()
			}
			None => Vec::new(),
		}
	}

	pub fn drain_into(&self, id: &EphemeralSubscriptionId, commits_max: Commits, out: &mut Vec<StagedCommit>) {
		if let Some(mut buf) = self.inner.get_mut(id) {
			let count = commits_max.commits().min(buf.queue.len());
			out.extend(buf.queue.drain(..count));
		}
	}

	pub fn overrun(&self, id: &EphemeralSubscriptionId) -> Option<u16> {
		self.inner.get(id).and_then(|buf| buf.overrun)
	}

	pub fn fail(&self, id: &EphemeralSubscriptionId, diagnostic: Diagnostic) {
		if let Some(mut buf) = self.inner.get_mut(id) {
			buf.queue.clear();
			buf.failed = Some(diagnostic);
		}
		self.notify_wakers();
	}

	pub fn failure(&self, id: &EphemeralSubscriptionId) -> Option<Diagnostic> {
		self.inner.get(id).and_then(|buf| buf.failed.clone())
	}

	pub fn capacity(&self, id: &EphemeralSubscriptionId) -> usize {
		self.inner.get(id).map(|buf| buf.capacity).unwrap_or(0)
	}

	pub fn pending_commits(&self) -> usize {
		self.inner.iter().map(|entry| entry.queue.len()).sum()
	}

	pub fn active_ephemeral_subscriptions(&self) -> Vec<EphemeralSubscriptionId> {
		self.inner.iter().map(|entry| *entry.key()).collect()
	}

	pub fn ephemeral_subscription_stats(&self) -> Vec<EphemeralSubscriptionStats> {
		self.inner
			.iter()
			.map(|entry| EphemeralSubscriptionStats {
				id: *entry.key(),
				capacity: entry.capacity as u64,
				pending: entry.queue.len() as u64,
				overrun: entry.overrun,
				hydrating: self.hydrating.contains(entry.key()),
			})
			.collect()
	}

	#[instrument(name = "ephemeral_subscription::commit_staged", level = "debug", skip(self, staged), fields(subs = staged.len()))]
	pub fn commit_staged(&self, staged: HashMap<EphemeralSubscriptionId, Vec<StagedCommit>>) {
		if staged.is_empty() {
			return;
		}
		self.append_staged_under_coord(staged);
		self.notify_wakers();
	}

	#[inline]
	fn append_staged_under_coord(&self, staged: HashMap<EphemeralSubscriptionId, Vec<StagedCommit>>) {
		let _write = self.coord.write();
		for (id, commits) in staged {
			let Some(mut buf) = self.inner.get_mut(&id) else {
				continue;
			};
			if buf.failed.is_some() {
				continue;
			}
			let staged_count = commits.len();
			if let Some(overran) = buf.overrun {
				buf.overrun = Some(overran.saturating_add(saturating_u16(staged_count)));
				continue;
			}
			for (idx, commit) in commits.into_iter().enumerate() {
				reifydb_assertions! {
					let cap = buf.capacity;
					assert!(
						cap != 0,
						"subscription {:?} ring buffer has zero capacity, so the lag branch can never run and push_back grows the queue without bound, leaking memory per commit",
						id
					);
				}
				if buf.queue.len() >= buf.capacity {
					let discarded = buf.queue.len() + (staged_count - idx);
					buf.queue.clear();
					buf.overrun = Some(saturating_u16(discarded));
					break;
				}
				buf.queue.push_back(commit);
			}
		}
	}

	#[inline]
	fn notify_wakers(&self) {
		for waker in self.wakers.lock().iter() {
			waker.notify_one();
		}
	}

	pub fn begin_poll(&self) -> RwLockReadGuard<'_, ()> {
		self.coord.read()
	}
}

#[cfg(test)]
mod tests;
