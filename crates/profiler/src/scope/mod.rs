// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod batch_threshold;

use std::{
	future::Future,
	mem,
	sync::{
		Arc, OnceLock,
		atomic::{AtomicBool, AtomicU64, Ordering},
	},
};

use batch_threshold::BatchThreshold;
use dashmap::DashMap;
use once_cell::sync::Lazy;
use reifydb_runtime::{
	context::clock::{Clock, Instant},
	sync::mutex::Mutex,
};
use reifydb_value::{reifydb_assertions, value::duration::Duration};
use serde::{Deserialize, Serialize};
use tokio::task_local;

use crate::{
	intern::DimInterner,
	record::MinimalSpanRecord,
	sink::{NoopSink, ProfilerSink},
	summary::ProfilerSummary,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ScopeId(pub u64);

static NEXT_SCOPE_ID: AtomicU64 = AtomicU64::new(1);

fn next_scope_id() -> ScopeId {
	ScopeId(NEXT_SCOPE_ID.fetch_add(1, Ordering::Relaxed))
}

pub struct ScopeState {
	pub id: ScopeId,
	pub name: &'static str,
	pub started_at: Instant,
	pub started_at_nanos: u128,
	pub records: Mutex<Vec<MinimalSpanRecord>>,
	pub batch_threshold: usize,
	pub closed: AtomicBool,
	pub sink: Arc<dyn ProfilerSink>,
	pub interner: OnceLock<Arc<DimInterner>>,
}

impl ScopeState {
	pub fn push(&self, rec: MinimalSpanRecord) {
		if let Some(drained) = self.push_locked(rec) {
			self.flush_batch(drained);
		}
	}

	#[inline]
	fn push_locked(&self, rec: MinimalSpanRecord) -> Option<Vec<MinimalSpanRecord>> {
		if self.closed.load(Ordering::Acquire) {
			return None;
		}
		let mut guard = self.records.lock();
		guard.push(rec);
		if self.batch_threshold > 0 && guard.len() >= self.batch_threshold {
			Some(mem::take(&mut *guard))
		} else {
			None
		}
	}

	#[inline]
	fn flush_batch(&self, drained: Vec<MinimalSpanRecord>) {
		reifydb_assertions! {
			let count = drained.len();
			assert!(
				count > 0,
				"flush_batch must never emit an empty profiler batch: a zero-record on_scope_batch \
				 call would report a spurious flush to the sink; reached with batch_threshold {} and {count} records",
				self.batch_threshold
			);
		}
		let total_duration = Duration::from_std(self.started_at.elapsed());
		let summary = ProfilerSummary::from_records(
			self.id,
			self.name,
			self.started_at_nanos,
			total_duration,
			drained,
			self.interner.get().cloned(),
		);
		self.sink.on_scope_batch(&summary);
	}

	pub fn attach_interner(&self, interner: Arc<DimInterner>) {
		let _ = self.interner.set(interner);
	}
}

pub(crate) struct ScopeRegistry {
	scopes: DashMap<ScopeId, Arc<ScopeState>>,
}

impl ScopeRegistry {
	fn new() -> Self {
		Self {
			scopes: DashMap::new(),
		}
	}

	pub(crate) fn insert(&self, state: Arc<ScopeState>) {
		self.scopes.insert(state.id, state);
	}

	pub(crate) fn get(&self, id: ScopeId) -> Option<Arc<ScopeState>> {
		self.scopes.get(&id).map(|r| Arc::clone(r.value()))
	}

	pub(crate) fn remove(&self, id: ScopeId) -> Option<Arc<ScopeState>> {
		self.scopes.remove(&id).map(|(_, v)| v)
	}
}

impl Default for ScopeRegistry {
	fn default() -> Self {
		Self::new()
	}
}

pub(crate) static REGISTRY: Lazy<ScopeRegistry> = Lazy::new(ScopeRegistry::default);

task_local! {
	pub(crate) static ACTIVE_SCOPE: ScopeId;
}

pub struct ProfilerScope;

pub struct ScopeHandle {
	state: Arc<ScopeState>,
}

impl ProfilerScope {
	pub fn start(name: &'static str, clock: Clock) -> ScopeHandle {
		Self::start_with_sink(name, Arc::new(NoopSink), clock)
	}

	pub fn start_with_sink(name: &'static str, sink: Arc<dyn ProfilerSink>, clock: Clock) -> ScopeHandle {
		let state = build_scope_state(name, sink, &clock);
		REGISTRY.insert(Arc::clone(&state));
		ScopeHandle {
			state,
		}
	}

	pub fn ambient(name: &'static str, sink: Arc<dyn ProfilerSink>, clock: &Clock) -> Arc<ScopeState> {
		let state = build_scope_state(name, sink, clock);
		REGISTRY.insert(Arc::clone(&state));
		state
	}
}

fn build_scope_state(name: &'static str, sink: Arc<dyn ProfilerSink>, clock: &Clock) -> Arc<ScopeState> {
	let id = next_scope_id();
	Arc::new(ScopeState {
		id,
		name,
		started_at: clock.instant(),
		started_at_nanos: u128::try_from(clock.now().to_nanos()).expect("clock is never before the Unix epoch"),
		records: Mutex::new(Vec::with_capacity(BatchThreshold::DEFAULT.records())),
		batch_threshold: BatchThreshold::DEFAULT.records(),
		closed: AtomicBool::new(false),
		sink,
		interner: OnceLock::new(),
	})
}

impl ScopeHandle {
	pub fn id(&self) -> ScopeId {
		self.state.id
	}

	pub fn name(&self) -> &'static str {
		self.state.name
	}

	pub async fn run<F, R>(&self, fut: F) -> R
	where
		F: Future<Output = R>,
	{
		ACTIVE_SCOPE.scope(self.state.id, fut).await
	}

	pub fn run_sync<F, R>(&self, f: F) -> R
	where
		F: FnOnce() -> R,
	{
		ACTIVE_SCOPE.sync_scope(self.state.id, f)
	}

	pub fn finish(self) -> ProfilerSummary {
		self.state.closed.store(true, Ordering::Release);
		REGISTRY.remove(self.state.id);
		let records: Vec<MinimalSpanRecord> = mem::take(&mut *self.state.records.lock());
		let total_duration = Duration::from_std(self.state.started_at.elapsed());
		let summary = ProfilerSummary::from_records(
			self.state.id,
			self.state.name,
			self.state.started_at_nanos,
			total_duration,
			records,
			self.state.interner.get().cloned(),
		);
		self.state.sink.on_scope_closed(&summary);
		summary
	}
}

pub fn active_scope() -> Option<ScopeId> {
	ACTIVE_SCOPE.try_with(|id| *id).ok()
}

#[cfg(test)]
mod tests;
