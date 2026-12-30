// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt, fmt::Debug, result::Result};

use reifydb_model::common::CommitVersion;
use reifydb_runtime::{
	actor::{
		mailbox::{ActorRef, SendError},
		system::ActorSpawner,
	},
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
		mutex::Mutex,
		waiter::WaiterHandle,
	},
};
use reifydb_transaction_api::multi::lease::QueryDoneUntil;
use reifydb_value::{reifydb_assertions, value::duration::Duration};
use tracing::instrument;

#[cfg(not(reifydb_single_threaded))]
use super::advancer::DoneUntilAdvancer;
use super::{
	advancer::AdvanceKick,
	state::{AdvanceBudget, AdvanceOutcome, DoneUntilShared, DoneUntilState},
};
use crate::multi::done_until::inline_advance::InlineAdvance;

enum AdvancerHandle {
	Inline,
	#[cfg_attr(reifydb_single_threaded, allow(dead_code))]
	Actor(ActorRef<AdvanceKick>),
}

pub struct DoneUntil {
	state: Arc<Mutex<DoneUntilState>>,
	shared: Arc<DoneUntilShared>,
	advancer: AdvancerHandle,
}

impl Debug for DoneUntil {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("DoneUntil")
			.field("done_until", &self.shared.done_until.load(Ordering::Relaxed))
			.finish()
	}
}

impl DoneUntil {
	#[instrument(name = "transaction::done_until::new", level = "debug", fields(task_name = %task_name))]
	pub fn new(task_name: String) -> Self {
		Self {
			state: Arc::new(Mutex::new(DoneUntilState::new())),
			shared: Arc::new(DoneUntilShared {
				done_until: AtomicU64::new(0),
			}),
			advancer: AdvancerHandle::Inline,
		}
	}

	#[cfg(not(reifydb_single_threaded))]
	pub fn with_advancer(task_name: String, spawner: &ActorSpawner) -> Self {
		if !spawner.has_threads() {
			return Self::new(task_name);
		}
		let advancer_name = format!("{task_name}-advancer");
		let done_until = Self::new(task_name);
		let actor = DoneUntilAdvancer::new(done_until.state.clone(), done_until.shared.clone());
		let actor_ref = spawner.spawn_signal(&advancer_name, actor).actor_ref().clone();
		Self {
			advancer: AdvancerHandle::Actor(actor_ref),
			..done_until
		}
	}

	#[cfg(reifydb_single_threaded)]
	pub fn with_advancer(task_name: String, _spawner: &ActorSpawner) -> Self {
		Self::new(task_name)
	}

	fn budget(&self) -> AdvanceBudget {
		match &self.advancer {
			AdvancerHandle::Inline => AdvanceBudget::Unlimited,
			AdvancerHandle::Actor(_) => AdvanceBudget::Capped(InlineAdvance::MAX.versions()),
		}
	}

	fn kick(&self) {
		let AdvancerHandle::Actor(actor_ref) = &self.advancer else {
			return;
		};
		match actor_ref.send(AdvanceKick) {
			Ok(()) | Err(SendError::Full(AdvanceKick)) => {}
			Err(SendError::Closed(AdvanceKick)) => self.drain(),
		}
	}

	fn complete_operation(&self, outcome: AdvanceOutcome, to_notify: Vec<Arc<WaiterHandle>>) {
		if outcome == AdvanceOutcome::MoreWork {
			self.kick();
		}
		for waiter in to_notify {
			waiter.notify();
		}
	}

	pub(crate) fn drain(&self) {
		let mut to_notify = Vec::new();
		{
			let mut state = self.state.lock();
			state.drain_remaining(&self.shared.done_until, &mut to_notify);
		}
		for waiter in to_notify {
			waiter.notify();
		}
	}

	#[instrument(name = "transaction::done_until::register_in_flight", level = "trace", skip(self), fields(version = version.0))]
	pub fn register_in_flight(&self, version: CommitVersion) {
		let mut to_notify = Vec::new();
		let outcome = {
			let mut state = self.state.lock();
			state.process_begin(version.0, &self.shared.done_until, &mut to_notify, self.budget())
		};
		self.complete_operation(outcome, to_notify);
	}

	pub fn register_in_flight_with<E>(
		&self,
		version_fn: impl FnOnce() -> Result<CommitVersion, E>,
	) -> Result<CommitVersion, E> {
		let mut to_notify = Vec::new();
		let (version, outcome) = {
			let mut state = self.state.lock();
			let version = version_fn()?;
			let outcome =
				state.process_begin(version.0, &self.shared.done_until, &mut to_notify, self.budget());
			(version, outcome)
		};
		self.complete_operation(outcome, to_notify);
		Ok(version)
	}

	#[instrument(name = "transaction::done_until::mark_finished", level = "trace", skip(self), fields(index = version.0))]
	pub fn mark_finished(&self, version: CommitVersion) {
		let mut to_notify = Vec::new();
		let outcome = {
			let mut state = self.state.lock();
			state.process_done(version.0, &self.shared.done_until, &mut to_notify, self.budget())
		};
		self.complete_operation(outcome, to_notify);
	}

	pub fn done_until(&self) -> CommitVersion {
		CommitVersion(self.shared.done_until.load(Ordering::SeqCst))
	}

	pub fn advance_to(&self, version: CommitVersion) {
		reifydb_assertions! {
			if let Some(live) = self.state.lock().live_in_flight_min() {
				assert!(
					version < live,
					"advancing the done-until mark to {} by fiat would leap over the live in-flight \
					 version {}; consumers would treat that commit as applied before its writes \
					 exist, tearing snapshots and permanently skipping its commit log events",
					version.0, live.0
				);
			}
		}
		self.shared.done_until.fetch_max(version.0, Ordering::SeqCst);
	}

	pub fn register_mark_waiter(&self, index: CommitVersion, waiter: Arc<WaiterHandle>) -> bool {
		let current_done = self.shared.done_until.load(Ordering::SeqCst);
		if current_done >= index.0 {
			waiter.notify();
			return true;
		}

		let mut to_notify = Vec::new();
		{
			let mut state = self.state.lock();
			state.register_waiter(index.0, waiter, &self.shared.done_until, &mut to_notify);
		}
		for waiter in to_notify {
			waiter.notify();
		}
		true
	}

	pub fn wait_for_mark_timeout(&self, index: CommitVersion, timeout: Duration) -> bool {
		if self.shared.done_until.load(Ordering::SeqCst) >= index.0 {
			return true;
		}
		let waiter = Arc::new(WaiterHandle::new());
		if !self.register_mark_waiter(index, waiter.clone()) {
			return false;
		}
		waiter.wait_timeout(timeout)
	}

	pub fn notify_on_mark(&self, index: CommitVersion, callback: Box<dyn FnOnce() + Send>) {
		if self.shared.done_until.load(Ordering::SeqCst) >= index.0 {
			callback();
			return;
		}
		let waiter = Arc::new(WaiterHandle::with_callback(callback));
		let _ = self.register_mark_waiter(index, waiter);
	}
}

impl QueryDoneUntil for DoneUntil {
	fn done_until(&self) -> CommitVersion {
		DoneUntil::done_until(self)
	}
}

#[cfg(test)]
pub mod tests;
