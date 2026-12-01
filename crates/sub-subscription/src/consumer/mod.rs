// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(test)]
use std::cell::RefCell;
use std::sync::{
	Arc,
	atomic::{AtomicBool, AtomicUsize, Ordering},
};

use reifydb_core::{
	common::CommitVersion,
	interface::{change::Change, commit::CommitEntry},
	internal_error,
};
use reifydb_engine::{
	engine::StandardEngine,
	lift::{entry_lifted_objects, lift_entry_changes},
};
use reifydb_runtime::{
	actor::{mailbox::ActorRef, system::ActorSpawner},
	sync::mutex::Mutex,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, value::identity::IdentityId};
use tracing::{instrument, warn};

use crate::{
	delivery::DeliveryBuffer,
	store::SubscriptionStore,
	tracker::{SubscribedObjects, SubscriptionPositionTracker, SubscriptionSourceTracker},
	worker::{SubscriptionWorkerMessage, worker_name},
};

pub type Reply = Box<dyn FnOnce(Result<(), ValueError>) + Send>;

pub struct SubscriptionCommitLogConsumer {
	engine: StandardEngine,
	workers: Vec<ActorRef<SubscriptionWorkerMessage>>,
	source_tracker: SubscriptionSourceTracker,
	position_tracker: SubscriptionPositionTracker,
	store: Arc<SubscriptionStore>,
	delivery: Arc<DeliveryBuffer>,
	subscribed: SubscribedObjects,
	in_flight: Mutex<Vec<(usize, Arc<AtomicBool>)>>,
}

impl SubscriptionCommitLogConsumer {
	pub fn new(
		engine: StandardEngine,
		workers: Vec<ActorRef<SubscriptionWorkerMessage>>,
		source_tracker: SubscriptionSourceTracker,
		position_tracker: SubscriptionPositionTracker,
		store: Arc<SubscriptionStore>,
		delivery: Arc<DeliveryBuffer>,
		subscribed: SubscribedObjects,
	) -> Self {
		Self {
			engine,
			workers,
			source_tracker,
			position_tracker,
			store,
			delivery,
			subscribed,
			in_flight: Mutex::new(Vec::new()),
		}
	}

	fn lift_batch(&self, entries: &[Arc<CommitEntry>]) -> Result<(Vec<Change>, bool), ValueError> {
		let catalog = self.engine.catalog();
		let mut query = self.engine.begin_query(IdentityId::system())?;
		let mut txn = Transaction::Query(&mut query);
		let subscribed = self.subscribed.snapshot();

		let mut out: Vec<Change> = Vec::new();
		let mut lifted_any = false;
		for entry in entries {
			let lifted = entry_lifted_objects(entry);
			let changes =
				lift_entry_changes(entry, &catalog, &mut txn, |object| subscribed.contains(&object))?;
			for object in &lifted {
				self.source_tracker.update(*object, entry.version.commit);
			}
			lifted_any |= !lifted.is_empty();
			out.extend(changes);
		}
		Ok((out, lifted_any))
	}
}

struct DispatchBarrier {
	remaining: AtomicUsize,
	reply: Mutex<Option<Reply>>,
	error: Mutex<Option<ValueError>>,
}

impl DispatchBarrier {
	fn complete_one(&self, result: Result<(), ValueError>) {
		if let Err(e) = result {
			let mut slot = self.error.lock();
			if slot.is_none() {
				*slot = Some(e);
			}
		}
		if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
			let taken = self.reply.lock().take();
			if let Some(reply) = taken {
				let outcome = self.error.lock().take().map_or(Ok(()), Err);
				reply(outcome);
			}
		}
	}
}

pub struct WorkerDone {
	barrier: Option<Arc<DispatchBarrier>>,
	worker: usize,
	spawner: ActorSpawner,
	outstanding: Arc<AtomicBool>,
}

impl WorkerDone {
	fn new(barrier: Arc<DispatchBarrier>, worker: usize, spawner: ActorSpawner) -> Self {
		Self {
			barrier: Some(barrier),
			worker,
			spawner,
			outstanding: Arc::new(AtomicBool::new(true)),
		}
	}

	fn outstanding(&self) -> (usize, Arc<AtomicBool>) {
		(self.worker, self.outstanding.clone())
	}

	pub fn complete(mut self, result: Result<(), ValueError>) {
		if let Some(barrier) = self.barrier.take() {
			self.outstanding.store(false, Ordering::Release);
			barrier.complete_one(result);
		}
	}

	fn unsent(mut self) {
		self.abandon("could not be sent its message");
	}

	fn abandon(&mut self, failure: &str) {
		let Some(barrier) = self.barrier.take() else {
			return;
		};
		self.outstanding.store(false, Ordering::Release);
		if self.spawner.cancellation_token().is_none_or(|token| token.is_cancelled()) {
			return;
		}
		barrier.complete_one(Err(internal_error!("{} {}", worker_name(self.worker), failure)));
	}
}

impl Drop for WorkerDone {
	fn drop(&mut self) {
		self.abandon("dropped its done without completing it");
	}
}

impl SubscriptionCommitLogConsumer {
	pub fn overtaken(&self, cursor: CommitVersion, resume: CommitVersion, reply: Reply) {
		let _held = self.store.hold_registrations();
		let subscriptions = self.store.active_subscriptions();
		terminate_interlock();
		warn!(
			cursor = cursor.0,
			resume = resume.0,
			terminated = subscriptions.len(),
			"subscription reader fell behind the commit queue; terminating all subscriptions, clients must resubscribe"
		);
		for subscription in &subscriptions {
			self.store.unregister(subscription);
			self.subscribed.unregister(subscription);
		}

		let barrier = Arc::new(DispatchBarrier {
			remaining: AtomicUsize::new(self.workers.len().max(1)),
			reply: Mutex::new(Some(reply)),
			error: Mutex::new(None),
		});
		if self.workers.is_empty() {
			barrier.complete_one(Ok(()));
			return;
		}
		let spawner = self.engine.spawner();
		let mut in_flight = Vec::with_capacity(self.workers.len());
		for (index, worker) in self.workers.iter().enumerate() {
			let done = WorkerDone::new(barrier.clone(), index, spawner.clone());
			in_flight.push(done.outstanding());
			if let Err(unsent) = worker.send(SubscriptionWorkerMessage::Terminate {
				done,
			}) && let SubscriptionWorkerMessage::Terminate {
				done,
			} = unsent.into_inner()
			{
				done.unsent();
			}
		}
		*self.in_flight.lock() = in_flight;
	}

	#[instrument(name = "subscription::consume", level = "debug", skip(self, entries, reply), fields(entry_count = entries.len()))]
	pub fn consume(&self, entries: Vec<Arc<CommitEntry>>, reply: Reply) {
		if entries.is_empty() || self.workers.is_empty() {
			reply(Ok(()));
			return;
		}

		let max_version = entries.iter().map(|entry| entry.version.commit).max().unwrap_or(CommitVersion(0));

		let (subscribed_changes, lifted_any) = match self.lift_batch(&entries) {
			Ok(lifted) => lifted,
			Err(e) => {
				reply(Err(e));
				return;
			}
		};

		if !lifted_any {
			reply(Ok(()));
			return;
		}

		let changes = Arc::new(subscribed_changes);

		let position_tracker = self.position_tracker.clone();
		let store = self.store.clone();
		let delivery = self.delivery.clone();
		let wrapped_reply: Reply = Box::new(move |outcome| {
			delivery.commit_batch();
			if outcome.is_ok() {
				for subscription_id in store.active_subscriptions() {
					position_tracker.update(subscription_id, max_version);
				}
			}
			reply(outcome);
		});

		let barrier = Arc::new(DispatchBarrier {
			remaining: AtomicUsize::new(self.workers.len()),
			reply: Mutex::new(Some(wrapped_reply)),
			error: Mutex::new(None),
		});

		let spawner = self.engine.spawner();
		let mut in_flight = Vec::with_capacity(self.workers.len());
		for (index, worker) in self.workers.iter().enumerate() {
			let done = WorkerDone::new(barrier.clone(), index, spawner.clone());
			in_flight.push(done.outstanding());
			if let Err(unsent) = worker.send(SubscriptionWorkerMessage::Dispatch {
				to_version: max_version,
				changes: changes.clone(),
				done,
			}) && let SubscriptionWorkerMessage::Dispatch {
				done,
				..
			} = unsent.into_inner()
			{
				done.unsent();
			}
		}
		*self.in_flight.lock() = in_flight;
	}

	pub fn describe_pending(&self) -> String {
		self.in_flight
			.lock()
			.iter()
			.filter(|(_, outstanding)| outstanding.load(Ordering::Acquire))
			.map(|(worker, _)| worker_name(*worker))
			.collect::<Vec<_>>()
			.join(", ")
	}
}

#[cfg(test)]
thread_local! {
	pub(crate) static TERMINATE_INTERLOCK: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

#[cfg(test)]
fn terminate_interlock() {
	if let Some(interlock) = TERMINATE_INTERLOCK.with(|slot| slot.borrow_mut().take()) {
		interlock();
	}
}

#[cfg(not(test))]
fn terminate_interlock() {}

#[cfg(test)]
mod tests;
