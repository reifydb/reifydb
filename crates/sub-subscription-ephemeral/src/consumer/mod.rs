// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicBool, AtomicUsize, Ordering},
};

use reifydb_core::interface::commit::CommitEntry;
use reifydb_engine_api::{
	engine::StandardEngine,
	lift::{entry_lifted_objects, lift_entry_changes},
};
use reifydb_model::{
	common::CommitVersion, error::diagnostic::ephemeral_subscription::ephemeral_subscription_reader_lagged,
	interface::change::Change, internal_error,
};
use reifydb_runtime::{
	actor::{mailbox::ActorRef, system::ActorSpawner},
	sync::mutex::Mutex,
};
use reifydb_subscription::store::EphemeralSubscriptionStore;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::identity::IdentityId};
use tracing::{instrument, warn};

use crate::{
	delivery::DeliveryBuffer,
	tracker::{
		EphemeralSubscribedObjects, EphemeralSubscriptionPositionTracker, EphemeralSubscriptionSourceTracker,
	},
	worker::{EphemeralSubscriptionWorkerMessage, worker_name},
};

pub type Reply = Box<dyn FnOnce(Result<(), ValueError>) + Send>;

pub struct EphemeralSubscriptionCommitLogConsumer {
	engine: StandardEngine,
	workers: Vec<ActorRef<EphemeralSubscriptionWorkerMessage>>,
	source_tracker: EphemeralSubscriptionSourceTracker,
	position_tracker: EphemeralSubscriptionPositionTracker,
	store: Arc<EphemeralSubscriptionStore>,
	delivery: Arc<DeliveryBuffer>,
	subscribed: EphemeralSubscribedObjects,
	in_flight: Mutex<Vec<(usize, Arc<AtomicBool>)>>,
}

impl EphemeralSubscriptionCommitLogConsumer {
	pub fn new(
		engine: StandardEngine,
		workers: Vec<ActorRef<EphemeralSubscriptionWorkerMessage>>,
		source_tracker: EphemeralSubscriptionSourceTracker,
		position_tracker: EphemeralSubscriptionPositionTracker,
		store: Arc<EphemeralSubscriptionStore>,
		delivery: Arc<DeliveryBuffer>,
		subscribed: EphemeralSubscribedObjects,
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

impl EphemeralSubscriptionCommitLogConsumer {
	pub fn overtaken(&self, cursor: CommitVersion, resume: CommitVersion, reply: Reply) {
		let _held = self.store.hold_registrations();
		let ephemeral_subscriptions = self.store.active_ephemeral_subscriptions();
		#[cfg(test)]
		tests::terminate_interlock();
		warn!(
			cursor = cursor.0,
			resume = resume.0,
			terminated = ephemeral_subscriptions.len(),
			"subscription reader fell behind the commit queue; terminating all subscriptions, clients must resubscribe"
		);
		for subscription in &ephemeral_subscriptions {
			self.store.fail(subscription, ephemeral_subscription_reader_lagged());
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
			if let Err(unsent) = worker.send(EphemeralSubscriptionWorkerMessage::Terminate {
				done,
			}) && let EphemeralSubscriptionWorkerMessage::Terminate {
				done,
			} = unsent.into_inner()
			{
				done.unsent();
			}
		}
		*self.in_flight.lock() = in_flight;
	}

	#[instrument(name = "ephemeral_subscription::consume", level = "debug", skip(self, entries, reply), fields(entry_count = entries.len()))]
	pub fn consume(&self, entries: Vec<Arc<CommitEntry>>, reply: Reply) {
		if entries.is_empty() || self.workers.is_empty() {
			reply(Ok(()));
			return;
		}

		let version_max = entries.iter().map(|entry| entry.version.commit).max().unwrap_or(CommitVersion(0));

		let (ephemeral_subscribed_changes, lifted_any) = match self.lift_batch(&entries) {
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

		let changes = Arc::new(ephemeral_subscribed_changes);

		let position_tracker = self.position_tracker.clone();
		let store = self.store.clone();
		let delivery = self.delivery.clone();
		let wrapped_reply: Reply = Box::new(move |outcome| {
			delivery.commit_batch();
			if outcome.is_ok() {
				for ephemeral_subscription_id in store.active_ephemeral_subscriptions() {
					position_tracker.update(ephemeral_subscription_id, version_max);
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
			if let Err(unsent) = worker.send(EphemeralSubscriptionWorkerMessage::Dispatch {
				to_version: version_max,
				changes: changes.clone(),
				done,
			}) && let EphemeralSubscriptionWorkerMessage::Dispatch {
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
pub(crate) mod tests;
