// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	sync::{Arc, mpsc},
};

use reifydb_engine_api::ephemeral_subscription::{
	EphemeralSubscriptionContext, EphemeralSubscriptionService, HydrateError, HydrateOutcome,
};
use reifydb_model::{
	error::diagnostic::ephemeral_subscription::ephemeral_subscription_catalog_changed,
	flow::{dag::FlowDag, operator::OperatorDef},
	interface::catalog::{flow::FlowId, id::ephemeral_subscription::EphemeralSubscriptionId, object::ObjectId},
};
use reifydb_runtime::{
	actor::{mailbox::ActorRef, system::ActorSpawner},
	sync::{mutex::MutexGuard, rwlock::RwLock},
};
use reifydb_subscription::store::EphemeralSubscriptionStore;
use reifydb_transaction_api::{
	error::TransactionError,
	multi::{lease::VersionLeaseGuard, transaction::MultiTransaction},
	transaction::Transaction,
};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	value::identity::IdentityId,
};

use crate::{
	reset::Resets,
	tracker::{EphemeralSubscribedObjects, EphemeralSubscriptionPositionTracker},
	worker::{EphemeralSubscriptionWorkerMessage, worker_name},
};

pub(crate) struct EphemeralSubscriptionState {
	pub(crate) store: Arc<EphemeralSubscriptionStore>,
	pub(crate) workers: Vec<ActorRef<EphemeralSubscriptionWorkerMessage>>,
	pub(crate) ephemeral_subscription_flows: RwLock<HashMap<EphemeralSubscriptionId, FlowId>>,
	pub(crate) multi: MultiTransaction,
	pub(crate) position_tracker: EphemeralSubscriptionPositionTracker,
	pub(crate) subscribed: EphemeralSubscribedObjects,
	pub(crate) spawner: ActorSpawner,
	pub(crate) resets: Resets,
}

#[cfg(reifydb_dst)]
fn await_reply<T>(spawner: &ActorSpawner, rx: &mpsc::Receiver<T>) -> Option<T> {
	if spawner.is_alive() {
		spawner.system().run_until_idle();
	}
	rx.try_recv().ok()
}

#[cfg(not(reifydb_dst))]
fn await_reply<T>(_spawner: &ActorSpawner, rx: &mpsc::Receiver<T>) -> Option<T> {
	rx.recv().ok()
}

impl EphemeralSubscriptionState {
	fn worker_index(&self, flow_id: FlowId) -> usize {
		(flow_id.0 as usize) % self.workers.len()
	}

	fn worker_for(&self, flow_id: FlowId) -> &ActorRef<EphemeralSubscriptionWorkerMessage> {
		&self.workers[self.worker_index(flow_id)]
	}

	pub(crate) fn end(&self, ended: &[EphemeralSubscriptionId], reason: Diagnostic) {
		let mut by_worker: HashMap<usize, Vec<FlowId>> = HashMap::new();
		for id in ended {
			if self.store.failure(id).is_some() {
				continue;
			}
			self.store.fail(id, reason.clone());
			if let Some(flow_id) = self.ephemeral_subscription_flows.read().get(id) {
				by_worker.entry(self.worker_index(*flow_id)).or_default().push(*flow_id);
			}
		}
		for (index, flow_ids) in by_worker {
			let Some(flow_id) = flow_ids.first().copied() else {
				continue;
			};
			if self.workers[index]
				.send(EphemeralSubscriptionWorkerMessage::Discard {
					flow_ids,
				})
				.is_err()
			{
				self.expect_shutdown(
					"discard",
					flow_id,
					EphemeralSubscriptionId(flow_id.0),
					"could not be sent its message",
				);
			}
		}
	}

	#[track_caller]
	fn expect_shutdown(&self, op: &str, flow_id: FlowId, id: EphemeralSubscriptionId, failure: &str) {
		if self.spawner.cancellation_token().is_none_or(|token| token.is_cancelled()) {
			return;
		}
		panic!(
			"subscription {} of {} failed: {} {}",
			op,
			id.0,
			worker_name(self.worker_index(flow_id)),
			failure
		);
	}
}

fn source_objects(flow: &FlowDag) -> Vec<ObjectId> {
	flow.get_operator_ids()
		.filter_map(|id| match flow.get_operator(&id).map(|operator| &operator.ty) {
			Some(OperatorDef::SourceTable {
				table,
				..
			}) => Some(ObjectId::table(*table)),
			Some(OperatorDef::SourceView {
				view,
			}) => Some(ObjectId::view(*view)),
			Some(OperatorDef::SourceRingBuffer {
				ringbuffer,
				..
			}) => Some(ObjectId::ringbuffer(*ringbuffer)),
			Some(OperatorDef::SourceSeries {
				series,
				..
			}) => Some(ObjectId::series(*series)),
			_ => None,
		})
		.collect()
}

pub(crate) struct EphemeralSubscriptionServiceImpl {
	pub(crate) state: Arc<EphemeralSubscriptionState>,
}

impl EphemeralSubscriptionServiceImpl {
	fn resolve_flow_id(&self, sub_id: EphemeralSubscriptionId) -> Result<FlowId, HydrateError> {
		self.state
			.ephemeral_subscription_flows
			.read()
			.get(&sub_id)
			.copied()
			.ok_or(HydrateError::EphemeralSubscriptionNotFound)
	}

	fn register_with_worker(
		&self,
		flow_dag: FlowDag,
		ctx: EphemeralSubscriptionContext,
		held: MutexGuard<'_, ()>,
	) -> Result<(), ValueError> {
		let current = self.state.multi.begin_query(self.state.multi.generate_transaction_id())?.version();
		self.state.position_tracker.update(ctx.id, current);

		let id = ctx.id;
		let flow_id = flow_dag.id;

		let (tx, rx) = mpsc::channel();
		let reply: Box<dyn FnOnce(Result<(), ValueError>) + Send> = Box::new(move |r| {
			let _ = tx.send(r);
		});
		if self.state
			.worker_for(flow_id)
			.send(EphemeralSubscriptionWorkerMessage::Register {
				flow_id,
				flow_dag,
				ctx,
				reply,
			})
			.is_err()
		{
			self.state.expect_shutdown("register", flow_id, id, "could not be sent its message");
			return Err(TransactionError::ShuttingDown.into());
		}
		drop(held);
		let Some(result) = await_reply(&self.state.spawner, &rx) else {
			self.state.expect_shutdown("register", flow_id, id, "dropped its reply");
			return Err(TransactionError::ShuttingDown.into());
		};
		result
	}
}

impl EphemeralSubscriptionService for EphemeralSubscriptionServiceImpl {
	fn next_id(&self) -> EphemeralSubscriptionId {
		self.state.store.next_id()
	}

	fn register_ephemeral_subscription(
		&self,
		flow_dag: FlowDag,
		ctx: EphemeralSubscriptionContext,
		txn: &mut Transaction<'_>,
	) -> Result<(), ValueError> {
		let id = ctx.id;
		let flow_id = flow_dag.id;
		let owner = ctx.identity;
		let objects = source_objects(&flow_dag);
		let held = self.state.store.hold_registrations();
		self.state.store.register(id);
		self.state.subscribed.register(id, objects.iter().copied());
		self.state.resets.own(id, owner);

		self.register_with_worker(flow_dag, ctx, held).inspect_err(|_| {
			self.state.store.unregister(&id);
			self.state.position_tracker.remove(&id);
			self.state.subscribed.unregister(&id);
			self.state.resets.disown(&id);
		})?;

		self.state.ephemeral_subscription_flows.write().insert(id, flow_id);
		if self.state.resets.happened_after(txn.version(), owner, &objects) {
			let reason =
				self.state.store.failure(&id).unwrap_or_else(ephemeral_subscription_catalog_changed);
			self.unregister_ephemeral_subscription(&id)?;
			return Err(ValueError(Box::new(reason)));
		}
		Ok(())
	}

	fn unregister_ephemeral_subscription(&self, id: &EphemeralSubscriptionId) -> Result<bool, ValueError> {
		let existed = self.state.store.unregister(id);
		self.state.position_tracker.remove(id);
		self.state.subscribed.unregister(id);
		self.state.resets.disown(id);

		if let Some(flow_id) = self.state.ephemeral_subscription_flows.write().remove(id) {
			let (tx, rx) = mpsc::channel();
			let reply: Box<dyn FnOnce() + Send> = Box::new(move || {
				let _ = tx.send(());
			});
			if self.state
				.worker_for(flow_id)
				.send(EphemeralSubscriptionWorkerMessage::Unregister {
					flow_id,
					reply,
				})
				.is_err()
			{
				self.state.expect_shutdown("unregister", flow_id, *id, "could not be sent its message");
				return Ok(existed);
			}
			if await_reply(&self.state.spawner, &rx).is_none() {
				self.state.expect_shutdown("unregister", flow_id, *id, "dropped its reply");
			}
		}

		Ok(existed)
	}

	fn hydrate(
		&self,
		sub_id: EphemeralSubscriptionId,
		identity: IdentityId,
		lease: VersionLeaseGuard,
	) -> Result<HydrateOutcome, HydrateError> {
		let flow_id = self.resolve_flow_id(sub_id)?;
		if let Some(reason) = self.state.store.failure(&sub_id) {
			return Err(HydrateError::Engine(ValueError(Box::new(reason))));
		}

		let (tx, rx) = mpsc::channel();
		let reply: Box<dyn FnOnce(Result<HydrateOutcome, HydrateError>) + Send> = Box::new(move |r| {
			let _ = tx.send(r);
		});
		if self.state
			.worker_for(flow_id)
			.send(EphemeralSubscriptionWorkerMessage::Hydrate {
				sub_id,
				flow_id,
				identity,
				lease,
				reply,
			})
			.is_err()
		{
			self.state.expect_shutdown("hydrate", flow_id, sub_id, "could not be sent its message");
			return Err(HydrateError::Engine(TransactionError::ShuttingDown.into()));
		}
		let Some(result) = await_reply(&self.state.spawner, &rx) else {
			self.state.expect_shutdown("hydrate", flow_id, sub_id, "dropped its reply");
			return Err(HydrateError::Engine(TransactionError::ShuttingDown.into()));
		};
		match self.state.store.failure(&sub_id) {
			Some(reason) => Err(HydrateError::Engine(ValueError(Box::new(reason)))),
			None => result,
		}
	}
}

#[cfg(test)]
mod tests;
