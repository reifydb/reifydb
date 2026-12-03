// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	sync::{Arc, mpsc},
};

use reifydb_core::{
	flow::{dag::FlowDag, operator::OperatorDef},
	interface::catalog::{flow::FlowId, id::subscription::SubscriptionId, object::ObjectId},
};
use reifydb_engine::subscription::{HydrateError, HydrateOutcome, SubscriptionContext, SubscriptionService};
use reifydb_runtime::{
	actor::{mailbox::ActorRef, system::ActorSpawner},
	sync::{mutex::MutexGuard, rwlock::RwLock},
};
use reifydb_transaction::{
	error::TransactionError,
	multi::{lease::VersionLeaseGuard, transaction::MultiTransaction},
	transaction::Transaction,
};
use reifydb_value::{
	error::ValueError,
	value::{identity::IdentityId, subscription::hydration_rows::HydrationRows},
};

use crate::{
	store::SubscriptionStore,
	tracker::{SubscribedObjects, SubscriptionPositionTracker},
	worker::{SubscriptionWorkerMessage, worker_name},
};

pub(crate) struct SubscriptionState {
	pub(crate) store: Arc<SubscriptionStore>,
	pub(crate) workers: Vec<ActorRef<SubscriptionWorkerMessage>>,
	pub(crate) subscription_flows: RwLock<HashMap<SubscriptionId, FlowId>>,
	pub(crate) multi: MultiTransaction,
	pub(crate) position_tracker: SubscriptionPositionTracker,
	pub(crate) subscribed: SubscribedObjects,
	pub(crate) spawner: ActorSpawner,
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

impl SubscriptionState {
	fn worker_index(&self, flow_id: FlowId) -> usize {
		(flow_id.0 as usize) % self.workers.len()
	}

	fn worker_for(&self, flow_id: FlowId) -> &ActorRef<SubscriptionWorkerMessage> {
		&self.workers[self.worker_index(flow_id)]
	}

	#[track_caller]
	fn expect_shutdown(&self, op: &str, flow_id: FlowId, id: SubscriptionId, failure: &str) {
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

pub(crate) struct SubscriptionServiceImpl {
	pub(crate) state: Arc<SubscriptionState>,
}

impl SubscriptionServiceImpl {
	fn resolve_flow_id(&self, sub_id: SubscriptionId) -> Result<FlowId, HydrateError> {
		self.state.subscription_flows.read().get(&sub_id).copied().ok_or(HydrateError::SubscriptionNotFound)
	}

	fn register_with_worker(
		&self,
		flow_dag: FlowDag,
		hydration_enabled: bool,
		ctx: SubscriptionContext,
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
			.send(SubscriptionWorkerMessage::Register {
				flow_id,
				flow_dag,
				ctx,
				hydration_enabled,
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

impl SubscriptionService for SubscriptionServiceImpl {
	fn next_id(&self) -> SubscriptionId {
		self.state.store.next_id()
	}

	fn register_subscription(
		&self,
		flow_dag: FlowDag,
		hydration_enabled: bool,
		ctx: SubscriptionContext,
		_txn: &mut Transaction<'_>,
	) -> Result<(), ValueError> {
		let id = ctx.id;
		let flow_id = flow_dag.id;
		let held = self.state.store.hold_registrations();
		self.state.store.register(id);
		self.state.subscribed.register(id, source_objects(&flow_dag));

		self.register_with_worker(flow_dag, hydration_enabled, ctx, held).inspect_err(|_| {
			self.state.store.unregister(&id);
			self.state.position_tracker.remove(&id);
			self.state.subscribed.unregister(&id);
		})?;

		self.state.subscription_flows.write().insert(id, flow_id);
		Ok(())
	}

	fn unregister_subscription(&self, id: &SubscriptionId) -> Result<bool, ValueError> {
		let existed = self.state.store.unregister(id);
		self.state.position_tracker.remove(id);
		self.state.subscribed.unregister(id);

		if let Some(flow_id) = self.state.subscription_flows.write().remove(id) {
			let (tx, rx) = mpsc::channel();
			let reply: Box<dyn FnOnce() + Send> = Box::new(move || {
				let _ = tx.send(());
			});
			if self.state
				.worker_for(flow_id)
				.send(SubscriptionWorkerMessage::Unregister {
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
		sub_id: SubscriptionId,
		identity: IdentityId,
		lease: VersionLeaseGuard,
		rows_max: HydrationRows,
	) -> Result<HydrateOutcome, HydrateError> {
		let flow_id = self.resolve_flow_id(sub_id)?;

		let (tx, rx) = mpsc::channel();
		let reply: Box<dyn FnOnce(Result<HydrateOutcome, HydrateError>) + Send> = Box::new(move |r| {
			let _ = tx.send(r);
		});
		if self.state
			.worker_for(flow_id)
			.send(SubscriptionWorkerMessage::Hydrate {
				sub_id,
				flow_id,
				identity,
				lease,
				rows_max,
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
		result
	}
}

#[cfg(test)]
mod tests;
