// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	sync::Arc,
};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::{key::encoded::EncodedKey, row::bytes::EncodedBytes};
use reifydb_engine_api::{
	engine::StandardEngine,
	ephemeral_subscription::{EphemeralSubscriptionContext, HydrateError, HydrateOutcome},
};
use reifydb_flow_async::{engine::FlowEngineInner, transaction::operator_queue::TxnOperatorQueues};
use reifydb_model::{
	common::CommitVersion,
	flow::dag::FlowDag,
	interface::{
		catalog::{flow::FlowId, id::ephemeral_subscription::EphemeralSubscriptionId, object::ObjectId},
		change::Change,
	},
};
use reifydb_runtime::{
	actor::{
		context::Context,
		system::ActorConfig,
		traits::{Actor, Directive},
	},
	sync::mutex::Mutex,
};
use reifydb_subscription::store::EphemeralSubscriptionStore;
use reifydb_transaction_api::{multi::lease::VersionLeaseGuard, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	value::{identity::IdentityId, partition::ScanPartitions},
};
use tracing::error;

use crate::{
	consumer::WorkerDone,
	delivery::{DeliveryBuffer, buffer::SubscriptionBuffer},
	subsystem::registration::register_ephemeral_flow,
};

mod dispatch;
mod hydrate;

pub type EphemeralSubscriptionEngineFactory = Box<dyn FnOnce() -> FlowEngineInner + Send>;

pub(crate) fn worker_name(index: usize) -> String {
	format!("subscription-worker-{}", index)
}

pub enum EphemeralSubscriptionWorkerMessage {
	Dispatch {
		to_version: CommitVersion,
		changes: Arc<Vec<Change>>,
		done: WorkerDone,
	},

	Register {
		flow_id: FlowId,
		flow_dag: FlowDag,
		ctx: EphemeralSubscriptionContext,
		reply: Box<dyn FnOnce(Result<(), ValueError>) + Send>,
	},

	Unregister {
		flow_id: FlowId,
		reply: Box<dyn FnOnce() + Send>,
	},

	Terminate {
		done: WorkerDone,
	},

	Discard {
		flow_ids: Vec<FlowId>,
	},

	Hydrate {
		sub_id: EphemeralSubscriptionId,
		flow_id: FlowId,
		identity: IdentityId,
		lease: VersionLeaseGuard,
		reply: Box<dyn FnOnce(Result<HydrateOutcome, HydrateError>) + Send>,
	},
}

struct EphemeralSubscriptionFlowState {
	id: EphemeralSubscriptionId,
	keyed_state: HashMap<EncodedKey, EncodedBytes>,
	operator_queues: TxnOperatorQueues,
	gate: CommitVersion,
	identity: IdentityId,
	held: Option<Vec<Change>>,
	partitions: BTreeMap<ObjectId, ScanPartitions>,
	buffer: Arc<Mutex<SubscriptionBuffer>>,
}

impl EphemeralSubscriptionFlowState {
	fn new(
		id: EphemeralSubscriptionId,
		gate: CommitVersion,
		identity: IdentityId,
		starting: bool,
		partitions: BTreeMap<ObjectId, ScanPartitions>,
		buffer: Arc<Mutex<SubscriptionBuffer>>,
	) -> Self {
		Self {
			id,
			keyed_state: HashMap::new(),
			operator_queues: TxnOperatorQueues::default(),
			gate,
			identity,
			held: starting.then(Vec::new),
			partitions,
			buffer,
		}
	}
}

pub struct EphemeralSubscriptionWorkerState {
	flow_engine: FlowEngineInner,
	flows: HashMap<FlowId, EphemeralSubscriptionFlowState>,
	carry_lease: Option<VersionLeaseGuard>,
}

pub struct EphemeralSubscriptionWorkerActor {
	engine: StandardEngine,
	catalog: Catalog,
	store: Arc<EphemeralSubscriptionStore>,
	delivery: Arc<DeliveryBuffer>,
	engine_factory: Mutex<Option<EphemeralSubscriptionEngineFactory>>,
}

impl EphemeralSubscriptionWorkerActor {
	pub fn new<F>(
		engine_factory: F,
		engine: StandardEngine,
		catalog: Catalog,
		store: Arc<EphemeralSubscriptionStore>,
		delivery: Arc<DeliveryBuffer>,
	) -> Self
	where
		F: FnOnce() -> FlowEngineInner + Send + 'static,
	{
		Self {
			engine,
			catalog,
			store,
			delivery,
			engine_factory: Mutex::new(Some(Box::new(engine_factory))),
		}
	}
}

impl Actor for EphemeralSubscriptionWorkerActor {
	type State = EphemeralSubscriptionWorkerState;
	type Message = EphemeralSubscriptionWorkerMessage;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {
		let factory = self.engine_factory.lock().take();
		let flow_engine = factory.expect("EphemeralSubscriptionWorkerActor::init called twice")();
		EphemeralSubscriptionWorkerState {
			flow_engine,
			flows: HashMap::new(),
			carry_lease: None,
		}
	}

	fn handle(&self, state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		{
			match msg {
				EphemeralSubscriptionWorkerMessage::Dispatch {
					to_version,
					changes,
					done,
				} => {
					let result = self.process_dispatch(state, to_version, &changes);
					if let Err(e) = &result {
						error!(error = %e, "subscription worker dispatch failed");
					}
					done.complete(result);
				}
				EphemeralSubscriptionWorkerMessage::Register {
					flow_id,
					flow_dag,
					ctx,
					reply,
				} => self.handle_register(state, flow_id, flow_dag, ctx, reply),
				EphemeralSubscriptionWorkerMessage::Unregister {
					flow_id,
					reply,
				} => self.handle_unregister(state, flow_id, reply),
				EphemeralSubscriptionWorkerMessage::Terminate {
					done,
				} => self.handle_terminate(state, done),
				EphemeralSubscriptionWorkerMessage::Discard {
					flow_ids,
				} => self.handle_discard(state, flow_ids),
				EphemeralSubscriptionWorkerMessage::Hydrate {
					sub_id,
					flow_id,
					identity,
					lease,
					reply,
				} => {
					let outcome = self.run_hydrate(state, sub_id, flow_id, identity, lease);
					reply(outcome);
				}
			}
			Directive::Continue
		}
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::default()
	}
}

impl EphemeralSubscriptionWorkerActor {
	fn handle_register(
		&self,
		state: &mut EphemeralSubscriptionWorkerState,
		flow_id: FlowId,
		flow_dag: FlowDag,
		ctx: EphemeralSubscriptionContext,
		reply: Box<dyn FnOnce(Result<(), ValueError>) + Send>,
	) {
		if state.flows.contains_key(&flow_id) {
			reply(Ok(()));
			return;
		}

		let buffer = Arc::new(Mutex::new(SubscriptionBuffer::new(ctx.rows)));
		let result = self.engine.begin_command(IdentityId::system()).and_then(|mut cmd| {
			let mut txn = Transaction::Command(&mut cmd);
			register_ephemeral_flow(
				&mut state.flow_engine,
				&self.catalog,
				&mut txn,
				flow_dag,
				&ctx,
				self.delivery.clone(),
				buffer.clone(),
			)
		});

		match result {
			Ok(()) => {
				if state.carry_lease.is_none() {
					match self.engine.multi().acquire_current_snapshot_lease() {
						Ok((_, lease)) => state.carry_lease = Some(lease),
						Err(e) => {
							state.flow_engine.remove_flow(flow_id);
							reply(Err(e));
							return;
						}
					}
				}
				let gate = match self
					.engine
					.multi()
					.begin_query(self.engine.multi().generate_transaction_id())
				{
					Ok(query) => query.version(),
					Err(e) => {
						state.flow_engine.remove_flow(flow_id);
						reply(Err(e));
						return;
					}
				};
				state.flows.insert(
					flow_id,
					EphemeralSubscriptionFlowState::new(
						ctx.id,
						gate,
						ctx.identity,
						ctx.rows.hydrate.is_some(),
						ctx.partitions.clone(),
						buffer,
					),
				);
				reply(Ok(()));
			}
			Err(e) => reply(Err(e)),
		}
	}

	fn handle_unregister(
		&self,
		state: &mut EphemeralSubscriptionWorkerState,
		flow_id: FlowId,
		reply: Box<dyn FnOnce() + Send>,
	) {
		state.flows.remove(&flow_id);
		state.flow_engine.remove_flow(flow_id);
		reply();
	}

	fn handle_discard(&self, state: &mut EphemeralSubscriptionWorkerState, flow_ids: Vec<FlowId>) {
		for flow_id in flow_ids {
			if let Some(sub_id) = state.flows.get(&flow_id).map(|flow_state| flow_state.id) {
				self.discard_flow(state, sub_id, flow_id);
			}
		}
	}

	fn handle_terminate(&self, state: &mut EphemeralSubscriptionWorkerState, done: WorkerDone) {
		let flow_ids: Vec<FlowId> = state.flows.keys().copied().collect();
		for flow_id in flow_ids {
			state.flows.remove(&flow_id);
			state.flow_engine.remove_flow(flow_id);
		}
		state.carry_lease = None;
		done.complete(Ok(()));
	}
}
