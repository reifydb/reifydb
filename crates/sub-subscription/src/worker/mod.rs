// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	sync::Arc,
};

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::{key::encoded::EncodedKey, row::bytes::EncodedBytes};
use reifydb_core::{
	common::CommitVersion,
	flow::dag::FlowDag,
	interface::{
		catalog::{flow::FlowId, id::subscription::SubscriptionId, object::ObjectId},
		change::Change,
	},
};
use reifydb_engine::{
	engine::StandardEngine,
	subscription::{HydrateError, HydrateOutcome, SubscriptionContext},
};
use reifydb_flow_async::engine::FlowEngineInner;
use reifydb_runtime::{
	actor::{
		context::Context,
		system::ActorConfig,
		traits::{Actor, Directive},
	},
	sync::mutex::Mutex,
};
use reifydb_transaction::{multi::lease::VersionLeaseGuard, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	value::{identity::IdentityId, partition::ScanPartitions, subscription::hydration_rows::HydrationRows},
};
use tracing::error;

use crate::{
	consumer::WorkerDone, delivery::DeliveryBuffer, store::SubscriptionStore,
	subsystem::registration::register_ephemeral_flow,
};

mod dispatch;
mod hydrate;

pub type SubscriptionEngineFactory = Box<dyn FnOnce() -> FlowEngineInner + Send>;

pub(crate) fn worker_name(index: usize) -> String {
	format!("subscription-worker-{}", index)
}

pub enum SubscriptionWorkerMessage {
	Dispatch {
		to_version: CommitVersion,
		changes: Arc<Vec<Change>>,
		done: WorkerDone,
	},

	Register {
		flow_id: FlowId,
		flow_dag: FlowDag,
		ctx: SubscriptionContext,
		hydration_enabled: bool,
		reply: Box<dyn FnOnce(Result<(), ValueError>) + Send>,
	},

	Unregister {
		flow_id: FlowId,
		reply: Box<dyn FnOnce() + Send>,
	},

	Terminate {
		done: WorkerDone,
	},

	Hydrate {
		sub_id: SubscriptionId,
		flow_id: FlowId,
		identity: IdentityId,
		lease: VersionLeaseGuard,
		rows_max: HydrationRows,
		reply: Box<dyn FnOnce(Result<HydrateOutcome, HydrateError>) + Send>,
	},
}

struct SubscriptionFlowState {
	keyed_state: HashMap<EncodedKey, EncodedBytes>,
	gate: CommitVersion,
	identity: IdentityId,
	held: Option<Vec<Change>>,
	partitions: BTreeMap<ObjectId, ScanPartitions>,
}

impl SubscriptionFlowState {
	fn new(
		gate: CommitVersion,
		identity: IdentityId,
		hydration_enabled: bool,
		partitions: BTreeMap<ObjectId, ScanPartitions>,
	) -> Self {
		Self {
			keyed_state: HashMap::new(),
			gate,
			identity,
			held: hydration_enabled.then(Vec::new),
			partitions,
		}
	}
}

pub struct SubscriptionWorkerState {
	flow_engine: FlowEngineInner,
	flows: HashMap<FlowId, SubscriptionFlowState>,
	carry_lease: Option<VersionLeaseGuard>,
}

pub struct SubscriptionWorkerActor {
	engine: StandardEngine,
	catalog: Catalog,
	store: Arc<SubscriptionStore>,
	delivery: Arc<DeliveryBuffer>,
	engine_factory: Mutex<Option<SubscriptionEngineFactory>>,
}

impl SubscriptionWorkerActor {
	pub fn new<F>(
		engine_factory: F,
		engine: StandardEngine,
		catalog: Catalog,
		store: Arc<SubscriptionStore>,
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

impl Actor for SubscriptionWorkerActor {
	type State = SubscriptionWorkerState;
	type Message = SubscriptionWorkerMessage;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {
		let factory = self.engine_factory.lock().take();
		let flow_engine = factory.expect("SubscriptionWorkerActor::init called twice")();
		SubscriptionWorkerState {
			flow_engine,
			flows: HashMap::new(),
			carry_lease: None,
		}
	}

	fn handle(&self, state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		{
			match msg {
				SubscriptionWorkerMessage::Dispatch {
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
				SubscriptionWorkerMessage::Register {
					flow_id,
					flow_dag,
					ctx,
					hydration_enabled,
					reply,
				} => self.handle_register(state, flow_id, flow_dag, ctx, hydration_enabled, reply),
				SubscriptionWorkerMessage::Unregister {
					flow_id,
					reply,
				} => self.handle_unregister(state, flow_id, reply),
				SubscriptionWorkerMessage::Terminate {
					done,
				} => self.handle_terminate(state, done),
				SubscriptionWorkerMessage::Hydrate {
					sub_id,
					flow_id,
					identity,
					lease,
					rows_max,
					reply,
				} => {
					let outcome =
						self.run_hydrate(state, sub_id, flow_id, identity, lease, rows_max);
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

impl SubscriptionWorkerActor {
	fn handle_register(
		&self,
		state: &mut SubscriptionWorkerState,
		flow_id: FlowId,
		flow_dag: FlowDag,
		ctx: SubscriptionContext,
		hydration_enabled: bool,
		reply: Box<dyn FnOnce(Result<(), ValueError>) + Send>,
	) {
		if state.flows.contains_key(&flow_id) {
			reply(Ok(()));
			return;
		}

		let result = self.engine.begin_command(IdentityId::system()).and_then(|mut cmd| {
			let mut txn = Transaction::Command(&mut cmd);
			register_ephemeral_flow(
				&mut state.flow_engine,
				&self.catalog,
				&mut txn,
				flow_dag,
				&ctx,
				self.delivery.clone(),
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
					SubscriptionFlowState::new(
						gate,
						ctx.identity,
						hydration_enabled,
						ctx.partitions.clone(),
					),
				);
				reply(Ok(()));
			}
			Err(e) => reply(Err(e)),
		}
	}

	fn handle_unregister(
		&self,
		state: &mut SubscriptionWorkerState,
		flow_id: FlowId,
		reply: Box<dyn FnOnce() + Send>,
	) {
		state.flows.remove(&flow_id);
		state.flow_engine.remove_flow(flow_id);
		reply();
	}

	fn handle_terminate(&self, state: &mut SubscriptionWorkerState, done: WorkerDone) {
		let flow_ids: Vec<FlowId> = state.flows.keys().copied().collect();
		for flow_id in flow_ids {
			state.flows.remove(&flow_id);
			state.flow_engine.remove_flow(flow_id);
		}
		state.carry_lease = None;
		done.complete(Ok(()));
	}
}
