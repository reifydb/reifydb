// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, mem::take};

use reifydb_core::{actors::flow::FlowActorMessage, retry::RetryStrategy};
use reifydb_model::interface::catalog::{
	flow::{FlowId, FlowStatus, OperatorId},
	id::object::ViewId,
};
use reifydb_runtime::actor::{context::Context, mailbox::SendError};
use reifydb_store_operator::api::{Checkpoints, StateWrite};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::{duration::Duration, identity::IdentityId};
use reifydb_wal::lsn::Lsn;
use tracing::error;

use crate::control::{
	health::StallWatch,
	supervisor::{
		FLOW_STALL_CHECK_INTERVAL_MS, FLOW_STALL_TIMEOUT_MS, FlowSupervisor, FlowSupervisorMessage,
		SupervisorState, downstream_units, expect_sent_unless_stopping, flow_log_floor, reader_units,
	},
};

impl FlowSupervisor {
	pub(crate) fn handle_poisoned(
		&self,
		state: &mut SupervisorState,
		flows: Vec<FlowId>,
		reason: String,
		ctx: &Context<FlowSupervisorMessage>,
	) {
		if state.joining || state.stops_in_flight > 0 {
			state.held_poisons.push((flows, reason));
			return;
		}
		let catalog = self.engine.catalog();
		let stored = RetryStrategy::default().retry(self.engine.rng(), "flow poison", || {
			let mut txn = self.engine.begin_admin(IdentityId::system())?;
			for flow_id in &flows {
				catalog.poison_flow(&mut txn, *flow_id, reason.clone())?;
			}
			txn.commit()?;
			Ok(())
		});
		if let Err(e) = stored {
			panic!("flow supervisor cannot store the poison of flows {flows:?}: {e}");
		}
		let downstream = downstream_units(state, &flows);
		self.retire_poisoned(state, &flows, ctx);
		for (unit, view) in downstream {
			let reason = format!("upstream {} is poisoned", self.view_name(view));
			let sent = ctx.self_ref().send(FlowSupervisorMessage::Poisoned {
				flows: unit,
				reason,
			});
			expect_sent_unless_stopping(ctx, sent, || {
				format!("flow supervisor could not queue the downstream poison of view {}", view.0)
			});
		}
	}

	pub(crate) fn release_held_poisons(&self, state: &mut SupervisorState, ctx: &Context<FlowSupervisorMessage>) {
		for (flows, reason) in take(&mut state.held_poisons) {
			let mut units = state.units.values().map(|unit| unit.flow_ids());
			let flows = units.find(|ids| ids.iter().any(|id| flows.contains(id))).unwrap_or(flows);
			let sent = ctx.self_ref().send(FlowSupervisorMessage::Poisoned {
				flows: flows.clone(),
				reason,
			});
			expect_sent_unless_stopping(ctx, sent, || {
				format!("flow supervisor could not queue the held poison of flows {flows:?}")
			});
		}
	}

	pub(crate) fn poison_readers_of_poisoned(
		&self,
		state: &SupervisorState,
		flows: &[FlowId],
		ctx: &Context<FlowSupervisorMessage>,
	) {
		let graph = state.analyzer.get_dependency_graph();
		let catalog = self.engine.catalog();
		let mut query = self.engine.begin_query(IdentityId::system()).unwrap_or_else(|e| {
			panic!("flow supervisor cannot open a snapshot to check the upstreams of flows {flows:?}: {e}")
		});
		let mut readers: BTreeMap<FlowId, ViewId> = BTreeMap::new();
		for (view, view_readers) in graph.source_views.iter().chain(graph.lookup_views.iter()) {
			let joined: Vec<FlowId> =
				view_readers.iter().copied().filter(|reader| flows.contains(reader)).collect();
			if joined.is_empty() {
				continue;
			}
			let mut txn = Transaction::Query(&mut query);
			let found = catalog.find_view(&mut txn, *view).unwrap_or_else(|e| {
				panic!("view {} unreadable while checking its producer: {e}", view.0)
			});
			let Some(found) = found else {
				continue;
			};
			let producer = catalog
				.find_flow_by_name(&mut txn, found.namespace(), found.name())
				.unwrap_or_else(|e| panic!("producer of view {} unreadable: {e}", view.0));
			if !matches!(producer.map(|flow| flow.status), Some(FlowStatus::Poisoned { .. })) {
				continue;
			}
			for reader in joined {
				readers.entry(reader).or_insert(*view);
			}
		}
		drop(query);
		for (unit, view) in reader_units(state, readers) {
			let reason = format!("upstream {} is poisoned", self.view_name(view));
			let sent = ctx.self_ref().send(FlowSupervisorMessage::Poisoned {
				flows: unit,
				reason,
			});
			expect_sent_unless_stopping(ctx, sent, || {
				format!("flow supervisor could not queue the poison of the readers of view {}", view.0)
			});
		}
	}

	fn view_name(&self, view: ViewId) -> String {
		let mut query = self.engine.begin_query(IdentityId::system()).unwrap_or_else(|e| {
			panic!("flow supervisor cannot open a snapshot to name view {}: {e}", view.0)
		});
		let mut txn = Transaction::Query(&mut query);
		let catalog = self.engine.catalog();
		let found = catalog
			.find_view(&mut txn, view)
			.unwrap_or_else(|e| panic!("view {} unreadable while naming a poisoned upstream: {e}", view.0));
		let Some(found) = found else {
			return format!("view {}", view.0);
		};
		let namespace = catalog
			.find_namespace(&mut txn, found.namespace())
			.unwrap_or_else(|e| panic!("namespace of view {} unreadable: {e}", view.0));
		match namespace {
			Some(namespace) => format!("{}::{}", namespace.name(), found.name()),
			None => found.name().to_string(),
		}
	}

	fn retire_poisoned(&self, state: &mut SupervisorState, flows: &[FlowId], ctx: &Context<FlowSupervisorMessage>) {
		let Some(&head) = flows.first() else {
			return;
		};
		let operators = self.engine.operator_state();
		let mut query = self.engine.begin_query(IdentityId::system()).unwrap_or_else(|e| {
			panic!("flow supervisor cannot open a snapshot to retire flows {flows:?}: {e}")
		});
		let mut owned: Vec<OperatorId> = Vec::new();
		for flow_id in flows {
			match self.engine.catalog().find_flow_dag(&mut Transaction::Query(&mut query), *flow_id) {
				Ok(Some(dag)) => owned.extend(dag.state_ids()),
				Ok(None) => {}
				Err(e) => panic!("flow {} dag unreadable while retiring its poison: {e}", flow_id.0),
			}
		}
		drop(query);

		state.units.remove(&head);
		let drop_state = {
			let operators = operators.clone();
			let flows = flows.to_vec();
			move || {
				for operator in owned {
					if let Err(e) = operators.drop_operator(operator) {
						panic!(
							"operator {} state of poisoned flows {flows:?} could not be dropped: {e}",
							operator.0
						);
					}
				}
			}
		};
		self.engine.flow_writers().unregister_flow(head);
		match state.flows.remove(&head) {
			Some(handle) => {
				state.stops_in_flight += 1;
				let self_ref = ctx.self_ref().clone();
				let reply = Box::new(move || {
					drop_state();
					let _ = self_ref.send(FlowSupervisorMessage::Stopped);
				});
				let sent = handle.actor_ref().send(FlowActorMessage::Stop {
					delete_checkpoint: true,
					reply,
				});
				if let Err(SendError::Closed(unsent) | SendError::Full(unsent)) = sent {
					for flow_id in flows {
						if let Err(e) = operators.checkpoint_remove(*flow_id) {
							panic!(
								"flow {} checkpoint removal failed while retiring its poison: {e}",
								flow_id.0
							);
						}
						self.flow_tracker.remove(*flow_id);
					}
					if let FlowActorMessage::Stop {
						reply,
						..
					} = unsent
					{
						reply();
					}
				}
			}
			None => {
				for flow_id in flows {
					if let Err(e) = operators.checkpoint_remove(*flow_id) {
						panic!(
							"flow {} checkpoint removal failed while retiring its poison: {e}",
							flow_id.0
						);
					}
					self.flow_tracker.remove(*flow_id);
				}
				drop_state();
			}
		}
		for flow_id in flows {
			state.start_lsns.remove(flow_id);
			state.sources.remove(flow_id);
			state.owned_queues.remove(flow_id);
			state.stall_watches.remove(flow_id);
			self.health.clear(*flow_id);
			state.analyzer.remove(*flow_id);
		}
		self.publish_lineage(state);
	}

	pub(crate) fn advance_flow_log_floor(&self, state: &mut SupervisorState) {
		let operators = self.engine.operator_state();
		let (log_floor, waiting) = flow_log_floor(&operators, state.scan_lsn, take(&mut state.start_lsns));
		state.start_lsns = waiting;
		if log_floor > Lsn::new(0) {
			self.log_floor.advance(log_floor);
		}
	}

	pub(crate) fn handle_check_stalls(&self, state: &mut SupervisorState, ctx: &Context<FlowSupervisorMessage>) {
		ctx.schedule_once(Duration::from_milliseconds(FLOW_STALL_CHECK_INTERVAL_MS).unwrap(), || {
			FlowSupervisorMessage::CheckStalls
		});
		self.try_join(state, ctx);
		self.release_when_idle(state, ctx);
		let timeout = Duration::from_milliseconds(FLOW_STALL_TIMEOUT_MS).unwrap();
		let safe = self.queue.released_through().min(self.engine.done_until()).min(self.control.get());
		let positions = self.flow_tracker.all();
		let now = self.clock.now();
		for flow_id in state.flows.keys() {
			let Some(cursor) = positions.get(flow_id).copied() else {
				continue;
			};
			let watch = state
				.stall_watches
				.entry(*flow_id)
				.or_insert_with(|| StallWatch::new(*flow_id, cursor, timeout));
			let Some(stall) = watch.observe(&self.health, cursor, safe, now) else {
				continue;
			};
			error!(
				"flow {} has not advanced past version {} for {} while {} versions of input are available",
				flow_id.0, stall.cursor.0, timeout, stall.pending,
			);
		}
	}

	pub(crate) fn handle_wake_all(&self, state: &mut SupervisorState) {
		state.full_wake_armed = false;
		self.flow_tracker.wake_flows_now(state.flows.keys().copied());
	}
}
