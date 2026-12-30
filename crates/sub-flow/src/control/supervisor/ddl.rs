// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	sync::Arc,
};

use reifydb_core::{actors::flow::FlowActorMessage, interface::commit::CommitEntry};
use reifydb_model::{
	common::CommitVersion,
	flow::dag::FlowDag,
	interface::catalog::{flow::FlowId, object::ObjectId},
};
use reifydb_runtime::actor::context::Context;
use reifydb_store_operator::api::Checkpoints;
use reifydb_transaction::{multi::lease::VersionLeaseGuard, transaction::Transaction};
use reifydb_value::value::identity::IdentityId;
use reifydb_wal::lsn::Lsn;
use tracing::debug;

use crate::{
	commit::committer::{CommitterMessage, FlowSlice, SliceCommitReply},
	control::supervisor::{
		FlowStart, FlowSupervisor, FlowSupervisorMessage, PreparedFlow, RemoveDroppedGate, SupervisorState,
		expect_sent_unless_stopping, orphan::remove_view_keys, owned_queues_of, retire_flow, wake_sets,
	},
	discovery::{
		ddl::{DroppedView, extract_deleted_flow_ids, extract_dropped_views, extract_new_flows},
		routing::collapsing_flows,
	},
};

impl FlowSupervisor {
	pub(crate) fn process_ddl(
		&self,
		state: &mut SupervisorState,
		items: &[Arc<CommitEntry>],
		ctx: &Context<FlowSupervisorMessage>,
	) {
		let deleted = extract_deleted_flow_ids(items);
		let gate = RemoveDroppedGate::new(
			extract_dropped_views(&self.engine.catalog(), items),
			ctx.self_ref().clone(),
		);
		let operators = self.engine.operator_state();
		let mut changed = false;
		let mut lineage_dirty = false;
		let mut reforms: BTreeMap<FlowId, Vec<FlowId>> = BTreeMap::new();
		for unit in state.units.values_mut() {
			if deleted.contains(&unit.head) {
				continue;
			}
			let dropped: Vec<FlowId> = unit
				.members
				.iter()
				.map(|(member, _)| *member)
				.filter(|member| deleted.contains(member))
				.collect();
			if dropped.is_empty() {
				continue;
			}
			unit.members.retain(|(member, _)| !dropped.contains(member));
			reforms.insert(unit.head, dropped);
		}
		state.units.retain(|head, _| !deleted.contains(head));
		for (head, dropped) in &reforms {
			self.engine.flow_writers().unregister_flow(*head);
			let Some(handle) = state.flows.remove(head) else {
				continue;
			};
			state.stops_in_flight += 1;
			let self_ref = ctx.self_ref().clone();
			let (head, dropped) = (*head, dropped.clone());
			let stopped = gate.hold();
			let reply = Box::new(move || {
				stopped();
				let _ = self_ref.send(FlowSupervisorMessage::Reform {
					head,
					dropped,
				});
				let _ = self_ref.send(FlowSupervisorMessage::Stopped);
			});
			let sent = handle.actor_ref().send(FlowActorMessage::Stop {
				delete_checkpoint: false,
				reply,
			});
			expect_sent_unless_stopping(ctx, sent, || {
				format!("unit {} stopped before it could be re-formed", head.0)
			});
			changed = true;
		}
		let reformed: BTreeSet<FlowId> = reforms.values().flatten().copied().collect();
		for flow_id in &deleted {
			if reformed.contains(flow_id) {
				state.sources.remove(flow_id);
				state.owned_queues.remove(flow_id);
				state.stall_watches.remove(flow_id);
				self.health.clear(*flow_id);
				state.analyzer.remove(*flow_id);
				lineage_dirty = true;
				continue;
			}
			let stopped = gate.hold();
			let reply: Box<dyn FnOnce() + Send> = if state.flows.contains_key(flow_id) {
				state.stops_in_flight += 1;
				let self_ref = ctx.self_ref().clone();
				Box::new(move || {
					stopped();
					let _ = self_ref.send(FlowSupervisorMessage::Stopped);
				})
			} else {
				stopped
			};
			self.engine.flow_writers().unregister_flow(*flow_id);
			let retired =
				match retire_flow(&operators, &self.flow_tracker, &mut state.flows, *flow_id, reply) {
					Ok(retired) => retired,
					Err(e) => panic!("flow {} checkpoint removal failed: {e}", flow_id.0),
				};
			if retired {
				changed = true;
			}
			state.start_lsns.remove(flow_id);
			state.sources.remove(flow_id);
			state.owned_queues.remove(flow_id);
			state.stall_watches.remove(flow_id);
			self.health.clear(*flow_id);
			state.analyzer.remove(*flow_id);
			lineage_dirty = true;
		}
		gate.release();

		let mut to_spawn: Vec<(FlowDag, CommitVersion, Lsn, VersionLeaseGuard)> = Vec::new();
		for (flow_id, version, lsn) in extract_new_flows(items) {
			if deleted.contains(&flow_id) {
				continue;
			}
			if state.flows.contains_key(&flow_id) {
				continue;
			}
			let (flow, lease) = self.load_flow_at(flow_id, version);
			if self.is_transactional_flow(&flow) {
				continue;
			}
			let mut query = match self.engine.begin_query_at_version(&lease, IdentityId::system()) {
				Ok(q) => q,
				Err(e) => panic!(
					"flow supervisor cannot open create version {} of flow {}: {e}",
					version.0, flow_id.0
				),
			};
			let queues =
				owned_queues_of(&self.engine.catalog(), &mut Transaction::Query(&mut query), &flow);
			drop(query);
			state.owned_queues.insert(flow_id, queues);
			state.analyzer.add(flow.clone());
			lineage_dirty = true;
			to_spawn.push((flow, version, lsn, lease));
			changed = true;
		}

		if lineage_dirty {
			self.publish_lineage(state);
		}

		let registered: BTreeSet<FlowId> =
			state.flows.keys().copied().chain(to_spawn.iter().map(|(f, _, _, _)| f.id)).collect();
		let (closure, collapsing) = if changed || !to_spawn.is_empty() {
			let graph = state.analyzer.get_dependency_graph();
			(graph.upstream_closure(), collapsing_flows(graph))
		} else {
			(BTreeMap::new(), BTreeSet::new())
		};
		let joined: Vec<FlowId> = to_spawn.iter().map(|(flow, _, _, _)| flow.id).collect();
		let mut prepared: Vec<PreparedFlow> = Vec::with_capacity(to_spawn.len());
		for (flow, version, lsn, lease) in to_spawn {
			let flow_id = flow.id;
			let source_objects = self.compute_source_objects(state, flow_id, &registered);
			let completeness_objects = self.compute_completeness_objects(state, flow_id, &closure);
			state.sources.insert(flow_id, source_objects.clone());
			self.flow_tracker.set_source_objects(flow_id, source_objects.clone());
			self.publish_upstreams(state, flow_id, &collapsing);
			let pin = self.engine.operator_state().checkpoint_pin(version);
			prepared.push((
				flow,
				FlowStart::Backfill(version, lsn, lease, pin),
				source_objects,
				completeness_objects,
			));
		}
		for (flow, start, source_objects, completeness_objects) in prepared {
			let flow_id = flow.id;
			self.spawn_flow(state, flow, Vec::new(), source_objects, completeness_objects, start, ctx);
			debug!(flow_id = flow_id.0, "spawned new deferred flow actor");
		}
		if !joined.is_empty() {
			self.poison_readers_of_poisoned(state, &joined, ctx);
		}

		if changed {
			let registered: BTreeSet<FlowId> = state.flows.keys().copied().collect();
			let flow_ids: Vec<FlowId> = state.flows.keys().copied().collect();
			for flow_id in flow_ids {
				let source_objects = self.compute_source_objects(state, flow_id, &registered);
				let completeness_objects = self.compute_completeness_objects(state, flow_id, &closure);
				state.sources.insert(flow_id, source_objects.clone());
				self.flow_tracker.set_source_objects(flow_id, source_objects.clone());
				self.publish_routing(state, flow_id, &collapsing);
				if let Some(handle) = state.flows.get(&flow_id) {
					let _ = handle.actor_ref().send(FlowActorMessage::UpdateSources {
						source_objects,
						completeness_objects,
					});
				}
			}
		}

		if lineage_dirty || changed {
			state.wake_sets = wake_sets(&state.sources, &self.flow_tracker);
		}
	}

	pub(crate) fn handle_reform(
		&self,
		state: &mut SupervisorState,
		head: FlowId,
		dropped: Vec<FlowId>,
		ctx: &Context<FlowSupervisorMessage>,
	) {
		let mut slice = FlowSlice::empty();
		slice.checkpoint_deletes.extend(dropped);
		let reply: SliceCommitReply = Box::new(|_| {});
		let _ = self.committers[head.0 as usize % self.committers.len()].send(CommitterMessage::Slice {
			slice,
			reply,
		});
		if state.units.get(&head).is_some_and(|unit| unit.members.is_empty()) {
			state.units.remove(&head);
			self.flow_tracker.clear_unit(head);
		}
		self.respawn(state, head, ctx);
		state.wake_sets = wake_sets(&state.sources, &self.flow_tracker);
		debug!(flow_id = head.0, "re-formed a fused unit after a member was dropped");
	}

	pub(crate) fn handle_stopped(&self, state: &mut SupervisorState, ctx: &Context<FlowSupervisorMessage>) {
		if state.stops_in_flight == 0 {
			panic!("flow supervisor got a stop reply while it counts no stop in flight");
		}
		state.stops_in_flight -= 1;
		if state.stops_in_flight == 0 {
			self.release_held_poisons(state, ctx);
			let _ = ctx.self_ref().send(FlowSupervisorMessage::Wake);
		}
	}

	pub(crate) fn handle_remove_dropped(&self, dropped: Vec<DroppedView>) {
		let ids: Vec<u64> = dropped.iter().map(|item| item.view.0).collect();
		let mut txn = self.engine.begin_command(IdentityId::system()).unwrap_or_else(|e| {
			panic!("flow supervisor cannot open a transaction to clean up dropped views {ids:?}: {e}")
		});
		for item in &dropped {
			remove_view_keys(&mut txn, item.view, item.queue).unwrap_or_else(|e| {
				panic!("flow supervisor cannot clean up dropped view {}: {e}", item.view.0)
			});
			self.substrate.output_watermarks.remove(ObjectId::View(item.view));
		}
		if let Err(e) = txn.commit() {
			panic!("flow supervisor cannot commit the cleanup of dropped views {ids:?}: {e}");
		}
	}
}
