// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	iter::once,
	sync::{
		Arc,
		atomic::{AtomicUsize, Ordering},
	},
};

use reifydb_core::{actors::flow::FlowActorMessage, interface::operator::FlowCheckpoint};
use reifydb_engine::lift::entry_changed_objects;
use reifydb_model::{
	common::{CommitVersion, SourceVersion},
	flow::dag::FlowDag,
	interface::catalog::{flow::FlowId, id::object::ViewId, object::ObjectId},
};
use reifydb_runtime::actor::context::Context;
use reifydb_store_operator::{api::Checkpoints, store::OperatorStore};
use reifydb_value::byte_size::ByteSize;
use tracing::debug;

use crate::{
	commit::committer::{CommitterMessage, FlowSlice, SliceCommitReply},
	control::supervisor::{
		FlowStart, FlowSupervisor, FlowSupervisorMessage, LOOKUP_HISTORY_BATCH_BYTES, SupervisorState,
		expect_sent_unless_stopping, stored_checkpoint, wake_sets,
	},
	discovery::routing,
	progress::tracker::FlowPositionTracker,
};

pub(crate) fn joiner_has_read_head(
	operators: &OperatorStore,
	tracker: &FlowPositionTracker,
	head: FlowId,
	joiner: FlowId,
) -> bool {
	let (Some(head_at), Some(joiner_at)) =
		(stored_checkpoint(operators, head), stored_checkpoint(operators, joiner))
	else {
		return false;
	};
	joiner_at.version >= head_at.version
		&& tracker.last_tick_output(head).is_none_or(|tick| joiner_at.version.0 >= tick.0)
}

pub(crate) fn joined_checkpoints(
	operators: &OperatorStore,
	head: FlowId,
	joiners: &[(FlowId, ViewId)],
) -> Vec<(FlowId, FlowCheckpoint)> {
	joiners.iter()
		.map(|(member, _)| {
			let stored = stored_checkpoint(operators, *member).unwrap_or_else(|| {
				panic!("flow {} joins unit {} without a checkpoint", member.0, head.0)
			});
			let recorded = FlowCheckpoint {
				head: Some(head),
				..stored
			};
			(*member, recorded)
		})
		.collect()
}

pub(crate) fn hold_joins_until_read(
	tracker: &FlowPositionTracker,
	resumed: &[(FlowId, FlowCheckpoint)],
	at: CommitVersion,
) {
	for (flow_id, _) in resumed {
		tracker.record_tick_output(*flow_id, SourceVersion(at.0));
	}
}

impl FlowSupervisor {
	fn record_join(&self, head: FlowId, joiners: &[(FlowId, ViewId)], ctx: &Context<FlowSupervisorMessage>) {
		let mut slice = FlowSlice::empty();
		slice.checkpoints = joined_checkpoints(&self.engine.operator_state(), head, joiners);
		let self_ref = ctx.self_ref().clone();
		let joiners = joiners.to_vec();
		let reply: SliceCommitReply = Box::new(move |result| {
			if let Err(e) = result {
				panic!("the join of unit {} could not be recorded: {e}", head.0);
			}
			let _ = self_ref.send(FlowSupervisorMessage::JoinRecorded {
				head,
				joiners,
			});
		});
		let sent = self.committers[head.0 as usize % self.committers.len()].send(CommitterMessage::Slice {
			slice,
			reply,
		});
		if sent.is_err() && !ctx.is_cancelled() {
			panic!("the join of unit {} could not be recorded: its committer is stopped", head.0);
		}
	}

	pub(crate) fn try_join(&self, state: &mut SupervisorState, ctx: &Context<FlowSupervisorMessage>) {
		if state.joining {
			return;
		}
		let graph = state.analyzer.get_dependency_graph();
		let view_kind = |view_id| self.engine.catalog().cache().find_view(view_id).map(|v| v.kind());
		let mut candidates: BTreeSet<FlowId> = state.flows.keys().copied().collect();
		for unit in state.units.values() {
			candidates.extend(unit.members.iter().map(|(member, _)| *member));
		}
		let operators = self.engine.operator_state();
		for unit in routing::fused_units(graph, &candidates, &view_kind) {
			if !state.flows.contains_key(&unit.head) {
				continue;
			}
			let current = state.units.get(&unit.head).map_or(0, |current| current.members.len());
			let fused = state
				.units
				.get(&unit.head)
				.map(|current| current.members.as_slice())
				.unwrap_or_default();
			if unit.members.len() <= current || unit.members[..current] != *fused {
				continue;
			}
			let joiners = unit.members[current..].to_vec();
			if !joiners.iter().all(|(member, _)| {
				state.flows.contains_key(member) && !state.units.contains_key(member)
			}) {
				continue;
			}
			if stored_checkpoint(&operators, unit.head).is_none() {
				continue;
			}
			let lagging: Vec<FlowId> = joiners
				.iter()
				.map(|(member, _)| *member)
				.filter(|member| {
					!joiner_has_read_head(&operators, &self.flow_tracker, unit.head, *member)
				})
				.collect();
			if !lagging.is_empty() {
				for member in lagging {
					let self_ref = ctx.self_ref().clone();
					let reply = Box::new(move || {
						let _ = self_ref.send(FlowSupervisorMessage::TryJoin);
					});
					let handle = state.flows.get(&member).expect("a lagging joiner is running");
					let sent = handle.actor_ref().send(FlowActorMessage::CheckpointNow {
						reply,
					});
					expect_sent_unless_stopping(ctx, sent, || {
						format!(
							"flow {} stopped before it could checkpoint for unit {}",
							member.0, unit.head.0
						)
					});
				}
				continue;
			}
			self.stop_for_join(state, ctx, unit.head, joiners);
			return;
		}
	}

	fn stop_for_join(
		&self,
		state: &mut SupervisorState,
		ctx: &Context<FlowSupervisorMessage>,
		head: FlowId,
		joiners: Vec<(FlowId, ViewId)>,
	) {
		state.joining = true;
		let flows: Vec<FlowId> = once(head).chain(joiners.iter().map(|(member, _)| *member)).collect();
		let left = Arc::new(AtomicUsize::new(flows.len()));
		for flow_id in flows {
			self.engine.flow_writers().unregister_flow(flow_id);
			let handle = state.flows.remove(&flow_id).expect("a flow about to join is running");
			let left = left.clone();
			let self_ref = ctx.self_ref().clone();
			let joiners = joiners.clone();
			let reply = Box::new(move || {
				if left.fetch_sub(1, Ordering::AcqRel) == 1 {
					let _ = self_ref.send(FlowSupervisorMessage::Join {
						head,
						joiners,
					});
				}
			});
			let sent = handle.actor_ref().send(FlowActorMessage::Stop {
				delete_checkpoint: false,
				reply,
			});
			expect_sent_unless_stopping(ctx, sent, || {
				format!("flow {} stopped before it could join unit {}", flow_id.0, head.0)
			});
		}
	}

	pub(crate) fn handle_join(
		&self,
		state: &mut SupervisorState,
		head: FlowId,
		joiners: Vec<(FlowId, ViewId)>,
		ctx: &Context<FlowSupervisorMessage>,
	) {
		let operators = self.engine.operator_state();
		let known = |flow_id: FlowId| {
			self.engine.catalog().cache().find_flow(flow_id).is_some()
				&& state.analyzer.flows().iter().any(|flow| flow.id == flow_id)
		};
		let fused = known(head)
			&& joiners.iter().all(|(member, _)| {
				known(*member) && joiner_has_read_head(&operators, &self.flow_tracker, head, *member)
			});
		if fused {
			self.record_join(head, &joiners, ctx);
			return;
		}
		state.joining = false;
		self.respawn(state, head, ctx);
		for (member, _) in &joiners {
			self.respawn(state, *member, ctx);
		}
		state.wake_sets = wake_sets(&state.sources, &self.flow_tracker);
		self.release_held_poisons(state, ctx);
		let _ = ctx.self_ref().send(FlowSupervisorMessage::Wake);
		debug!(flow_id = head.0, fused, "a join attempt finished");
	}

	pub(crate) fn handle_join_recorded(
		&self,
		state: &mut SupervisorState,
		head: FlowId,
		joiners: Vec<(FlowId, ViewId)>,
		ctx: &Context<FlowSupervisorMessage>,
	) {
		state.joining = false;
		for (member, _) in &joiners {
			state.sources.insert(*member, Arc::new(BTreeSet::new()));
		}
		state.units
			.entry(head)
			.or_insert_with(|| routing::FusedUnit {
				head,
				members: Vec::new(),
			})
			.members
			.extend(joiners);
		self.respawn(state, head, ctx);
		state.wake_sets = wake_sets(&state.sources, &self.flow_tracker);
		self.release_held_poisons(state, ctx);
		let _ = ctx.self_ref().send(FlowSupervisorMessage::Wake);
		debug!(flow_id = head.0, fused = true, "a join attempt finished");
	}

	pub(crate) fn respawn(
		&self,
		state: &mut SupervisorState,
		flow_id: FlowId,
		ctx: &Context<FlowSupervisorMessage>,
	) {
		if self.engine.catalog().cache().find_flow(flow_id).is_none() {
			return;
		}
		let Some(flow) = state.analyzer.flows().iter().find(|flow| flow.id == flow_id).cloned() else {
			return;
		};
		let members: Vec<(FlowDag, ViewId)> = state
			.units
			.get(&flow_id)
			.map(|unit| {
				unit.members
					.iter()
					.filter(|(member, _)| {
						self.engine.catalog().cache().find_flow(*member).is_some()
					})
					.filter_map(|(member, view)| {
						state.analyzer
							.flows()
							.iter()
							.find(|flow| flow.id == *member)
							.cloned()
							.map(|dag| (dag, *view))
					})
					.collect()
			})
			.unwrap_or_default();
		let start = match stored_checkpoint(&self.engine.operator_state(), flow_id) {
			Some(checkpoint) => FlowStart::Resume(checkpoint),
			None => {
				let version = self.engine.done_until();
				let (_, lease) = self.load_flow_at(flow_id, version);
				FlowStart::Backfill(
					version,
					state.scan_lsn,
					lease,
					self.engine.operator_state().checkpoint_pin(version),
				)
			}
		};
		let closure = state.analyzer.get_dependency_graph().upstream_closure();
		let source_objects = state.sources.get(&flow_id).cloned().unwrap_or_default();
		let completeness_objects = self.compute_completeness_objects(state, flow_id, &closure);
		let collapsing = routing::collapsing_flows(state.analyzer.get_dependency_graph());
		self.publish_routing(state, flow_id, &collapsing);
		self.spawn_flow(state, flow, members, source_objects, completeness_objects, start, ctx);
	}

	pub(crate) fn restore_lookup_history(&self, resumed: &[(FlowId, FlowCheckpoint)]) {
		let mut producers: BTreeMap<ViewId, FlowId> = BTreeMap::new();
		let mut after: Option<FlowCheckpoint> = None;
		for (flow_id, checkpoint) in resumed {
			let looked_up = self.flow_tracker.lookup_producers_of(*flow_id);
			if looked_up.is_empty() {
				continue;
			}
			producers.extend(looked_up);
			if after.is_none_or(|held| checkpoint.version < held.version) {
				after = Some(*checkpoint);
			}
		}
		let Some(after) = after else {
			return;
		};
		for producer in producers.values() {
			self.flow_tracker.restore_completion(*producer, after.version, SourceVersion(0));
		}
		let up_to = self.engine.done_until();
		let mut position = (after.version, after.lsn);
		while position.0 < up_to {
			let loaded = self
				.log
				.read(position, up_to, ByteSize::from_bytes(LOOKUP_HISTORY_BATCH_BYTES))
				.unwrap_or_else(|e| panic!("lookup history unreadable from {}: {e}", position.0.0));
			for entry in &loaded.entries {
				for object in entry_changed_objects(entry) {
					if let ObjectId::View(view) = object
						&& let Some(producer) = producers.get(view)
					{
						self.flow_tracker.restore_completion_at(*producer, entry);
					}
				}
				position.1 = entry.lsn.max(position.1);
			}
			position.0 = loaded.advance_to;
			if !loaded.more {
				break;
			}
		}
	}
}
