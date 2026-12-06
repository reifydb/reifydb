// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	sync::Arc,
};

use reifydb_core::{
	common::{CommitVersion, SourceVersion},
	flow::{dag::FlowDag, operator::OperatorDef},
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			flow::FlowId,
			id::object::ViewId,
			object::ObjectId,
			view::ViewKind,
		},
		commit::CommitEntry,
		operator::FlowCheckpoint,
	},
};
use reifydb_engine::lift::entry_changed_objects;
use reifydb_runtime::actor::context::Context;
use reifydb_transaction::{multi::lease::VersionLeaseGuard, transaction::Transaction};
use reifydb_value::value::{duration::Duration, identity::IdentityId};

use crate::{
	control::{
		actor::{FlowActor, FlowActorParams},
		supervisor::{
			FLOW_RETRY_BACKOFF_MS, FLOW_RETRY_LIMIT, FlowStart, FlowSupervisor, FlowSupervisorMessage,
			SupervisorState, queues_at_spawn,
		},
	},
	discovery::routing,
	progress::tracker::{FlowWaker, FoldShape},
};

impl FlowSupervisor {
	pub(crate) fn load_flow_at(&self, flow_id: FlowId, version: CommitVersion) -> (FlowDag, VersionLeaseGuard) {
		let lease = match self.engine.acquire_version_lease(version) {
			Ok(lease) => lease,
			Err(e) if e.0.code == "TXN_012" => panic!(
				"flow supervisor could not lease create version {} of flow {} under its scan lease: {e}",
				version.0, flow_id.0
			),
			Err(e) => panic!(
				"flow supervisor cannot lease create version {} of flow {}: {e}",
				version.0, flow_id.0
			),
		};
		let mut query = match self.engine.begin_query_at_version(&lease, IdentityId::system()) {
			Ok(q) => q,
			Err(e) => panic!(
				"flow supervisor cannot open create version {} of flow {}: {e}",
				version.0, flow_id.0
			),
		};
		match self.engine.catalog().get_flow_dag(&mut Transaction::Query(&mut query), flow_id) {
			Ok(loaded) => (loaded, lease),
			Err(e) => panic!("flow {} unreadable at its create version {}: {e}", flow_id.0, version.0),
		}
	}

	pub(crate) fn is_transactional_flow(&self, flow: &FlowDag) -> bool {
		flow.sink_views().any(|view| {
			self.engine
				.catalog()
				.cache()
				.find_view(view)
				.is_some_and(|def| def.kind() == ViewKind::Transactional)
		})
	}

	pub(crate) fn publish_lineage(&self, state: &SupervisorState) {
		self.view_lineage.publish(state.analyzer.get_dependency_graph().upstream_closure());
	}

	pub(crate) fn compute_completeness_objects(
		&self,
		state: &SupervisorState,
		flow_id: FlowId,
		closure: &BTreeMap<ViewId, BTreeSet<ObjectId>>,
	) -> Option<Arc<BTreeSet<u64>>> {
		let graph = state.analyzer.get_dependency_graph();
		routing::flow_completeness_objects(graph, flow_id, closure).map(Arc::new)
	}

	pub(crate) fn compute_source_objects(
		&self,
		state: &SupervisorState,
		flow_id: FlowId,
		registered: &BTreeSet<FlowId>,
	) -> Arc<BTreeSet<ObjectId>> {
		let graph = state.analyzer.get_dependency_graph();
		let is_registered = |f: FlowId| registered.contains(&f);
		let view_kind = |view_id| self.engine.catalog().cache().find_view(view_id).map(|v| v.kind());
		Arc::new(routing::flow_source_objects(graph, flow_id, &is_registered, &view_kind))
	}

	pub(crate) fn form_units(
		&self,
		state: &SupervisorState,
		to_spawn: &[(FlowDag, Option<FlowCheckpoint>)],
	) -> Vec<routing::FusedUnit> {
		let graph = state.analyzer.get_dependency_graph();
		let view_kind = |view_id| self.engine.catalog().cache().find_view(view_id).map(|v| v.kind());
		let starts: BTreeMap<FlowId, Option<CommitVersion>> =
			to_spawn.iter().map(|(flow, checkpoint)| (flow.id, checkpoint.map(|at| at.version))).collect();
		let ringbuffer: BTreeSet<FlowId> = to_spawn
			.iter()
			.filter(|(flow, _)| {
				flow.get_operator_ids().any(|id| {
					flow.get_operator(&id).is_some_and(|node| {
						matches!(node.ty, OperatorDef::SinkRingBufferView { .. })
					})
				})
			})
			.map(|(flow, _)| flow.id)
			.collect();
		let candidates: BTreeSet<FlowId> = starts.keys().copied().collect();
		routing::fused_units(graph, &candidates, &view_kind, &|flow| ringbuffer.contains(&flow))
			.into_iter()
			.filter(|unit| {
				let head = starts.get(&unit.head).copied().flatten();
				unit.members.iter().all(|(member, _)| {
					let start = starts.get(member).copied().flatten();
					start == head
						|| matches!((head, start), (Some(head), Some(start)) if start >= head)
				})
			})
			.collect()
	}

	pub(crate) fn publish_routing(&self, state: &SupervisorState, flow_id: FlowId) {
		let Some(unit) = state.units.get(&flow_id) else {
			self.publish_upstreams(state, flow_id);
			return;
		};
		let graph = state.analyzer.get_dependency_graph();
		let view_kind = |view_id| self.engine.catalog().cache().find_view(view_id).map(|v| v.kind());
		self.flow_tracker.set_upstreams(unit.head, routing::unit_upstreams(graph, unit, &view_kind));
		self.flow_tracker.set_lookup_producers(unit.head, routing::unit_lookup_producers(graph, unit));
		self.flow_tracker.set_unit(unit.head, unit.head);
		let shape = match routing::unit_collapses(&routing::collapsing_flows(graph), unit) {
			true => FoldShape::Collapsed,
			false => FoldShape::PerSource,
		};
		self.flow_tracker.set_fold_shape(unit.flow_ids(), shape);
		for (member, _) in &unit.members {
			self.flow_tracker.set_unit(*member, unit.head);
			self.flow_tracker.set_upstreams(*member, Default::default());
			self.flow_tracker.set_lookup_producers(*member, BTreeMap::new());
		}
	}

	pub(crate) fn spawn_flow(
		&self,
		state: &mut SupervisorState,
		flow: FlowDag,
		members: Vec<(FlowDag, ViewId)>,
		source_objects: Arc<BTreeSet<ObjectId>>,
		completeness_objects: Option<Arc<BTreeSet<u64>>>,
		start: FlowStart,
		ctx: &Context<FlowSupervisorMessage>,
	) {
		let flow_id = flow.id;
		let (cursor, cursor_lsn) = match &start {
			FlowStart::Resume(checkpoint) => (checkpoint.version, checkpoint.lsn),
			FlowStart::Backfill(_, lsn, ..) => {
				state.start_lsns.insert(flow_id, *lsn);
				(CommitVersion::BEFORE_FIRST, *lsn)
			}
		};

		self.flow_tracker.update_committed(flow_id, cursor, self.engine.done_until(), SourceVersion(cursor.0));
		for (member, _) in &members {
			self.flow_tracker.update_committed(
				member.id,
				cursor,
				self.engine.done_until(),
				SourceVersion(cursor.0),
			);
		}
		let member_ids: Vec<FlowId> = members.iter().map(|(member, _)| member.id).collect();
		let queues = queues_at_spawn(&state.owned_queues, flow_id, &member_ids);
		let sink_views: Vec<ViewId> =
			flow.sink_views().chain(members.iter().flat_map(|(member, _)| member.sink_views())).collect();
		let name = match members.is_empty() {
			true => format!("flow-{}", flow_id.0),
			false => format!("unit-{}", flow_id.0),
		};
		let params = FlowActorParams {
			engine: self.engine.clone(),
			supervisor: ctx.self_ref().clone(),
			committer: self.committers[flow_id.0 as usize % self.committers.len()].clone(),
			terminal_committer: self.terminal_committers
				[flow_id.0 as usize % self.terminal_committers.len()]
			.clone(),
			queue: self.queue.clone(),
			loader: self.loader.clone(),
			control: self.control.clone(),
			custom_operators: self.custom_operators.clone(),
			substrate: self.substrate.clone(),
			operator_metrics: self.operator_metrics.clone(),
			clock: self.clock.clone(),
			health: self.health.clone(),
			flow_tracker: self.flow_tracker.clone(),
			flow,
			members,
			source_objects,
			completeness_objects,
			cursor,
			cursor_lsn,
			pull_batch_bytes: self.pull_batch_bytes,
			load_batch_bytes: self.load_batch_bytes,
			checkpoint_lag: self.checkpoint_lag,
			checkpoint_max_age: self.checkpoint_max_age,
			retry_limit: FLOW_RETRY_LIMIT,
			retry_backoff: Duration::from_milliseconds(FLOW_RETRY_BACKOFF_MS as i64).unwrap(),
			wake_coalesce: self.engine.catalog().get_config_duration(ConfigKey::FlowWakeCoalesce),
			batch_size: self.engine.catalog().get_config_uint16(ConfigKey::FlowActorBatchSize) as usize,
		};
		let actor = match start {
			FlowStart::Resume(_) => FlowActor::new(params),
			FlowStart::Backfill(version, _, lease, pin) => {
				FlowActor::backfilling(params, (version, lease, pin))
			}
		}
		.with_markers(self.markers.clone())
		.with_owned_queues(queues);
		let pending = actor.wake_pending();
		let handle = self.spawner.spawn_flow(&name, actor);
		let waker = FlowWaker::new(handle.actor_ref().clone(), pending, self.clock.clone())
			.with_coalesce(self.engine.catalog().get_config_duration(ConfigKey::FlowWakeCoalesce));
		for member in member_ids {
			self.flow_tracker.set_waker(member, waker.clone());
		}
		self.flow_tracker.set_waker(flow_id, waker);
		for view in sink_views {
			self.engine.flow_writers().register(view, flow_id, handle.actor_ref().clone());
		}
		state.flows.insert(flow_id, handle);
	}

	pub(crate) fn publish_upstreams(&self, state: &SupervisorState, flow_id: FlowId) {
		let graph = state.analyzer.get_dependency_graph();
		let view_kind = |view_id| self.engine.catalog().cache().find_view(view_id).map(|v| v.kind());
		self.flow_tracker.set_upstreams(flow_id, routing::flow_upstreams(graph, flow_id, &view_kind));
		self.flow_tracker.set_lookup_producers(flow_id, routing::lookup_producers(graph, flow_id));
		let shape = match routing::collapsing_flows(graph).contains(&flow_id) {
			true => FoldShape::Collapsed,
			false => FoldShape::PerSource,
		};
		self.flow_tracker.set_fold_shape([flow_id], shape);
	}

	pub(crate) fn update_tracker(&self, entries: &[Arc<CommitEntry>]) -> BTreeSet<ObjectId> {
		let mut changed = BTreeSet::new();
		for entry in entries {
			for &object in entry_changed_objects(entry) {
				self.tracker.update(object, entry.version.commit);
				changed.insert(object);
			}
		}
		changed
	}
}
