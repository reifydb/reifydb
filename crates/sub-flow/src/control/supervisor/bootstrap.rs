// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	sync::Arc,
};

use reifydb_core::interface::operator::FlowCheckpoint;
use reifydb_flow_async::transaction::output_watermark::Published;
use reifydb_model::{
	common::CommitVersion,
	flow::dag::FlowDag,
	interface::catalog::{
		flow::{FlowId, FlowStatus, OperatorId},
		id::object::ViewId,
	},
	key::output_watermark::OutputWatermarkKey,
};
use reifydb_runtime::{actor::context::Context, context::transaction::TransactionContext};
use reifydb_store_operator::api::Checkpoints;
use reifydb_transaction::{
	multi::lease::VersionLeaseGuard,
	transaction::Transaction,
	watermark::store::{hydrate, sweep},
};
use reifydb_value::value::identity::IdentityId;
use reifydb_wal::lsn::Lsn;
use tracing::debug;

use crate::{
	control::supervisor::{
		FlowStart, FlowSupervisor, FlowSupervisorMessage, PreparedFlow, SupervisorState,
		join::hold_joins_until_read,
		orphan::{remove_orphan_checkpoints, remove_orphan_operators, remove_orphan_view_keys},
		owned_queues_of, stored_checkpoint, wake_sets,
	},
	discovery::routing::collapsing_flows,
};

impl FlowSupervisor {
	pub(crate) fn handle_bootstrap(
		&self,
		state: &mut SupervisorState,
		ctx: &Context<FlowSupervisorMessage>,
		scan_from: CommitVersion,
		scan_lease: VersionLeaseGuard,
	) {
		let self_ref = ctx.self_ref().clone();
		self.queue_position.adopt(scan_from, move || {
			let _ = self_ref.send(FlowSupervisorMessage::Wake);
		});
		let mut query = match self.engine.begin_query_at_version(&scan_lease, IdentityId::system()) {
			Ok(q) => q,
			Err(e) => panic!(
				"flow supervisor cannot open its bootstrap snapshot at version {}: {e}",
				scan_from.0
			),
		};

		let known: BTreeSet<FlowId> =
			match self.engine.catalog().list_flows_all(&mut Transaction::Query(&mut query)) {
				Ok(listed) => listed
					.into_iter()
					.filter(|flow| flow.status == FlowStatus::Active)
					.map(|flow| flow.id)
					.collect(),
				Err(e) => panic!("flow supervisor cannot list flows at bootstrap: {e}"),
			};

		let operators = self.engine.operator_state();
		let mut to_spawn: Vec<(FlowDag, Option<FlowCheckpoint>)> = Vec::new();
		let mut owned: BTreeSet<OperatorId> = BTreeSet::new();
		for &flow_id in &known {
			let flow = match self
				.engine
				.catalog()
				.get_flow_dag(&mut Transaction::Query(&mut query), flow_id)
			{
				Ok(flow) => flow,
				Err(e) => panic!(
					"flow {} unreadable at bootstrap snapshot {}: {e}",
					flow_id.0, scan_from.0
				),
			};
			owned.extend(flow.state_ids());
			if self.is_transactional_flow(&flow) {
				continue;
			}
			let queues =
				owned_queues_of(&self.engine.catalog(), &mut Transaction::Query(&mut query), &flow);
			state.owned_queues.insert(flow_id, queues);
			state.analyzer.add(flow.clone());
			let checkpoint = stored_checkpoint(&operators, flow_id);
			to_spawn.push((flow, checkpoint));
		}

		if let Err(e) = remove_orphan_checkpoints(&operators, &known) {
			panic!("flow supervisor cannot list flow checkpoints at bootstrap: {e}");
		}
		if let Err(e) = remove_orphan_operators(&operators, &owned) {
			panic!("flow supervisor cannot remove orphan operator state at bootstrap: {e}");
		}
		if let Err(e) = remove_orphan_view_keys(&self.engine) {
			panic!("flow supervisor cannot remove leftover view keys at bootstrap: {e}");
		}

		drop(query);
		self.publish_lineage(state);

		self.hydrate_output_watermarks();

		let scan_cursor = scan_from;
		let scan_lsn = self.log_floor.position().unwrap_or(Lsn::new(0));
		state.scan_cursor = scan_cursor;
		state.scan_lsn = scan_lsn;
		state.scan_lease = Some(scan_lease.clone());
		state.last_log_floor_at = self.clock.now();
		self.control.store(scan_cursor);

		let registered: BTreeSet<FlowId> = to_spawn.iter().map(|(f, _)| f.id).collect();
		let spawned: Vec<FlowId> = registered.iter().copied().collect();
		let resumed: Vec<(FlowId, FlowCheckpoint)> =
			to_spawn.iter().filter_map(|(flow, checkpoint)| checkpoint.map(|at| (flow.id, at))).collect();
		let units = self.form_units(state, &to_spawn);
		let closure = state.analyzer.get_dependency_graph().upstream_closure();
		let collapsing = collapsing_flows(state.analyzer.get_dependency_graph());
		let mut prepared: Vec<PreparedFlow> = Vec::with_capacity(to_spawn.len());
		for (flow, checkpoint) in to_spawn {
			let flow_id = flow.id;
			let source_objects = self.compute_source_objects(state, flow_id, &registered);
			let completeness_objects = self.compute_completeness_objects(state, flow_id, &closure);
			state.sources.insert(flow_id, source_objects.clone());
			self.flow_tracker.set_source_objects(flow_id, source_objects.clone());
			self.publish_upstreams(state, flow_id, &collapsing);
			let start = match checkpoint {
				Some(checkpoint) => FlowStart::Resume(checkpoint),
				None => FlowStart::Backfill(
					scan_from,
					scan_lsn,
					scan_lease.clone(),
					self.engine.operator_state().checkpoint_pin(scan_from),
				),
			};
			prepared.push((flow, start, source_objects, completeness_objects));
		}
		let member_of: BTreeMap<FlowId, FlowId> = units
			.iter()
			.flat_map(|unit| unit.members.iter().map(move |(member, _)| (*member, unit.head)))
			.collect();
		let mut member_flows: BTreeMap<FlowId, FlowDag> = BTreeMap::new();
		let mut heads: Vec<PreparedFlow> = Vec::new();
		for (flow, start, source_objects, completeness_objects) in prepared {
			if member_of.contains_key(&flow.id) {
				member_flows.insert(flow.id, flow);
			} else {
				heads.push((flow, start, source_objects, completeness_objects));
			}
		}
		for unit in &units {
			state.units.insert(unit.head, unit.clone());
			for (member, _) in &unit.members {
				state.sources.insert(*member, Arc::new(BTreeSet::new()));
			}
			self.publish_routing(state, unit.head, &collapsing);
		}
		self.restore_lookup_history(&resumed);
		hold_joins_until_read(&self.flow_tracker, &resumed, scan_from);
		for (flow, start, source_objects, completeness_objects) in heads {
			let flow_id = flow.id;
			let checkpoint = match &start {
				FlowStart::Resume(checkpoint) => Some(*checkpoint),
				FlowStart::Backfill(..) => None,
			};
			let members: Vec<(FlowDag, ViewId)> = state
				.units
				.get(&flow_id)
				.map(|unit| {
					unit.members
						.iter()
						.filter_map(|(member, view)| {
							member_flows.remove(member).map(|dag| (dag, *view))
						})
						.collect()
				})
				.unwrap_or_default();
			self.spawn_flow(state, flow, members, source_objects, completeness_objects, start, ctx);
			debug!(flow_id = flow_id.0, checkpoint = ?checkpoint, "spawned deferred flow actor");
		}
		if !spawned.is_empty() {
			self.poison_readers_of_poisoned(state, &spawned, ctx);
		}
		state.wake_sets = wake_sets(&state.sources, &self.flow_tracker);
		self.polled_through.store(scan_cursor);
	}

	fn hydrate_output_watermarks(&self) {
		let entries = hydrate::<OutputWatermarkKey, Published>(
			&Arc::new(TransactionContext::system(self.engine.runtime_context().clone())),
			&self.engine.single().read_store(),
		)
		.unwrap_or_else(|e| panic!("flow supervisor cannot hydrate output watermarks: {e}"));
		if !entries.is_empty() {
			debug!(count = entries.len(), "hydrated output watermarks");
		}
		self.substrate.output_watermarks.hydrate(entries);
	}

	pub(crate) fn handle_persist_output_watermarks(&self, ctx: &Context<FlowSupervisorMessage>) {
		sweep::<OutputWatermarkKey, Published>(
			&Arc::new(TransactionContext::system(self.engine.runtime_context().clone())),
			self.engine.single(),
			self.substrate.output_watermarks.map(),
		)
		.unwrap_or_else(|e| panic!("flow supervisor cannot persist output watermarks: {e}"));
		ctx.schedule_once(self.output_watermark_persist, || FlowSupervisorMessage::PersistOutputWatermarks);
	}
}
