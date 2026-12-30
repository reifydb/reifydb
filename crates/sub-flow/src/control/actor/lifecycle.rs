// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::BTreeSet,
	iter::once,
	sync::{Arc, atomic::AtomicBool},
};

use reifydb_core::{actors::flow::FlowActorMessage, interface::commit::CommitEntry};
use reifydb_engine::lift::entry_changed_objects;
use reifydb_flow_async::{engine::FlowEngineInner, transaction::LookupContext};
use reifydb_model::{
	common::{CommitVersion, SourceVersion},
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		flow::FlowId,
	},
};
use reifydb_runtime::{
	actor::{context::Context, mailbox::ActorRef},
	context::RuntimeContext,
};
use reifydb_transaction_api::{error::TransactionError, multi::lease::VersionLeaseGuard};
use reifydb_value::{
	error::ValueError,
	value::{duration::Duration, identity::IdentityId},
};
use tracing::{debug, error, warn};

use crate::{
	commit::{committer::CommitterMessage, slice::SliceComputer},
	control::{
		actor::{FlowActor, FlowActorState, Strike},
		supervisor::FlowSupervisorMessage,
	},
	operator::provider::StandardOperatorProvider,
};

impl FlowActor {
	pub(crate) fn wake_pending(&self) -> Arc<AtomicBool> {
		Arc::clone(&self.wake_pending)
	}

	pub(crate) fn tick_interval(&self) -> Duration {
		self.engine.catalog().get_config_duration(ConfigKey::FlowTick)
	}

	pub(crate) fn sample_interval(&self) -> Option<Duration> {
		self.engine.catalog().get_config_duration_opt(ConfigKey::FlowSampleInterval)
	}

	pub(crate) fn poison(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>, reason: String) {
		error!(flow_id = self.flow_id.0, reason = %reason, "poisoning flow");
		self.report_poisoned(ctx, reason);
		state.poisoned = true;
		state.expired = None;
		state.waits.clear();
		*self.create_snapshot.lock() = None;
	}

	pub(crate) fn report_poisoned(&self, ctx: &Context<FlowActorMessage>, reason: String) {
		let sent = self.supervisor.send(FlowSupervisorMessage::Poisoned {
			flows: self.unit_ids(),
			reason,
		});
		if sent.is_err() && !ctx.is_cancelled() {
			panic!("flow {} could not report its poison: the flow supervisor is stopped", self.flow_id.0);
		}
	}

	pub(crate) fn publish_position(&self, cursor: CommitVersion) {
		for flow_id in self.unit_ids() {
			self.flow_tracker.update(flow_id, cursor);
		}
	}

	pub(crate) fn first_source_of(&self, producer: FlowId, entry: &CommitEntry) -> SourceVersion {
		let source = entry.version.source;
		if self.has_lookup {
			return source;
		}
		let folded = self.flow_tracker.folded_from(producer, source).unwrap_or(source);
		folded.min(entry.first_source())
	}

	pub(crate) fn record_fold(&self, state: &FlowActorState, items: &[Arc<CommitEntry>], last: SourceVersion) {
		let first = items
			.iter()
			.filter(|entry| entry.version.source.0 > state.cursor.0)
			.filter(|entry| {
				entry_changed_objects(entry).iter().any(|object| state.source_objects.contains(object))
			})
			.map(|entry| entry.first_source())
			.min();
		if let Some(first) = first.filter(|first| *first < last) {
			self.flow_tracker.record_fold(self.unit_ids(), first, last);
		}
	}

	pub(crate) fn unit_ids(&self) -> Vec<FlowId> {
		once(self.flow_id).chain(self.members.iter().map(|(member, _)| member.id)).collect()
	}

	fn unit_has_readers(&self) -> bool {
		self.unit_ids().into_iter().any(|flow_id| self.flow_tracker.has_readers(flow_id))
	}

	pub(crate) fn restore_lookup_lease(&self) -> Result<Option<VersionLeaseGuard>, ValueError> {
		if !self.has_lookup {
			return Ok(None);
		}
		if self.initial_cursor > CommitVersion::BEFORE_FIRST {
			return Ok(Some(self.engine.multi().restore_lease(self.initial_cursor)));
		}
		match self.engine.acquire_version_lease(self.initial_cursor) {
			Ok(lease) => Ok(Some(lease)),
			Err(e) if e.0.code == TransactionError::SNAPSHOT_EVICTED => {
				let lease = self.engine.multi().acquire_cutoff_lease()?;
				warn!(
					flow_id = self.flow_id.0,
					cursor = self.initial_cursor.0,
					cutoff = lease.version().0,
					"lookup lease below the gc cutoff, holding from the cutoff"
				);
				Ok(Some(lease))
			}
			Err(e) => Err(e),
		}
	}

	pub(crate) fn lookup_computer(&self, state: &FlowActorState) -> SliceComputer {
		self.computer.with_lookup(state.lookup_lease.as_ref().map(|lease| LookupContext {
			versions: Arc::new(self.flow_tracker.lookup_versions(self.flow_id)),
			floor: lease.version(),
		}))
	}

	pub(crate) fn move_lookup_lease(&self, state: &mut FlowActorState) {
		let Some(held) = state.lookup_lease.as_ref().map(VersionLeaseGuard::version) else {
			return;
		};
		let Some(target) = self.lookup_lease_target(state.cursor) else {
			return;
		};
		if target <= held {
			return;
		}
		let lease = match self.engine.acquire_version_lease(target) {
			Ok(lease) => lease,
			Err(e) => panic!(
				"flow {} could not move its lookup lease from {} to {}: {e}",
				self.flow_id.0, held.0, target.0
			),
		};
		state.lookup_lease = Some(lease);
	}

	fn lookup_lease_target(&self, cursor: CommitVersion) -> Option<CommitVersion> {
		let unit: BTreeSet<FlowId> = self.unit_ids().into_iter().collect();
		let mut producers: BTreeSet<FlowId> = BTreeSet::new();
		for flow_id in &unit {
			producers.extend(self.flow_tracker.upstreams(*flow_id).keys().copied());
			producers.extend(self.flow_tracker.lookup_producers_of(*flow_id).into_values());
		}
		let mut target = cursor;
		for producer in producers.into_iter().filter(|producer| !unit.contains(producer)) {
			let source = self.flow_tracker.source_through_commit(producer, cursor)?;
			target = target.min(CommitVersion(source.0 + 1));
		}
		Some(target)
	}

	pub(crate) fn rebuild_flow_engine(&self, state: &mut FlowActorState, reason: &str) -> Result<bool, ValueError> {
		if self.flow_dropped() {
			debug!(
				flow_id = self.flow_id.0,
				reason = %reason,
				"flow error after a flow was dropped, waiting for the supervisor's stop"
			);
			return Ok(false);
		}
		let mut flow_engine = self.build_flow_engine();
		self.register_flow(&mut flow_engine)?;
		state.flow_engine = flow_engine;
		state.hold_cache = None;
		Ok(true)
	}

	pub(crate) fn flow_dropped(&self) -> bool {
		let catalog = self.engine.catalog();
		self.members.iter().any(|(member, _)| catalog.cache().find_flow(member.id).is_none())
			|| self.flow.sink_views().any(|view| catalog.cache().find_view(view).is_none())
	}

	pub(crate) fn retry_or_poison(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		strike: Strike,
		reason: String,
	) {
		match self.rebuild_flow_engine(state, &reason) {
			Ok(true) => {}
			Ok(false) => return,
			Err(e) => {
				self.poison(
					state,
					ctx,
					format!("flow engine rebuild failed after error: {e} (original: {reason})"),
				);
				return;
			}
		}
		let strikes = match strike {
			Strike::Tick => state.retry_count,
			Strike::Step => state.step_retry_count,
		};
		if strikes >= self.retry_limit {
			self.poison(state, ctx, reason);
			return;
		}
		let attempt = strikes + 1;
		match strike {
			Strike::Tick => state.retry_count = attempt,
			Strike::Step => {
				state.step_retry_count = attempt;
				self.flow_tracker.mark_retrying(self.flow_id);
			}
		}
		let backoff = match self.retry_backoff.try_mul(1i64 << attempt.min(16)) {
			Ok(backoff) => backoff,
			Err(e) => {
				self.poison(state, ctx, format!("retry backoff overflowed: {e} (original: {reason})"));
				return;
			}
		};
		warn!(
			flow_id = self.flow_id.0,
			attempt,
			reason = %reason,
			"flow error, rebuilt operators and retrying after backoff"
		);
		ctx.schedule_once(backoff, || FlowActorMessage::Drain);
	}

	pub(crate) fn commit_target(&self) -> &ActorRef<CommitterMessage> {
		if self.unit_has_readers() {
			&self.committer
		} else {
			&self.terminal_committer
		}
	}

	pub(crate) fn build_flow_engine(&self) -> FlowEngineInner {
		FlowEngineInner::new(
			self.engine.catalog(),
			self.engine.executor().routines.clone(),
			RuntimeContext::builder(self.engine.runtime_context().spawner.clone())
				.clock(self.engine.runtime_context().clock.clone())
				.rng(self.engine.runtime_context().rng.fork(b"sub-flow/build-flow-engine"))
				.build(),
			Arc::new(StandardOperatorProvider::new(self.custom_operators.clone())),
			self.substrate.clone(),
			self.operator_metrics.clone(),
		)
	}

	pub(crate) fn register_flow(&self, flow_engine: &mut FlowEngineInner) -> Result<(), ValueError> {
		let mut txn = self.engine.begin_command(IdentityId::system())?;
		flow_engine.register(&mut txn, self.flow.clone())?;
		for (member, _) in &self.members {
			flow_engine.register(&mut txn, member.clone())?;
		}
		txn.rollback()?;
		Ok(())
	}
}
