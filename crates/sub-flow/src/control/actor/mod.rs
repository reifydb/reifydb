// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, HashMap},
	iter::once,
	mem::take,
	panic::{AssertUnwindSafe, catch_unwind},
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	actors::{flow::FlowActorMessage, pending::Pending},
	commit::{
		loader::{CommitLoaderMessage, CommitLoaderReply},
		queue::{CommitPull, CommitQueue},
	},
	common::{CommitVersion, SourceVersion},
	delta::RemoveVisibility,
	error::diagnostic::flow::flow_step_panicked,
	flow::{dag::FlowDag, operator::OperatorDef},
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			flow::FlowId,
			id::{QueueId, ViewId},
			object::ObjectId,
		},
		commit::{CommitEntry, Loaded},
		operator::FlowCheckpoint,
	},
};
#[cfg(reifydb_assertions)]
use reifydb_core::{interface::catalog::storage::StorageId, key::any::TaggedKey};
use reifydb_engine::engine::StandardEngine;
use reifydb_flow_async::{
	engine::{FlowEngineInner, output_watermark_hold::OutputWatermarkHolds},
	operator::metrics::OperatorMetricsRegistry,
	transaction::{LookupContext, substrate::FlowSubstrate},
};
use reifydb_runtime::{
	actor::{
		context::Context,
		mailbox::ActorRef,
		system::ActorConfig,
		traits::{Actor, Directive},
	},
	context::{RuntimeContext, clock::Clock},
	fatal::describe_payload,
	sync::mutex::Mutex,
};
use reifydb_store_operator::store::pin::CheckpointPin;
use reifydb_transaction::{error::TransactionError, multi::lease::VersionLeaseGuard};
use reifydb_value::{
	byte_size::ByteSize,
	error::ValueError,
	reifydb_assertions,
	value::{datetime::DateTime, duration::Duration, identity::IdentityId},
};
use reifydb_wal::lsn::Lsn;
use tracing::{Span, debug, error, instrument, trace_span, warn};

use crate::{
	builder::CustomOperators,
	commit::{
		backfill::{Snapshot, UpstreamCut, backfill_reads, compute_unit_backfill, upstream_write_after},
		committer::{CommitterMessage, FlowSlice, SliceCommitReply, TickCommitReply, produced_output},
		merge::{HeldReads, ReadCache, ReadStream, StepScope, StreamRead, UpstreamRead, UpstreamReads, merge},
		slice::{HoldCache, SliceComputer, SliceConfig, SliceCursor, SliceStep},
	},
	control::{health::FlowHealthRegistry, supervisor::FlowSupervisorMessage},
	marker::MarkerMap,
	operator::provider::StandardOperatorProvider,
	progress::{
		pull_limit::PullLimit,
		tracker::{FlowPositionTracker, FlowUpstreams},
	},
};

pub struct FlowActorParams {
	pub engine: StandardEngine,
	pub supervisor: ActorRef<FlowSupervisorMessage>,
	pub committer: ActorRef<CommitterMessage>,
	pub terminal_committer: ActorRef<CommitterMessage>,
	pub queue: CommitQueue,
	pub loader: ActorRef<CommitLoaderMessage>,
	pub control: PullLimit,
	pub custom_operators: CustomOperators,
	pub substrate: FlowSubstrate,
	pub operator_metrics: OperatorMetricsRegistry,
	pub clock: Clock,
	pub health: FlowHealthRegistry,
	pub flow_tracker: FlowPositionTracker,
	pub flow: FlowDag,
	pub members: Vec<(FlowDag, ViewId)>,
	pub source_objects: Arc<BTreeSet<ObjectId>>,
	pub completeness_objects: Option<Arc<BTreeSet<u64>>>,
	pub cursor: CommitVersion,
	pub cursor_lsn: Lsn,
	pub pull_batch_bytes: ByteSize,
	pub load_batch_bytes: ByteSize,
	pub checkpoint_lag: u64,
	pub checkpoint_max_age: Duration,
	pub retry_limit: u32,
	pub retry_backoff: Duration,
	pub wake_coalesce: Duration,
	pub batch_size: usize,
}

pub struct FlowActor {
	engine: StandardEngine,
	supervisor: ActorRef<FlowSupervisorMessage>,
	committer: ActorRef<CommitterMessage>,
	terminal_committer: ActorRef<CommitterMessage>,
	queue: CommitQueue,
	loader: ActorRef<CommitLoaderMessage>,
	control: PullLimit,
	custom_operators: CustomOperators,
	substrate: FlowSubstrate,
	operator_metrics: OperatorMetricsRegistry,
	clock: Clock,
	health: FlowHealthRegistry,
	flow_tracker: FlowPositionTracker,
	flow: FlowDag,
	flow_id: FlowId,
	members: Vec<(FlowDag, ViewId)>,
	ticks_enabled: bool,
	has_lookup: bool,
	computer: SliceComputer,
	config: SliceConfig,
	pull_batch_bytes: ByteSize,
	load_batch_bytes: ByteSize,
	retry_limit: u32,
	retry_backoff: Duration,
	wake_coalesce: Duration,
	batch_size: usize,
	checkpoint_max_age: Duration,
	initial_source_objects: Arc<BTreeSet<ObjectId>>,
	initial_completeness_objects: Option<Arc<BTreeSet<u64>>>,
	initial_cursor: CommitVersion,
	initial_cursor_lsn: Lsn,
	wake_pending: Arc<AtomicBool>,
	backfill: bool,
	create_snapshot: Mutex<Option<(CommitVersion, VersionLeaseGuard, CheckpointPin)>>,
	owned_queues: Arc<BTreeSet<QueueId>>,
}

#[derive(Clone, Copy)]
struct Split {
	end: CommitVersion,
	span: u64,
}

#[derive(Clone, Copy)]
enum Strike {
	Tick,
	Step,
}

#[derive(Clone, Copy)]
enum DrainBound {
	Safe(CommitVersion),
	Capped(CommitVersion),
}

impl DrainBound {
	fn up_to(self) -> CommitVersion {
		match self {
			DrainBound::Safe(version) | DrainBound::Capped(version) => version,
		}
	}

	fn is_capped(self) -> bool {
		matches!(self, DrainBound::Capped(_))
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommitWait {
	Slice,
	Tick,
	Expire,
}

impl CommitWait {
	fn as_str(self) -> &'static str {
		match self {
			CommitWait::Slice => "slice",
			CommitWait::Tick => "tick",
			CommitWait::Expire => "expire",
		}
	}
}

#[derive(Default)]
struct WaitSpans {
	upstream: Option<Span>,
	bound: Option<Span>,
	load: Option<Span>,
	completion: Option<Span>,
	commit: Option<(CommitWait, Span)>,
}

fn message_kind(message: &FlowActorMessage) -> &'static str {
	match message {
		FlowActorMessage::Drain {
			..
		} => "drain",
		FlowActorMessage::Wake {
			..
		} => "wake",
		FlowActorMessage::TrailingWake {
			..
		} => "trailing_wake",
		FlowActorMessage::Loaded {
			..
		} => "loaded",
		FlowActorMessage::Tick {
			..
		} => "tick",
		FlowActorMessage::Sample {
			..
		} => "sample",
		FlowActorMessage::PublishRestoredOutputWatermarks {
			..
		} => "publish_restored_output_watermarks",
		FlowActorMessage::UpdateSources {
			..
		} => "update_sources",
		FlowActorMessage::SliceCommitted {
			..
		} => "slice_committed",
		FlowActorMessage::TickCommitted {
			..
		} => "tick_committed",
		FlowActorMessage::RemoveExpired {
			..
		} => "remove_expired",
		FlowActorMessage::ExpireCommitted {
			..
		} => "expire_committed",
		FlowActorMessage::CheckpointNow {
			..
		} => "checkpoint_now",
		FlowActorMessage::Stop {
			..
		} => "stop",
	}
}

impl WaitSpans {
	fn begin_upstream(&mut self) {
		self.upstream.get_or_insert_with(|| trace_span!(parent: None, "flow::actor::wait::upstream"));
	}

	fn end_upstream(&mut self) {
		self.upstream = None;
	}

	fn begin_bound(&mut self) {
		self.bound.get_or_insert_with(|| trace_span!(parent: None, "flow::actor::wait::bound"));
	}

	fn end_bound(&mut self) {
		self.bound = None;
	}

	fn begin_load(&mut self) {
		self.load.get_or_insert_with(|| trace_span!(parent: None, "flow::actor::wait::load"));
	}

	fn end_load(&mut self) {
		self.load = None;
	}

	fn begin_completion(&mut self) {
		self.completion.get_or_insert_with(|| trace_span!(parent: None, "flow::actor::wait::completion"));
	}

	fn end_completion(&mut self) {
		self.completion = None;
	}

	fn begin_commit(&mut self, kind: CommitWait) {
		self.commit =
			Some((kind, trace_span!(parent: None, "flow::actor::wait::commit", kind = kind.as_str())));
	}

	fn end_commit(&mut self) {
		self.commit = None;
	}

	fn clear(&mut self) {
		*self = Self::default();
	}
}

pub struct FlowActorState {
	flow_engine: FlowEngineInner,
	pending_stop: Option<(bool, Box<dyn FnOnce() + Send>)>,
	source_objects: Arc<BTreeSet<ObjectId>>,
	completeness_objects: Option<Arc<BTreeSet<u64>>>,
	cursor: CommitVersion,
	cursor_lsn: Lsn,
	pending_lsn: Lsn,
	released: (CommitVersion, Lsn),
	durable_cursor: CommitVersion,
	committing: bool,
	awaiting_load: bool,
	poisoned: bool,
	retry_count: u32,
	step_retry_count: u32,
	pending_holds: OutputWatermarkHolds,
	drain_after_commit: bool,
	last_checkpoint_at: DateTime,
	checkpoint_replies: Vec<Box<dyn FnOnce() + Send>>,
	view_cursors: HashMap<FlowId, CommitVersion>,
	pending_view_cursors: HashMap<FlowId, CommitVersion>,
	asked: HashMap<FlowId, CommitVersion>,
	read_cache: ReadCache,
	held_reads: HeldReads,
	loading_from: CommitVersion,
	backfilling: bool,
	snapshot: Option<Snapshot>,
	lookup_lease: Option<VersionLeaseGuard>,
	hold_cache: Option<HoldCache>,
	backlog: bool,
	split: Option<Split>,
	expired: Option<Pending>,
	waits: WaitSpans,
}

impl FlowActor {
	pub fn new(params: FlowActorParams) -> Self {
		let flow_id = params.flow.id;
		let unit: Vec<&FlowDag> = once(&params.flow).chain(params.members.iter().map(|(m, _)| m)).collect();
		let ticks_enabled = unit.iter().any(|flow| flow.ticks());
		let has_lookup = unit.iter().any(|flow| {
			flow.get_operator_ids().any(|id| {
				flow.get_operator(&id).is_some_and(
					|node| matches!(&node.ty, OperatorDef::Lookup { with, .. } if with.exact),
				)
			})
		});
		let fed: Vec<(FlowId, ViewId)> =
			params.members.iter().map(|(member, view)| (member.id, *view)).collect();
		Self {
			computer: SliceComputer::new(params.engine.clone()).with_members(Arc::from(fed)),
			config: SliceConfig {
				checkpoint_lag: params.checkpoint_lag,
			},
			pull_batch_bytes: params.pull_batch_bytes,
			load_batch_bytes: params.load_batch_bytes,
			engine: params.engine,
			supervisor: params.supervisor,
			committer: params.committer,
			terminal_committer: params.terminal_committer,
			queue: params.queue,
			loader: params.loader,
			control: params.control,
			custom_operators: params.custom_operators,
			substrate: params.substrate,
			operator_metrics: params.operator_metrics,
			clock: params.clock,
			health: params.health,
			flow_tracker: params.flow_tracker,
			flow: params.flow,
			flow_id,
			members: params.members,
			ticks_enabled,
			has_lookup,
			retry_limit: params.retry_limit,
			retry_backoff: params.retry_backoff,
			wake_coalesce: params.wake_coalesce,
			batch_size: params.batch_size,
			checkpoint_max_age: params.checkpoint_max_age,
			initial_source_objects: params.source_objects,
			initial_completeness_objects: params.completeness_objects,
			initial_cursor: params.cursor,
			initial_cursor_lsn: params.cursor_lsn,
			wake_pending: Arc::new(AtomicBool::new(false)),
			backfill: false,
			create_snapshot: Mutex::new(None),
			owned_queues: Arc::default(),
		}
	}

	pub(crate) fn with_markers(mut self, markers: Option<MarkerMap>) -> Self {
		self.computer = self.computer.with_markers(markers);
		self
	}

	pub(crate) fn with_owned_queues(mut self, queues: Arc<BTreeSet<QueueId>>) -> Self {
		self.owned_queues = queues;
		self
	}

	pub fn backfilling(
		params: FlowActorParams,
		create_snapshot: (CommitVersion, VersionLeaseGuard, CheckpointPin),
	) -> Self {
		Self {
			backfill: true,
			create_snapshot: Mutex::new(Some(create_snapshot)),
			..Self::new(params)
		}
	}

	pub(crate) fn wake_pending(&self) -> Arc<AtomicBool> {
		Arc::clone(&self.wake_pending)
	}

	fn tick_interval(&self) -> Duration {
		self.engine.catalog().get_config_duration(ConfigKey::FlowTick)
	}

	fn sample_interval(&self) -> Option<Duration> {
		self.engine.catalog().get_config_duration_opt(ConfigKey::FlowSampleInterval)
	}

	fn poison(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>, reason: String) {
		error!(flow_id = self.flow_id.0, reason = %reason, "poisoning flow");
		self.report_poisoned(ctx, reason);
		state.poisoned = true;
		state.expired = None;
		state.waits.clear();
		*self.create_snapshot.lock() = None;
	}

	fn report_poisoned(&self, ctx: &Context<FlowActorMessage>, reason: String) {
		let sent = self.supervisor.send(FlowSupervisorMessage::Poisoned {
			flows: self.unit_ids(),
			reason,
		});
		if sent.is_err() && !ctx.is_cancelled() {
			panic!("flow {} could not report its poison: the flow supervisor is stopped", self.flow_id.0);
		}
	}

	fn publish_position(&self, cursor: CommitVersion) {
		for flow_id in self.unit_ids() {
			self.flow_tracker.update(flow_id, cursor);
		}
	}

	fn unit_ids(&self) -> Vec<FlowId> {
		once(self.flow_id).chain(self.members.iter().map(|(member, _)| member.id)).collect()
	}

	fn unit_has_readers(&self) -> bool {
		self.unit_ids().into_iter().any(|flow_id| self.flow_tracker.has_readers(flow_id))
	}

	fn restore_lookup_lease(&self) -> Result<Option<VersionLeaseGuard>, ValueError> {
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

	fn lookup_computer(&self, state: &FlowActorState) -> SliceComputer {
		self.computer.with_lookup(state.lookup_lease.as_ref().map(|lease| LookupContext {
			versions: Arc::new(self.flow_tracker.lookup_versions(self.flow_id)),
			floor: lease.version(),
		}))
	}

	fn move_lookup_lease(&self, state: &mut FlowActorState) {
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

	fn rebuild_flow_engine(&self, state: &mut FlowActorState, reason: &str) -> Result<bool, ValueError> {
		if self.member_dropped() {
			debug!(
				flow_id = self.flow_id.0,
				reason = %reason,
				"flow error after a member was dropped, waiting for the supervisor's stop"
			);
			return Ok(false);
		}
		let mut flow_engine = self.build_flow_engine();
		self.register_flow(&mut flow_engine)?;
		state.flow_engine = flow_engine;
		state.hold_cache = None;
		Ok(true)
	}

	fn member_dropped(&self) -> bool {
		self.members.iter().any(|(member, _)| self.engine.catalog().cache().find_flow(member.id).is_none())
	}

	fn retry_or_poison(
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
			Strike::Step => state.step_retry_count = attempt,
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

	fn commit_target(&self) -> &ActorRef<CommitterMessage> {
		if self.unit_has_readers() {
			&self.committer
		} else {
			&self.terminal_committer
		}
	}

	fn build_flow_engine(&self) -> FlowEngineInner {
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

	fn register_flow(&self, flow_engine: &mut FlowEngineInner) -> Result<(), ValueError> {
		let mut txn = self.engine.begin_command(IdentityId::system())?;
		flow_engine.register(&mut txn, self.flow.clone())?;
		for (member, _) in &self.members {
			flow_engine.register(&mut txn, member.clone())?;
		}
		txn.rollback()?;
		Ok(())
	}

	fn checkpoint_if_stale(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>) {
		if state.committing || state.cursor <= state.durable_cursor {
			return;
		}
		let now = self.clock.now();
		if now - state.last_checkpoint_at < self.checkpoint_max_age {
			return;
		}
		state.last_checkpoint_at = now;
		self.checkpoint_cursor(state, ctx);
	}

	fn checkpoint_cursor(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>) {
		let advance_to = state.cursor;
		let mut slice = FlowSlice::empty();
		match self.computer.resolved_holds(&mut state.flow_engine, self.flow_id, advance_to) {
			Ok((_, pending)) => slice.combined = pending,
			Err(e) => {
				self.retry_or_poison(state, ctx, Strike::Step, format!("flow checkpoint failed: {e}"));
				return;
			}
		}
		slice.checkpoints.push((
			self.flow_id,
			FlowCheckpoint {
				version: advance_to,
				lsn: state.cursor_lsn,
			},
		));
		self.dispatch_commit(
			state,
			ctx,
			slice,
			advance_to,
			state.cursor_lsn,
			false,
			OutputWatermarkHolds::new(),
		);
	}

	#[instrument(name = "flow::actor::on_drain", level = "trace", skip_all)]
	fn on_drain(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>) {
		let woken = self.wake_pending.swap(false, Ordering::SeqCst);
		state.released = self.queue.released();
		let safe = state.released.0.min(self.engine.done_until()).min(self.control.get());
		if state.poisoned || state.committing || state.awaiting_load {
			if woken && !state.poisoned {
				state.drain_after_commit = true;
			}
			return;
		}
		if state.backfilling {
			self.drain_backfill(state, ctx, safe);
			return;
		}
		if state.split.is_some_and(|split| state.cursor >= split.end) {
			state.split = None;
		}
		let bound = match state.split {
			Some(split) if safe.0 > state.cursor.0 + split.span => {
				DrainBound::Capped(CommitVersion(state.cursor.0 + split.span))
			}
			_ => DrainBound::Safe(safe),
		};
		state.read_cache.retain_after(state.cursor);
		if bound.up_to() <= state.cursor {
			if state.released.0 > state.cursor {
				state.waits.begin_bound();
			} else {
				state.waits.end_bound();
			}
			state.backlog = false;
			self.checkpoint_if_stale(state, ctx);
			return;
		}
		state.waits.end_bound();
		let upstreams = self.flow_tracker.upstreams(self.flow_id);
		if !upstreams.is_empty() {
			self.drain_merged(state, ctx, bound, &upstreams);
			return;
		}
		let cursor = state.cursor;
		let Some(read) = self.read_range(state, ctx, cursor, bound.up_to()) else {
			return;
		};
		self.apply_items(state, ctx, &read.items, read.read_to, read.more || bound.is_capped())
	}

	fn drain_backfill(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>, safe: CommitVersion) {
		let upstreams = self.flow_tracker.upstreams(self.flow_id);
		let mut snapshot = match state.snapshot.take() {
			Some(snapshot) => snapshot,
			None => {
				let create_snapshot = self
					.create_snapshot
					.lock()
					.as_ref()
					.map(|(version, lease, _)| (*version, lease.clone()));
				let Some((version, lease)) = create_snapshot else {
					panic!("flow {} is backfilling without a create snapshot", self.flow_id.0);
				};
				Snapshot {
					version,
					lsn: self.initial_cursor_lsn,
					lease,
					cuts: HashMap::new(),
				}
			}
		};
		if !self.resolve_cuts(state, ctx, safe, &upstreams, &mut snapshot) {
			state.snapshot = Some(snapshot);
			return;
		}

		state.flow_engine.remove_flow(self.flow_id);
		let mut flow_engine = self.build_flow_engine();
		if let Err(e) = self.register_flow(&mut flow_engine) {
			self.retry_or_poison(
				state,
				ctx,
				Strike::Step,
				format!("flow engine reset before backfill failed: {e}"),
			);
			return;
		}
		state.flow_engine = flow_engine;
		state.hold_cache = None;
		let reads = backfill_reads(&self.flow, &state.flow_engine, &snapshot, &upstreams);

		let computed = catch_unwind(AssertUnwindSafe(|| {
			compute_unit_backfill(
				&self.engine,
				&mut state.flow_engine,
				&self.flow,
				&self.members,
				&snapshot,
				&reads,
			)
		}))
		.unwrap_or_else(|payload| Err(ValueError(Box::new(flow_step_panicked(describe_payload(&payload))))));
		let (version, lsn) = (snapshot.version, snapshot.lsn);
		drop(snapshot);
		match computed {
			Ok((slice, holds)) => self.dispatch_commit(state, ctx, slice, version, lsn, true, holds),
			Err(e) => {
				self.retry_or_poison(state, ctx, Strike::Step, format!("flow backfill failed: {e}"));
			}
		}
	}

	fn resolve_cuts(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		safe: CommitVersion,
		upstreams: &FlowUpstreams,
		snapshot: &mut Snapshot,
	) -> bool {
		let version = snapshot.version;
		for (producer, views) in upstreams {
			let mut cut = snapshot.cuts.get(producer).copied().unwrap_or(UpstreamCut {
				read_to: version,
				at: None,
			});
			while cut.at.is_none() && cut.read_to < safe {
				let from = cut.read_to;
				let Some(read) = self.read_range(state, ctx, from, safe) else {
					snapshot.cuts.insert(*producer, cut);
					return false;
				};
				cut.at = upstream_write_after(&read, from, views, version);
				cut.read_to = read.read_to;
				if !read.more || read.read_to <= from {
					break;
				}
			}
			if cut.at.is_none()
				&& self.flow_tracker
					.upstream_complete_through(*producer, cut.read_to)
					.is_some_and(|position| position >= version)
			{
				cut.at = Some(cut.read_to);
			}
			snapshot.cuts.insert(*producer, cut);
		}
		upstreams.keys().all(|producer| snapshot.cuts.get(producer).is_some_and(|cut| cut.at.is_some()))
	}

	#[instrument(name = "flow::actor::drain_merged", level = "trace", skip_all)]
	fn drain_merged(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		bound: DrainBound,
		upstreams: &FlowUpstreams,
	) {
		let safe = bound.up_to();
		let cursor = state.cursor;
		let Some(tables) = self.read_stream(state, ctx, ReadStream::Tables, cursor, safe) else {
			return;
		};
		let mut upstream_reads = UpstreamReads {
			reads: HashMap::with_capacity(upstreams.len()),
		};
		let mut froms: HashMap<FlowId, CommitVersion> = HashMap::with_capacity(upstreams.len());
		for (producer, views) in upstreams {
			if views.is_empty() {
				upstream_reads.reads.insert(
					*producer,
					UpstreamRead {
						views: views.clone(),
						position: self.flow_tracker.upstream_complete_through(*producer, safe),
						read: StreamRead {
							items: Vec::new().into(),
							read_to: safe,
							more: false,
						},
					},
				);
				continue;
			}
			let from = state.view_cursors.get(producer).copied().unwrap_or(cursor).max(cursor);
			let Some(read) = self.read_stream(state, ctx, ReadStream::Upstream(*producer), from, safe)
			else {
				hold_reads(state, cursor, tables, upstream_reads, &froms);
				return;
			};
			froms.insert(*producer, from);
			let mut upstream = UpstreamRead {
				views: views.clone(),
				position: None,
				read,
			};
			while upstream.needs_extension(cursor) {
				let Some(next) = self.read_range(state, ctx, upstream.read.read_to, safe) else {
					upstream_reads.reads.insert(*producer, upstream);
					hold_reads(state, cursor, tables, upstream_reads, &froms);
					return;
				};
				upstream.read.items = upstream
					.read
					.items
					.iter()
					.chain(next.items.iter())
					.cloned()
					.collect::<Vec<_>>()
					.into();
				upstream.read.read_to = next.read_to;
				upstream.read.more = next.more;
			}
			upstream.position =
				self.flow_tracker.upstream_complete_through(*producer, upstream.read.read_to);
			upstream_reads.reads.insert(*producer, upstream);
		}
		state.held_reads.clear();
		if upstream_reads.reads.iter().any(|(producer, upstream)| {
			self.flow_tracker.last_commit(*producer).is_some_and(|commit| {
				upstream.position.is_none_or(|position| position < commit.min(safe))
			})
		}) {
			state.waits.begin_completion();
		} else {
			state.waits.end_completion();
		}
		let source_objects = Arc::clone(&state.source_objects);
		let scope = StepScope {
			source_objects: &source_objects,
		};
		let mut merged = merge(cursor, &tables, &upstream_reads.reads, &scope);
		merged.more |= bound.is_capped();
		if merged.target <= cursor {
			if upstream_reads
				.reads
				.values()
				.any(|upstream| upstream.position.is_none_or(|position| position < safe))
			{
				state.waits.begin_upstream();
			} else {
				state.waits.end_upstream();
			}
			let lagging: Vec<FlowId> = upstream_reads
				.reads
				.iter()
				.filter(|(_, upstream)| upstream.position.is_none_or(|position| position < safe))
				.map(|(producer, _)| *producer)
				.filter(|producer| state.asked.get(producer).is_none_or(|asked| *asked < safe))
				.collect();
			for producer in &lagging {
				state.asked.insert(*producer, safe);
			}
			if !lagging.is_empty() {
				self.flow_tracker.wake_flows_now(lagging);
			}
			let moved = self.advance_view_cursors(state, &upstream_reads, cursor);
			if moved && merged.more {
				let _ = ctx.self_ref().send(FlowActorMessage::Drain);
			} else {
				if upstream_reads.reads.keys().any(|producer| {
					self.flow_tracker.last_commit(*producer).is_some_and(|commit| commit > safe)
				}) {
					ctx.schedule_once(self.wake_coalesce, || FlowActorMessage::Drain);
				}
				self.checkpoint_if_stale(state, ctx);
			}
			return;
		}
		state.waits.end_upstream();
		state.backlog = merged.more;
		let step = self.compute_step(state, &merged.items, merged.target, merged.more);
		self.apply_step(state, ctx, step, Some(&upstream_reads));
	}

	#[instrument(name = "flow::actor::read_range", level = "trace", skip_all)]
	fn read_range(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		from: CommitVersion,
		up_to: CommitVersion,
	) -> Option<StreamRead> {
		if let Some(read) = state.read_cache.get(from, up_to) {
			return Some(read);
		}
		match self.queue.pull(from, up_to, self.pull_batch_bytes) {
			CommitPull::Hit {
				entries,
				advance_to,
				more,
			} => {
				let items = state.read_cache.insert(from, entries, advance_to);
				Some(StreamRead {
					items,
					read_to: advance_to,
					more,
				})
			}
			CommitPull::Behind => {
				self.request_load(state, ctx, from, up_to);
				None
			}
		}
	}

	#[instrument(name = "flow::actor::read_stream", level = "trace", skip_all)]
	fn read_stream(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		stream: ReadStream,
		from: CommitVersion,
		up_to: CommitVersion,
	) -> Option<StreamRead> {
		if let Some(read) = state.held_reads.take(stream, from, up_to) {
			return Some(read);
		}
		self.read_range(state, ctx, from, up_to)
	}

	fn advance_view_cursors(
		&self,
		state: &mut FlowActorState,
		reads: &UpstreamReads,
		advance_to: CommitVersion,
	) -> bool {
		let mut moved = false;
		for (producer, next) in reads.cursors_after(advance_to) {
			let current = state.view_cursors.entry(producer).or_insert(state.cursor);
			if next > *current {
				*current = next;
				moved = true;
			}
		}
		moved
	}

	fn apply_items(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		items: &[Arc<CommitEntry>],
		advance_to: CommitVersion,
		more: bool,
	) {
		state.backlog = more;
		let step = self.compute_step(state, items, advance_to, more);
		self.apply_step(state, ctx, step, None);
	}

	fn compute_step(
		&self,
		state: &mut FlowActorState,
		items: &[Arc<CommitEntry>],
		advance_to: CommitVersion,
		more: bool,
	) -> Result<SliceStep, ValueError> {
		let computer = self.lookup_computer(state);
		catch_unwind(AssertUnwindSafe(|| {
			computer.compute_pulled(
				&mut state.flow_engine,
				items,
				SliceCursor {
					flow_id: self.flow_id,
					source_objects: &state.source_objects,
					completeness_objects: state.completeness_objects.as_deref(),
					cursor: state.cursor,
					lsn: state.cursor_lsn,
					released: state.released,
					durable_cursor: state.durable_cursor,
					fold_shape: self.flow_tracker.fold_shape(self.flow_id),
				},
				advance_to,
				more,
				&self.config,
				&mut state.hold_cache,
			)
		}))
		.unwrap_or_else(|payload| Err(ValueError(Box::new(flow_step_panicked(describe_payload(&payload))))))
	}

	fn apply_step(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		step: Result<SliceStep, ValueError>,
		reads: Option<&UpstreamReads>,
	) {
		match step {
			Ok(SliceStep::Skip {
				advance_to,
				lsn,
				more,
				holds,
			}) => {
				state.step_retry_count = 0;
				state.flow_engine.accept_source_watermarks(false);
				if let Some(reads) = reads {
					self.advance_view_cursors(state, reads, advance_to);
				}
				state.cursor = advance_to;
				state.cursor_lsn = lsn;
				for hold in holds {
					self.substrate.output_watermarks.publish(
						hold.object,
						hold.output_watermark,
						advance_to,
					);
				}
				self.move_lookup_lease(state);
				self.publish_position(advance_to);
				if more {
					let _ = ctx.self_ref().send(FlowActorMessage::Drain);
				} else {
					self.checkpoint_if_stale(state, ctx);
				}
			}
			Ok(SliceStep::Commit {
				slice,
				advance_to,
				lsn,
				more,
				holds,
			}) => {
				state.pending_view_cursors =
					reads.map(|reads| reads.cursors_after(advance_to)).unwrap_or_default();
				self.dispatch_commit(state, ctx, slice, advance_to, lsn, more, holds);
			}
			Err(e) => {
				self.retry_or_poison(state, ctx, Strike::Step, format!("flow step failed: {e}"));
			}
		}
	}

	fn request_load(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		from: CommitVersion,
		up_to: CommitVersion,
	) {
		state.awaiting_load = true;
		state.waits.begin_load();
		state.loading_from = from;
		let self_ref = ctx.self_ref().clone();
		let reply: CommitLoaderReply = Box::new(move |outcome| {
			let _ = self_ref.send(FlowActorMessage::Loaded {
				outcome,
			});
		});
		if self.loader
			.send(CommitLoaderMessage::Fetch {
				after: (from, state.cursor_lsn),
				up_to,
				budget: self.load_batch_bytes,
				reply,
			})
			.is_err()
		{
			state.awaiting_load = false;
			state.waits.end_load();
			if !ctx.is_cancelled() {
				panic!("flow {} loader stopped outside shutdown", self.flow_id.0);
			}
		}
	}

	fn on_loaded(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		outcome: Result<Loaded, ValueError>,
	) {
		state.awaiting_load = false;
		state.waits.end_load();
		if state.poisoned {
			return;
		}
		match outcome {
			Ok(loaded) => {
				state.read_cache.insert(state.loading_from, loaded.entries, loaded.advance_to);
				if state.committing {
					state.drain_after_commit = true;
					return;
				}
				let _ = ctx.self_ref().send(FlowActorMessage::Drain);
			}
			Err(_) if state.committing => {
				state.drain_after_commit = true;
			}
			Err(e) => {
				self.retry_or_poison(
					state,
					ctx,
					Strike::Step,
					format!("flow catch-up load failed: {e}"),
				);
			}
		}
	}

	fn dispatch_commit(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		mut slice: FlowSlice,
		advance_to: CommitVersion,
		lsn: Lsn,
		more: bool,
		holds: OutputWatermarkHolds,
	) {
		reifydb_assertions! {
			assert!(
				!slice.checkpoints.is_empty(),
				"a slice commit must carry a checkpoint for {advance_to:?}; committing one without \
				 would record a durability this commit never wrote, and the flow would stop \
				 checkpointing because it believes it has nothing left to record"
			);
			for (key, _) in slice.combined.iter_sorted() {
				assert!(
					reifydb_flow_async::transaction::read::read_from(key)
						!= reifydb_flow_async::transaction::read::ReadFrom::Query,
					"flow {:?} committed {:?}, a key it reads back through the query pinned at its cursor, which never sees this commit",
					self.flow_id,
					reifydb_core::key::tag::KeyTag::of(key)
				);
			}
		}
		state.hold_cache = None;
		state.committing = true;
		state.waits.begin_commit(CommitWait::Slice);
		state.pending_lsn = lsn;
		state.pending_holds = holds;
		let self_ref = ctx.self_ref().clone();
		let reply: SliceCommitReply = Box::new(move |result| {
			let (result, committed) = match result {
				Ok(committed) => (Ok(()), Some(committed)),
				Err(e) => (Err(e), None),
			};
			let _ = self_ref.send(FlowActorMessage::SliceCommitted {
				advance_to,
				more,
				result,
				committed,
			});
		});
		slice.owned_queues = Arc::clone(&self.owned_queues);
		if self.commit_target()
			.send(CommitterMessage::Slice {
				slice,
				reply,
			})
			.is_err()
		{
			state.committing = false;
			state.waits.end_commit();
			if !ctx.is_cancelled() {
				panic!("flow {} committer stopped outside shutdown", self.flow_id.0);
			}
		}
	}

	#[instrument(name = "flow::actor::on_slice_committed", level = "trace", skip_all)]
	fn on_slice_committed(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		advance_to: CommitVersion,
		more: bool,
		result: Result<(), ValueError>,
		committed: Option<CommitVersion>,
	) {
		state.committing = false;
		state.waits.end_commit();
		let holds = take(&mut state.pending_holds);
		if result.is_ok()
			&& let Some(version) = committed
		{
			let at = if version > CommitVersion(0) {
				version
			} else {
				advance_to
			};
			for hold in holds {
				self.substrate.output_watermarks.publish(hold.object, hold.output_watermark, at);
			}
		}
		match result {
			Ok(()) => {
				state.step_retry_count = 0;
				state.flow_engine.accept_source_watermarks(true);
				state.backfilling = false;
				*self.create_snapshot.lock() = None;
				for (producer, cursor) in take(&mut state.pending_view_cursors) {
					let current = state.view_cursors.entry(producer).or_insert(cursor);
					if cursor > *current {
						*current = cursor;
					}
				}
				state.cursor = advance_to;
				state.cursor_lsn = state.pending_lsn;
				state.durable_cursor = advance_to;
				state.last_checkpoint_at = self.clock.now();
				for reply in take(&mut state.checkpoint_replies) {
					reply();
				}
				self.move_lookup_lease(state);
				self.publish_position(advance_to);
				self.resume_after_commit(state, ctx, more);
			}
			Err(e) => {
				state.pending_view_cursors.clear();
				state.checkpoint_replies.clear();
				if !state.backfilling && TransactionError::is_commit_too_large(&e) {
					let span = (advance_to.0 - state.cursor.0) / 2;
					if span == 0 {
						if self.member_dropped() {
							debug!(
								flow_id = self.flow_id.0,
								reason = %e,
								"version over the commit record limit after a member was dropped, waiting for the supervisor's stop"
							);
							return;
						}
						self.poison(
							state,
							ctx,
							format!(
								"version {} alone is over the commit record limit: {e}",
								advance_to.0
							),
						);
						return;
					}
					let end = state.split.map_or(advance_to, |split| split.end);
					state.split = Some(Split {
						end,
						span,
					});
					match self.rebuild_flow_engine(state, &e.to_string()) {
						Ok(true) => {}
						Ok(false) => return,
						Err(rebuild) => {
							self.poison(
								state,
								ctx,
								format!(
									"flow engine rebuild failed after error: {rebuild} (original: slice commit failed: {e})"
								),
							);
							return;
						}
					}
					warn!(
						flow_id = self.flow_id.0,
						end = end.0,
						span,
						reason = %e,
						"commit over the record limit, rebuilt operators and halving the slice"
					);
					let _ = ctx.self_ref().send(FlowActorMessage::Drain);
					return;
				}
				self.retry_or_poison(state, ctx, Strike::Step, format!("slice commit failed: {e}"));
			}
		}
	}

	fn on_tick_committed(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		result: Result<(), ValueError>,
	) {
		state.committing = false;
		state.waits.end_commit();
		match result {
			Ok(()) => {
				state.retry_count = 0;
				state.flow_engine.accept_source_watermarks(true);
				self.move_lookup_lease(state);
				self.flow_tracker.record_tick(self.flow_id);
				self.resume_after_commit(state, ctx, false);
			}
			Err(e) => {
				self.retry_or_poison(state, ctx, Strike::Tick, format!("tick commit failed: {e}"));
			}
		}
	}

	fn on_publish_restored_output_watermarks(&self, state: &mut FlowActorState) {
		if state.poisoned {
			return;
		}
		let resolved = self.computer.resolved_holds(&mut state.flow_engine, self.flow_id, self.initial_cursor);
		state.flow_engine.discard_staged_source_watermarks();
		match resolved {
			Ok((holds, _)) => {
				for hold in holds {
					self.substrate.output_watermarks.publish(
						hold.object,
						hold.output_watermark,
						self.initial_cursor,
					);
				}
			}
			Err(e) => warn!(
				flow_id = self.flow_id.0,
				error = %e,
				"failed to republish restored output watermarks; consumers stay at the epoch until this flow commits a slice"
			),
		}
	}

	fn resume_after_commit(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>, more: bool) {
		state.backlog = more;
		if more || take(&mut state.drain_after_commit) {
			let _ = ctx.self_ref().send(FlowActorMessage::Drain);
		}
	}

	#[instrument(name = "flow::actor::on_tick", level = "trace", skip_all)]
	fn on_tick(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>) {
		let mut retrying = false;
		if self.ticks_enabled && !state.poisoned && !state.committing && !state.backfilling {
			let ticked =
				self.lookup_computer(state).tick(&mut state.flow_engine, self.flow_id, state.cursor);
			match ticked {
				Ok((pending, emitted, holds)) => {
					state.retry_count = 0;
					if produced_output(&pending, emitted) {
						self.dispatch_tick_commit(state, ctx, pending, holds);
					} else {
						state.flow_engine.accept_source_watermarks(false);
						self.publish_tick_holds(state.cursor, holds);
						self.flow_tracker.record_tick(self.flow_id);
					}
				}
				Err(e) => {
					self.retry_or_poison(
						state,
						ctx,
						Strike::Tick,
						format!("flow tick failed: {e}"),
					);
					retrying = true;
				}
			}
		}

		ctx.schedule_once(self.tick_interval(), || FlowActorMessage::Tick);

		if !retrying && !state.poisoned && !state.committing {
			let _ = ctx.self_ref().send(FlowActorMessage::Drain);
		}
	}

	fn on_sample(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>) {
		let Some(interval) = self.sample_interval() else {
			return;
		};
		if !state.poisoned {
			state.flow_engine.sample_operators();
		}
		ctx.schedule_once(interval, || FlowActorMessage::Sample);
	}

	fn publish_tick_holds(&self, cursor: CommitVersion, holds: OutputWatermarkHolds) {
		if holds.is_empty() {
			return;
		}
		assert!(
			cursor > CommitVersion(0),
			"flow {} ticked with an output watermark to publish before its first step moved the cursor off zero",
			self.flow_id.0
		);
		for hold in holds {
			self.substrate.output_watermarks.publish(hold.object, hold.output_watermark, cursor);
		}
	}

	fn dispatch_tick_commit(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		pending: Pending,
		holds: OutputWatermarkHolds,
	) {
		reifydb_assertions! {
			for (key, _) in pending.iter_sorted() {
				assert!(
					reifydb_flow_async::transaction::read::read_from(key)
						!= reifydb_flow_async::transaction::read::ReadFrom::Query,
					"flow {:?} committed {:?} on a tick, a key it reads back through the query pinned at its cursor, which never sees this commit",
					self.flow_id,
					reifydb_core::key::tag::KeyTag::of(key)
				);
			}
		}
		state.hold_cache = None;
		state.committing = true;
		state.waits.begin_commit(CommitWait::Tick);
		state.drain_after_commit = true;
		let self_ref = ctx.self_ref().clone();
		let output_watermarks = self.substrate.output_watermarks.clone();
		let reply: TickCommitReply = Box::new(move |result| {
			if let Ok(version) = result {
				for hold in holds {
					output_watermarks.publish(hold.object, hold.output_watermark, version);
				}
			}
			let _ = self_ref.send(FlowActorMessage::TickCommitted {
				result: result.map(|_| ()),
			});
		});
		if self.commit_target()
			.send(CommitterMessage::Tick {
				flow_id: self.flow_id,
				members: self.members.iter().map(|(member, _)| member.id).collect(),
				source: SourceVersion(state.cursor.0 + 1),
				pending,
				owned_queues: Arc::clone(&self.owned_queues),
				reply,
			})
			.is_err()
		{
			state.committing = false;
			state.waits.end_commit();
			if !ctx.is_cancelled() {
				panic!("flow {} committer stopped outside shutdown", self.flow_id.0);
			}
		}
	}

	#[instrument(name = "flow::actor::on_remove_expired", level = "trace", skip_all)]
	fn on_remove_expired(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		keys: Vec<EncodedKey>,
		visibility: RemoveVisibility,
	) {
		if keys.is_empty() {
			return;
		}
		if state.poisoned || state.pending_stop.is_some() {
			return;
		}
		let parked = state.expired.get_or_insert_with(Pending::new);
		match visibility {
			RemoveVisibility::Announced => parked.remove(keys),
			RemoveVisibility::Silent => {
				for key in keys {
					parked.remove_silent(key);
				}
			}
			RemoveVisibility::Unobserved => {
				for key in keys {
					parked.remove_unobserved(key);
				}
			}
		}
		self.start_expire(state, ctx);
	}

	#[instrument(name = "flow::actor::start_expire", level = "trace", skip_all)]
	fn start_expire(&self, state: &mut FlowActorState, ctx: &Context<FlowActorMessage>) {
		if state.expired.is_none() {
			return;
		}
		if state.poisoned || state.pending_stop.is_some() {
			state.expired = None;
			return;
		}
		if state.committing || state.backfilling {
			return;
		}
		let Some(pending) = state.expired.take() else {
			return;
		};
		reifydb_assertions! {
			for (key, _) in pending.iter_sorted() {
				assert!(
					reifydb_flow_async::transaction::read::read_from(key)
						!= reifydb_flow_async::transaction::read::ReadFrom::Query,
					"flow {:?} committed {:?} on an expire hand-off, a key it reads back through the query pinned at its cursor, which never sees this commit",
					self.flow_id,
					reifydb_core::key::tag::KeyTag::of(key)
				);
			}
			self.assert_owns_handed_keys(&pending);
		}
		state.hold_cache = None;
		state.committing = true;
		state.waits.begin_commit(CommitWait::Expire);
		state.drain_after_commit = true;
		let self_ref = ctx.self_ref().clone();
		let reply: TickCommitReply = Box::new(move |result| {
			let _ = self_ref.send(FlowActorMessage::ExpireCommitted {
				result: result.map(|_| ()),
			});
		});
		if self.commit_target()
			.send(CommitterMessage::Tick {
				flow_id: self.flow_id,
				members: self.members.iter().map(|(member, _)| member.id).collect(),
				source: SourceVersion(state.cursor.0 + 1),
				pending,
				owned_queues: Arc::clone(&self.owned_queues),
				reply,
			})
			.is_err()
		{
			state.committing = false;
			state.waits.end_commit();
			if !ctx.is_cancelled() {
				panic!("flow {} committer stopped outside shutdown", self.flow_id.0);
			}
		}
	}

	fn on_expire_committed(
		&self,
		state: &mut FlowActorState,
		ctx: &Context<FlowActorMessage>,
		result: Result<(), ValueError>,
	) {
		state.committing = false;
		state.waits.end_commit();
		match result {
			Ok(()) => {
				if take(&mut state.drain_after_commit) {
					let _ = ctx.self_ref().send(FlowActorMessage::Drain);
				}
			}
			Err(e) => self.retry_or_poison(state, ctx, Strike::Step, format!("expire commit failed: {e}")),
		}
	}

	#[cfg(reifydb_assertions)]
	fn assert_owns_handed_keys(&self, pending: &Pending) {
		let sinks: BTreeSet<ViewId> = self
			.flow
			.sink_views()
			.chain(self.members.iter().flat_map(|(member, _)| member.sink_views()))
			.collect();
		for (key, _) in pending.iter_sorted() {
			let tagged = TaggedKey::decode(key);
			let storage = match &tagged {
				Some(TaggedKey::Row(row)) => Some(row.storage),
				Some(TaggedKey::PartitionedRow(row)) => Some(row.storage),
				Some(TaggedKey::SeriesRow(row)) => Some(row.storage),
				Some(TaggedKey::PartitionedSeriesRow(row)) => Some(row.storage),
				_ => None,
			};
			let owned = match storage {
				Some(StorageId::View(id)) => sinks.contains(&id),
				Some(StorageId::Queue(id)) => self.owned_queues.contains(&id),
				_ => false,
			};
			assert!(
				owned,
				"flow {:?}: an expire hand-off carried a key this flow does not own: {:?} on {:?}",
				self.flow_id,
				tagged.as_ref().map(TaggedKey::kind),
				storage
			);
		}
	}

	fn stop_if_pending(&self, state: &mut FlowActorState) -> Directive {
		if state.committing {
			return Directive::Continue;
		}
		let Some((delete_checkpoint, reply)) = state.pending_stop.take() else {
			return Directive::Continue;
		};
		state.flow_engine.unregister_operator_metrics();
		state.waits.clear();
		self.on_stop(delete_checkpoint);
		self.health.clear(self.flow_id);
		(reply)();
		Directive::Stop
	}

	fn on_stop(&self, delete_checkpoint: bool) {
		if delete_checkpoint {
			let mut slice = FlowSlice::empty();
			slice.checkpoint_deletes.extend(self.unit_ids());
			let reply: SliceCommitReply = Box::new(|_| {});
			let _ = self.committer.send(CommitterMessage::Slice {
				slice,
				reply,
			});
		}
	}
}

fn hold_reads(
	state: &mut FlowActorState,
	cursor: CommitVersion,
	tables: StreamRead,
	reads: UpstreamReads,
	froms: &HashMap<FlowId, CommitVersion>,
) {
	state.held_reads.hold(ReadStream::Tables, cursor, tables);
	for (producer, upstream) in reads.reads {
		if let Some(from) = froms.get(&producer) {
			state.held_reads.hold(ReadStream::Upstream(producer), *from, upstream.read);
		}
	}
}

impl Actor for FlowActor {
	type State = FlowActorState;
	type Message = FlowActorMessage;

	fn init(&self, ctx: &Context<Self::Message>) -> Self::State {
		let mut flow_engine = self.build_flow_engine();
		let mut poisoned = match self.register_flow(&mut flow_engine) {
			Ok(()) => false,
			Err(e) => {
				error!(flow_id = self.flow_id.0, error = %e, "failed to register flow, poisoning");
				self.report_poisoned(ctx, format!("registration failed: {e}"));
				true
			}
		};
		let lookup_lease = match self.restore_lookup_lease() {
			Ok(lease) => lease,
			Err(e) => {
				error!(flow_id = self.flow_id.0, error = %e, "failed to take the lookup lease, poisoning");
				self.report_poisoned(ctx, format!("lookup lease failed: {e}"));
				poisoned = true;
				None
			}
		};

		self.publish_position(self.initial_cursor);

		ctx.schedule_once(self.tick_interval(), || FlowActorMessage::Tick);
		if let Some(interval) = self.sample_interval() {
			ctx.schedule_once(interval, || FlowActorMessage::Sample);
		}
		if self.initial_cursor > CommitVersion::BEFORE_FIRST {
			let _ = ctx.self_ref().send(FlowActorMessage::PublishRestoredOutputWatermarks);
		}

		let state = FlowActorState {
			flow_engine,
			pending_stop: None,
			source_objects: self.initial_source_objects.clone(),
			completeness_objects: self.initial_completeness_objects.clone(),
			cursor: self.initial_cursor,
			cursor_lsn: self.initial_cursor_lsn,
			pending_lsn: self.initial_cursor_lsn,
			released: (CommitVersion(0), Lsn::new(0)),
			durable_cursor: self.initial_cursor,
			committing: false,
			awaiting_load: false,
			poisoned,
			retry_count: 0,
			step_retry_count: 0,
			pending_holds: OutputWatermarkHolds::new(),
			drain_after_commit: false,
			last_checkpoint_at: self.clock.now(),
			checkpoint_replies: Vec::new(),
			view_cursors: HashMap::new(),
			pending_view_cursors: HashMap::new(),
			asked: HashMap::new(),
			read_cache: ReadCache::default(),
			held_reads: HeldReads::default(),
			loading_from: self.initial_cursor,
			backfilling: self.backfill,
			snapshot: None,
			lookup_lease,
			hold_cache: None,
			backlog: false,
			split: None,
			expired: None,
			waits: WaitSpans::default(),
		};

		if !state.poisoned {
			let _ = ctx.self_ref().send(FlowActorMessage::Drain);
		}

		state
	}

	fn handle(&self, state: &mut Self::State, msg: Self::Message, ctx: &Context<Self::Message>) -> Directive {
		let _handling = trace_span!("flow::actor::handle", kind = message_kind(&msg)).entered();
		match msg {
			FlowActorMessage::Drain => {
				self.on_drain(state, ctx);
				Directive::Continue
			}
			FlowActorMessage::Wake => {
				if !state.poisoned {
					ctx.schedule_once(self.wake_coalesce, || FlowActorMessage::TrailingWake);
					if state.committing || state.awaiting_load {
						state.drain_after_commit = true;
					} else {
						let _ = ctx.self_ref().send(FlowActorMessage::Drain);
					}
				}
				Directive::Continue
			}
			FlowActorMessage::TrailingWake => {
				if !state.poisoned && self.wake_pending.load(Ordering::SeqCst) {
					ctx.schedule_once(self.wake_coalesce, || FlowActorMessage::TrailingWake);
					if state.committing || state.awaiting_load {
						state.drain_after_commit = true;
					} else {
						let _ = ctx.self_ref().send(FlowActorMessage::Drain);
					}
				}
				Directive::Continue
			}
			FlowActorMessage::Loaded {
				outcome,
			} => {
				self.on_loaded(state, ctx, outcome);
				Directive::Continue
			}
			FlowActorMessage::Tick => {
				self.on_tick(state, ctx);
				Directive::Continue
			}
			FlowActorMessage::Sample => {
				self.on_sample(state, ctx);
				Directive::Continue
			}
			FlowActorMessage::PublishRestoredOutputWatermarks => {
				self.on_publish_restored_output_watermarks(state);
				Directive::Continue
			}
			FlowActorMessage::UpdateSources {
				source_objects,
				completeness_objects,
			} => {
				state.source_objects = source_objects;
				state.completeness_objects = completeness_objects;
				if !state.poisoned && !state.committing {
					let _ = ctx.self_ref().send(FlowActorMessage::Drain);
				}
				Directive::Continue
			}
			FlowActorMessage::SliceCommitted {
				advance_to,
				more,
				result,
				committed,
			} => {
				self.on_slice_committed(state, ctx, advance_to, more, result, committed);
				self.start_expire(state, ctx);
				self.stop_if_pending(state)
			}
			FlowActorMessage::TickCommitted {
				result,
			} => {
				self.on_tick_committed(state, ctx, result);
				self.start_expire(state, ctx);
				self.stop_if_pending(state)
			}
			FlowActorMessage::RemoveExpired {
				keys,
				visibility,
			} => {
				self.on_remove_expired(state, ctx, keys, visibility);
				Directive::Continue
			}
			FlowActorMessage::ExpireCommitted {
				result,
			} => {
				self.on_expire_committed(state, ctx, result);
				self.start_expire(state, ctx);
				self.stop_if_pending(state)
			}
			FlowActorMessage::CheckpointNow {
				reply,
			} => {
				if state.poisoned || state.backfilling || state.awaiting_load {
					return Directive::Continue;
				}
				if state.committing {
					state.checkpoint_replies.push(reply);
				} else if state.cursor > state.durable_cursor {
					state.checkpoint_replies.push(reply);
					state.last_checkpoint_at = self.clock.now();
					self.checkpoint_cursor(state, ctx);
				}
				Directive::Continue
			}
			FlowActorMessage::Stop {
				delete_checkpoint,
				reply,
			} => {
				state.expired = None;
				state.pending_stop = Some((delete_checkpoint, reply));
				self.stop_if_pending(state)
			}
		}
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new().batch_size(self.batch_size)
	}
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
