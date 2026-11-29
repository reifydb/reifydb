// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(test)]
use std::cell::RefCell;
use std::{
	collections::{BTreeMap, BTreeSet},
	iter::once,
	mem::take,
	sync::{
		Arc,
		atomic::{AtomicUsize, Ordering},
	},
};

use reifydb_catalog::catalog::Catalog;
use reifydb_core::{
	actors::flow::{FlowActorHandle, FlowActorMessage},
	commit::{
		loader::CommitLoaderMessage,
		position::ReaderPosition,
		queue::{CommitPull, CommitQueue, CommitQueuePosition, lsn_through},
	},
	common::{CommitVersion, SourceVersion},
	flow::{dag::FlowDag, operator::OperatorDef},
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			flow::{FlowId, FlowStatus, OperatorId},
			id::{QueueId, ViewId},
			object::ObjectId,
			storage::StorageId,
			view::{View, ViewKind},
		},
		commit::{CommitEntry, CommitFloor, CommitLog, Loaded},
		operator::FlowCheckpoint,
	},
	key::{
		any::TaggedKey, bound::TaggedKeyBoundRange, catalog::ViewKey, partition::PartitionKey, queue::QueueKey,
		ringbuffer::RingBufferMetadataKey,
	},
	retry::RetryStrategy,
	return_internal_error,
};
use reifydb_engine::{engine::StandardEngine, lift::entry_changed_objects, vm::flow_lineage::ViewLineage};
use reifydb_flow::analyzer::FlowGraphAnalyzer;
use reifydb_flow_async::{operator::metrics::OperatorMetricsRegistry, transaction::substrate::FlowSubstrate};
use reifydb_runtime::{
	actor::{
		context::Context,
		mailbox::{ActorRef, SendError},
		system::{ActorConfig, ActorHandle, ActorSpawner},
		traits::{Actor, Directive},
	},
	context::{clock::Clock, transaction::TransactionContext},
};
use reifydb_store_operator::{
	error::StoreOperatorError,
	store::{OperatorStore, pin::CheckpointPin},
};
use reifydb_transaction::{
	multi::{RangeScope, lease::VersionLeaseGuard},
	transaction::{Transaction, command::CommandTransaction},
};
use reifydb_value::{
	byte_size::ByteSize,
	error::ValueError,
	reifydb_assertions,
	value::{datetime::DateTime, duration::Duration, identity::IdentityId},
};
use reifydb_wal::lsn::Lsn;
use tracing::{debug, error};

use crate::{
	builder::CustomOperators,
	commit::committer::{CommitterMessage, FlowSlice, SliceCommitReply},
	control::{
		actor::{FlowActor, FlowActorParams},
		health::{FlowHealthRegistry, StallWatch},
	},
	discovery::{
		ddl::{DroppedView, extract_deleted_flow_ids, extract_dropped_views, extract_new_flows},
		routing,
	},
	marker::MarkerMap,
	progress::{
		output_watermark,
		pull_limit::PullLimit,
		tracker::{FlowPositionTracker, FlowWaker, FoldShape, ObjectVersionTracker},
	},
};

const LOOKUP_HISTORY_BATCH_BYTES: u64 = 64 * 1024 * 1024;
const FLOW_RETRY_LIMIT: u32 = 3;

const FLOW_RETRY_BACKOFF_MS: u64 = 50;

const FLOW_STALL_TIMEOUT_MS: i64 = 30_000;

const FLOW_STALL_CHECK_INTERVAL_MS: i64 = 1_000;

pub type FlowSupervisorHandle = ActorHandle<FlowSupervisorMessage>;

pub enum FlowSupervisorMessage {
	Bootstrap {
		scan_from: CommitVersion,
		scan_lease: VersionLeaseGuard,
	},

	Wake,

	WakeAll,

	PersistOutputWatermarks,

	CheckStalls,

	Reform {
		head: FlowId,
		dropped: Vec<FlowId>,
	},

	RemoveDropped {
		dropped: Vec<DroppedView>,
	},

	Join {
		head: FlowId,
		joiners: Vec<(FlowId, ViewId)>,
	},

	TryJoin,

	Loaded {
		outcome: Result<Loaded, ValueError>,
	},

	Poisoned {
		flows: Vec<FlowId>,
		reason: String,
	},

	Stopped,
}

pub struct FlowSupervisorParams {
	pub engine: StandardEngine,
	pub committers: Vec<ActorRef<CommitterMessage>>,
	pub terminal_committers: Vec<ActorRef<CommitterMessage>>,
	pub queue: CommitQueue,
	pub queue_position: CommitQueuePosition,
	pub loader: ActorRef<CommitLoaderMessage>,
	pub log: Arc<dyn CommitLog>,
	pub log_floor: Arc<dyn CommitFloor>,
	pub control: PullLimit,
	pub polled_through: ReaderPosition,
	pub view_lineage: ViewLineage,
	pub tracker: ObjectVersionTracker,
	pub flow_tracker: FlowPositionTracker,
	pub health: FlowHealthRegistry,
	pub custom_operators: CustomOperators,
	pub substrate: FlowSubstrate,
	pub operator_metrics: OperatorMetricsRegistry,
	pub clock: Clock,
	pub spawner: ActorSpawner,
	pub pull_batch_bytes: ByteSize,
	pub load_batch_bytes: ByteSize,
	pub checkpoint_lag: u64,
	pub checkpoint_max_age: Duration,
	pub output_watermark_persist: Duration,
	pub markers: Option<MarkerMap>,
}

pub struct FlowSupervisor {
	engine: StandardEngine,
	committers: Vec<ActorRef<CommitterMessage>>,
	terminal_committers: Vec<ActorRef<CommitterMessage>>,
	queue: CommitQueue,
	queue_position: CommitQueuePosition,
	loader: ActorRef<CommitLoaderMessage>,
	log: Arc<dyn CommitLog>,
	log_floor: Arc<dyn CommitFloor>,
	control: PullLimit,
	polled_through: ReaderPosition,
	view_lineage: ViewLineage,
	tracker: ObjectVersionTracker,
	flow_tracker: FlowPositionTracker,
	health: FlowHealthRegistry,
	custom_operators: CustomOperators,
	substrate: FlowSubstrate,
	operator_metrics: OperatorMetricsRegistry,
	clock: Clock,
	spawner: ActorSpawner,
	pull_batch_bytes: ByteSize,
	load_batch_bytes: ByteSize,
	checkpoint_lag: u64,
	checkpoint_max_age: Duration,
	output_watermark_persist: Duration,
	full_wake_interval: Duration,
	markers: Option<MarkerMap>,
}

pub struct SupervisorState {
	analyzer: FlowGraphAnalyzer,
	flows: BTreeMap<FlowId, FlowActorHandle>,
	sources: BTreeMap<FlowId, Arc<BTreeSet<ObjectId>>>,
	owned_queues: BTreeMap<FlowId, Arc<BTreeSet<QueueId>>>,
	scan_cursor: CommitVersion,
	scan_lsn: Lsn,
	scan_lease: Option<VersionLeaseGuard>,
	loading: bool,
	start_lsns: BTreeMap<FlowId, Lsn>,
	last_log_floor_at: DateTime,
	wake_sets: BTreeMap<ObjectId, BTreeSet<FlowId>>,
	full_wake_armed: bool,
	stall_watches: BTreeMap<FlowId, StallWatch>,
	units: BTreeMap<FlowId, routing::FusedUnit>,
	joining: bool,
	stops_in_flight: usize,
}

enum FlowStart {
	Resume(FlowCheckpoint),
	Backfill(CommitVersion, Lsn, VersionLeaseGuard, CheckpointPin),
}

type PreparedFlow = (FlowDag, FlowStart, Arc<BTreeSet<ObjectId>>, Option<Arc<BTreeSet<u64>>>);

impl FlowSupervisor {
	pub fn new(params: FlowSupervisorParams) -> Self {
		let full_wake_interval = params.engine.catalog().get_config_duration(ConfigKey::FlowFullWakeInterval);
		Self {
			engine: params.engine,
			committers: params.committers,
			terminal_committers: params.terminal_committers,
			queue: params.queue,
			queue_position: params.queue_position,
			loader: params.loader,
			log: params.log,
			log_floor: params.log_floor,
			control: params.control,
			polled_through: params.polled_through,
			view_lineage: params.view_lineage,
			tracker: params.tracker,
			flow_tracker: params.flow_tracker,
			health: params.health,
			custom_operators: params.custom_operators,
			substrate: params.substrate,
			operator_metrics: params.operator_metrics,
			clock: params.clock,
			spawner: params.spawner,
			pull_batch_bytes: params.pull_batch_bytes,
			load_batch_bytes: params.load_batch_bytes,
			checkpoint_lag: params.checkpoint_lag,
			checkpoint_max_age: params.checkpoint_max_age,
			output_watermark_persist: params.output_watermark_persist,
			full_wake_interval,
			markers: params.markers,
		}
	}

	fn handle_bootstrap(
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
			owned.extend(flow.get_operator_ids());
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
		let resumed: Vec<(FlowId, FlowCheckpoint)> =
			to_spawn.iter().filter_map(|(flow, checkpoint)| checkpoint.map(|at| (flow.id, at))).collect();
		let units = self.form_units(state, &to_spawn);
		let closure = state.analyzer.get_dependency_graph().upstream_closure();
		let mut prepared: Vec<PreparedFlow> = Vec::with_capacity(to_spawn.len());
		for (flow, checkpoint) in to_spawn {
			let flow_id = flow.id;
			let source_objects = self.compute_source_objects(state, flow_id, &registered);
			let completeness_objects = self.compute_completeness_objects(state, flow_id, &closure);
			state.sources.insert(flow_id, source_objects.clone());
			self.flow_tracker.set_source_count(flow_id, source_objects.len());
			self.publish_upstreams(state, flow_id);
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
			self.publish_routing(state, unit.head);
		}
		self.restore_lookup_history(&resumed);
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
		state.wake_sets = wake_sets(&state.sources, &self.flow_tracker);
		self.polled_through.store(scan_cursor);
	}

	fn hydrate_output_watermarks(&self) {
		match output_watermark::hydrate(
			&Arc::new(TransactionContext::system(self.engine.runtime_context().clone())),
			&self.engine.single().read_store(),
		) {
			Ok(entries) => {
				if !entries.is_empty() {
					debug!(count = entries.len(), "hydrated output watermarks");
				}
				self.substrate.output_watermarks.hydrate(entries);
			}
			Err(e) => panic!("flow supervisor cannot hydrate output watermarks: {e}"),
		}
	}

	fn handle_persist_output_watermarks(&self, ctx: &Context<FlowSupervisorMessage>) {
		output_watermark::sweep(
			&Arc::new(TransactionContext::system(self.engine.runtime_context().clone())),
			self.engine.single(),
			&self.substrate.output_watermarks,
		);
		ctx.schedule_once(self.output_watermark_persist, || FlowSupervisorMessage::PersistOutputWatermarks);
	}

	fn handle_wake(&self, state: &mut SupervisorState, ctx: &Context<FlowSupervisorMessage>) {
		self.queue_position.disarm();
		if state.loading || state.joining || state.stops_in_flight > 0 {
			return;
		}

		let released = self.queue.released();
		let released_version = released.0;
		let done_until = self.engine.done_until();
		let bound = released_version.min(done_until);
		if released_version > done_until {
			let self_ref = ctx.self_ref().clone();
			self.engine.notify_on_mark(
				released_version,
				Box::new(move || {
					let _ = self_ref.send(FlowSupervisorMessage::Wake);
				}),
			);
		}
		if bound <= state.scan_cursor {
			return;
		}

		match self.queue.pull(state.scan_cursor, bound, ByteSize::from_bytes(u64::MAX)) {
			CommitPull::Hit {
				entries,
				advance_to,
				..
			} => self.scan(state, ctx, &entries, advance_to, released),
			CommitPull::Behind => self.request_load(state, ctx, bound),
		}
	}

	fn request_load(
		&self,
		state: &mut SupervisorState,
		ctx: &Context<FlowSupervisorMessage>,
		bound: CommitVersion,
	) {
		state.loading = true;
		let self_ref = ctx.self_ref().clone();
		if self.loader
			.send(CommitLoaderMessage::Fetch {
				after: (state.scan_cursor, state.scan_lsn),
				up_to: bound,
				budget: self.load_batch_bytes,
				reply: Box::new(move |outcome| {
					let _ = self_ref.send(FlowSupervisorMessage::Loaded {
						outcome,
					});
				}),
			})
			.is_err()
		{
			panic!(
				"flow supervisor fell behind the commit queue at version {} but the commit loader is stopped",
				state.scan_cursor.0
			);
		}
	}

	fn handle_loaded(
		&self,
		state: &mut SupervisorState,
		ctx: &Context<FlowSupervisorMessage>,
		outcome: Result<Loaded, ValueError>,
	) {
		state.loading = false;
		let loaded = outcome.unwrap_or_else(|e| {
			panic!("flow supervisor could not load commits after version {}: {e}", state.scan_cursor.0)
		});
		if !state.joining && state.stops_in_flight == 0 && loaded.advance_to > state.scan_cursor {
			self.scan(state, ctx, &loaded.entries, loaded.advance_to, (CommitVersion(0), Lsn::new(0)));
		}
		let _ = ctx.self_ref().send(FlowSupervisorMessage::Wake);
	}

	fn scan(
		&self,
		state: &mut SupervisorState,
		ctx: &Context<FlowSupervisorMessage>,
		entries: &[Arc<CommitEntry>],
		advance_to: CommitVersion,
		released: (CommitVersion, Lsn),
	) {
		let changed = self.update_tracker(entries);
		self.process_ddl(state, entries, ctx);

		let scan_lease = self.engine.acquire_version_lease(advance_to).unwrap_or_else(|e| {
			panic!(
				"flow supervisor failed to move its scan lease from {} to {}: {e}",
				state.scan_cursor.0, advance_to.0
			)
		});
		state.scan_lease = Some(scan_lease);
		let scanned_from = state.scan_cursor;
		state.scan_lsn = lsn_through(entries, advance_to, state.scan_lsn, released);
		state.scan_cursor = advance_to;
		self.control.store(advance_to);
		self.polled_through.store(advance_to);

		let now = self.clock.now();
		if now - state.last_log_floor_at >= self.checkpoint_max_age {
			self.evict_queue(state);
			self.advance_flow_log_floor(state);
			state.last_log_floor_at = now;
		}

		let mut targets = wake_targets(&state.wake_sets, &changed);
		targets.extend(state.flows.keys().copied().filter(|flow_id| {
			self.flow_tracker
				.last_commit(*flow_id)
				.is_some_and(|commit| commit > scanned_from && commit <= advance_to)
		}));
		self.flow_tracker.wake_flows(targets);
		if !state.full_wake_armed {
			state.full_wake_armed = true;
			ctx.schedule_once(self.full_wake_interval, || FlowSupervisorMessage::WakeAll);
		}
	}

	fn evict_queue(&self, state: &SupervisorState) {
		let position = match self.engine.operator_state().lowest_checkpoint() {
			Ok(Some(checkpoint)) => checkpoint.min(state.scan_cursor),
			Ok(None) => state.scan_cursor,
			Err(e) => panic!("flow supervisor cannot read the lowest flow checkpoint: {e}"),
		};
		self.queue_position.advance(position);
	}

	fn handle_poisoned(
		&self,
		state: &mut SupervisorState,
		flows: Vec<FlowId>,
		reason: String,
		ctx: &Context<FlowSupervisorMessage>,
	) {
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
			if sent.is_err() && !ctx.is_cancelled() {
				panic!("flow supervisor could not queue the downstream poison of view {}", view.0);
			}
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
				Ok(Some(dag)) => owned.extend(dag.get_operator_ids()),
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

	fn advance_flow_log_floor(&self, state: &mut SupervisorState) {
		let operators = self.engine.operator_state();
		let (log_floor, waiting) = flow_log_floor(&operators, state.scan_lsn, take(&mut state.start_lsns));
		state.start_lsns = waiting;
		if log_floor > Lsn::new(0) {
			self.log_floor.advance(log_floor);
		}
	}

	fn handle_check_stalls(&self, state: &mut SupervisorState, ctx: &Context<FlowSupervisorMessage>) {
		ctx.schedule_once(Duration::from_milliseconds(FLOW_STALL_CHECK_INTERVAL_MS).unwrap(), || {
			FlowSupervisorMessage::CheckStalls
		});
		self.try_join(state, ctx);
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

	fn handle_wake_all(&self, state: &mut SupervisorState) {
		state.full_wake_armed = false;
		self.flow_tracker.wake_flows_now(state.flows.keys().copied());
	}

	fn process_ddl(
		&self,
		state: &mut SupervisorState,
		items: &[Arc<CommitEntry>],
		ctx: &Context<FlowSupervisorMessage>,
	) {
		let deleted = extract_deleted_flow_ids(items);
		let gate = RemoveDroppedGate::new(extract_dropped_views(items), ctx.self_ref().clone());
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
			if handle
				.actor_ref()
				.send(FlowActorMessage::Stop {
					delete_checkpoint: false,
					reply,
				})
				.is_err()
			{
				panic!("unit {} stopped before it could be re-formed", head.0);
			}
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
			let retired = match retire_flow(&operators, &mut state.flows, *flow_id, reply) {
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
		let closure = if changed || !to_spawn.is_empty() {
			state.analyzer.get_dependency_graph().upstream_closure()
		} else {
			BTreeMap::new()
		};
		let mut prepared: Vec<PreparedFlow> = Vec::with_capacity(to_spawn.len());
		for (flow, version, lsn, lease) in to_spawn {
			let flow_id = flow.id;
			let source_objects = self.compute_source_objects(state, flow_id, &registered);
			let completeness_objects = self.compute_completeness_objects(state, flow_id, &closure);
			state.sources.insert(flow_id, source_objects.clone());
			self.flow_tracker.set_source_count(flow_id, source_objects.len());
			self.publish_upstreams(state, flow_id);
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

		if changed {
			let registered: BTreeSet<FlowId> = state.flows.keys().copied().collect();
			let flow_ids: Vec<FlowId> = state.flows.keys().copied().collect();
			for flow_id in flow_ids {
				let source_objects = self.compute_source_objects(state, flow_id, &registered);
				let completeness_objects = self.compute_completeness_objects(state, flow_id, &closure);
				state.sources.insert(flow_id, source_objects.clone());
				self.flow_tracker.set_source_count(flow_id, source_objects.len());
				self.publish_routing(state, flow_id);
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

	fn handle_reform(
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

	fn handle_stopped(&self, state: &mut SupervisorState, ctx: &Context<FlowSupervisorMessage>) {
		if state.stops_in_flight == 0 {
			panic!("flow supervisor got a stop reply while it counts no stop in flight");
		}
		state.stops_in_flight -= 1;
		if state.stops_in_flight == 0 {
			let _ = ctx.self_ref().send(FlowSupervisorMessage::Wake);
		}
	}

	fn handle_remove_dropped(&self, dropped: Vec<DroppedView>) {
		let ids: Vec<u64> = dropped.iter().map(|item| item.view.0).collect();
		let mut txn = self.engine.begin_command(IdentityId::system()).unwrap_or_else(|e| {
			panic!("flow supervisor cannot open a transaction to clean up dropped views {ids:?}: {e}")
		});
		for item in &dropped {
			remove_view_keys(&mut txn, item.view, item.queue).unwrap_or_else(|e| {
				panic!("flow supervisor cannot clean up dropped view {}: {e}", item.view.0)
			});
		}
		if let Err(e) = txn.commit() {
			panic!("flow supervisor cannot commit the cleanup of dropped views {ids:?}: {e}");
		}
	}

	fn try_join(&self, state: &mut SupervisorState, ctx: &Context<FlowSupervisorMessage>) {
		if state.joining {
			return;
		}
		let graph = state.analyzer.get_dependency_graph();
		let view_kind = |view_id| self.engine.catalog().cache().find_view(view_id).map(|v| v.kind());
		let ringbuffer: BTreeSet<FlowId> = state
			.analyzer
			.flows()
			.iter()
			.filter(|flow| {
				flow.get_operator_ids().any(|id| {
					flow.get_operator(&id).is_some_and(|node| {
						matches!(node.ty, OperatorDef::SinkRingBufferView { .. })
					})
				})
			})
			.map(|flow| flow.id)
			.collect();
		let mut candidates: BTreeSet<FlowId> = state.flows.keys().copied().collect();
		for unit in state.units.values() {
			candidates.extend(unit.members.iter().map(|(member, _)| *member));
		}
		let operators = self.engine.operator_state();
		for unit in routing::fused_units(graph, &candidates, &view_kind, &|flow| ringbuffer.contains(&flow)) {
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
			let Some(head_at) = stored_checkpoint(&operators, unit.head) else {
				continue;
			};
			let lagging: Vec<FlowId> = joiners
				.iter()
				.map(|(member, _)| *member)
				.filter(|member| {
					!stored_checkpoint(&operators, *member)
						.is_some_and(|at| at.version >= head_at.version)
				})
				.collect();
			if !lagging.is_empty() {
				for member in lagging {
					let self_ref = ctx.self_ref().clone();
					let reply = Box::new(move || {
						let _ = self_ref.send(FlowSupervisorMessage::TryJoin);
					});
					let handle = state.flows.get(&member).expect("a lagging joiner is running");
					if handle
						.actor_ref()
						.send(FlowActorMessage::CheckpointNow {
							reply,
						})
						.is_err()
					{
						panic!(
							"flow {} stopped before it could checkpoint for unit {}",
							member.0, unit.head.0
						);
					}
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
			if handle
				.actor_ref()
				.send(FlowActorMessage::Stop {
					delete_checkpoint: false,
					reply,
				})
				.is_err()
			{
				panic!("flow {} stopped before it could join unit {}", flow_id.0, head.0);
			}
		}
	}

	fn handle_join(
		&self,
		state: &mut SupervisorState,
		head: FlowId,
		joiners: Vec<(FlowId, ViewId)>,
		ctx: &Context<FlowSupervisorMessage>,
	) {
		state.joining = false;
		let _ = ctx.self_ref().send(FlowSupervisorMessage::Wake);
		let operators = self.engine.operator_state();
		let known = |flow_id: FlowId| {
			self.engine.catalog().cache().find_flow(flow_id).is_some()
				&& state.analyzer.flows().iter().any(|flow| flow.id == flow_id)
		};
		let fused = known(head)
			&& stored_checkpoint(&operators, head).is_some_and(|head_at| {
				joiners.iter().all(|(member, _)| {
					known(*member)
						&& stored_checkpoint(&operators, *member)
							.is_some_and(|at| at.version >= head_at.version)
				})
			});
		if fused {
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
				.extend(joiners.iter().copied());
		}
		self.respawn(state, head, ctx);
		if !fused {
			for (member, _) in &joiners {
				self.respawn(state, *member, ctx);
			}
		}
		state.wake_sets = wake_sets(&state.sources, &self.flow_tracker);
		debug!(flow_id = head.0, fused, "a join attempt finished");
	}

	fn respawn(&self, state: &mut SupervisorState, flow_id: FlowId, ctx: &Context<FlowSupervisorMessage>) {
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
		self.publish_routing(state, flow_id);
		self.spawn_flow(state, flow, members, source_objects, completeness_objects, start, ctx);
	}

	fn restore_lookup_history(&self, resumed: &[(FlowId, FlowCheckpoint)]) {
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

	fn load_flow_at(&self, flow_id: FlowId, version: CommitVersion) -> (FlowDag, VersionLeaseGuard) {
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

	fn is_transactional_flow(&self, flow: &FlowDag) -> bool {
		flow.sink_views().any(|view| {
			self.engine
				.catalog()
				.cache()
				.find_view(view)
				.is_some_and(|def| def.kind() == ViewKind::Transactional)
		})
	}

	fn publish_lineage(&self, state: &SupervisorState) {
		self.view_lineage.publish(state.analyzer.get_dependency_graph().upstream_closure());
	}

	fn compute_completeness_objects(
		&self,
		state: &SupervisorState,
		flow_id: FlowId,
		closure: &BTreeMap<ViewId, BTreeSet<ObjectId>>,
	) -> Option<Arc<BTreeSet<u64>>> {
		let graph = state.analyzer.get_dependency_graph();
		routing::flow_completeness_objects(graph, flow_id, closure).map(Arc::new)
	}

	fn compute_source_objects(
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

	fn form_units(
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

	fn publish_routing(&self, state: &SupervisorState, flow_id: FlowId) {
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

	fn spawn_flow(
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
			batch_size: self.engine.catalog().get_config_uint2(ConfigKey::FlowActorBatchSize) as usize,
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

	fn publish_upstreams(&self, state: &SupervisorState, flow_id: FlowId) {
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

	fn update_tracker(&self, entries: &[Arc<CommitEntry>]) -> BTreeSet<ObjectId> {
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

struct RemoveDroppedGate {
	left: AtomicUsize,
	dropped: Vec<DroppedView>,
	supervisor: ActorRef<FlowSupervisorMessage>,
}

impl RemoveDroppedGate {
	fn new(dropped: Vec<DroppedView>, supervisor: ActorRef<FlowSupervisorMessage>) -> Arc<Self> {
		Arc::new(Self {
			left: AtomicUsize::new(1),
			dropped,
			supervisor,
		})
	}

	fn hold(self: &Arc<Self>) -> Box<dyn FnOnce() + Send> {
		self.left.fetch_add(1, Ordering::AcqRel);
		let gate = self.clone();
		Box::new(move || gate.release())
	}

	fn release(&self) {
		if self.left.fetch_sub(1, Ordering::AcqRel) == 1 && !self.dropped.is_empty() {
			let _ = self.supervisor.send(FlowSupervisorMessage::RemoveDropped {
				dropped: self.dropped.clone(),
			});
		}
	}
}

fn retire_flow(
	operators: &OperatorStore,
	flows: &mut BTreeMap<FlowId, FlowActorHandle>,
	flow_id: FlowId,
	reply: Box<dyn FnOnce() + Send>,
) -> Result<bool, StoreOperatorError> {
	let Some(handle) = flows.remove(&flow_id) else {
		operators.checkpoint_remove(flow_id)?;
		reply();
		return Ok(false);
	};
	let sent = handle.actor_ref().send(FlowActorMessage::Stop {
		delete_checkpoint: true,
		reply,
	});
	if let Err(SendError::Closed(unsent) | SendError::Full(unsent)) = sent {
		operators.checkpoint_remove(flow_id)?;
		if let FlowActorMessage::Stop {
			reply,
			..
		} = unsent
		{
			reply();
		}
	}
	Ok(true)
}

fn owned_queues_of(catalog: &Catalog, txn: &mut Transaction<'_>, flow: &FlowDag) -> Arc<BTreeSet<QueueId>> {
	let mut queues = BTreeSet::new();
	for view in flow.sink_views() {
		match catalog.find_view(txn, view) {
			Ok(Some(View::Queue(q))) => {
				queues.insert(q.queue);
			}
			Ok(Some(_)) => {}
			Ok(None) => panic!(
				"flow {} cannot resolve its sink view {} to find the queue it owns",
				flow.id.0, view.0
			),
			Err(e) => panic!("flow {} cannot read its sink view {}: {e}", flow.id.0, view.0),
		}
	}
	Arc::new(queues)
}

fn queues_at_spawn(
	owned: &BTreeMap<FlowId, Arc<BTreeSet<QueueId>>>,
	flow_id: FlowId,
	members: &[FlowId],
) -> Arc<BTreeSet<QueueId>> {
	let mut queues = BTreeSet::new();
	for id in once(&flow_id).chain(members) {
		let Some(set) = owned.get(id) else {
			panic!("flow {} has no resolved queue set at spawn", id.0);
		};
		queues.extend(set.iter().copied());
	}
	Arc::new(queues)
}

fn wake_sets(
	sources: &BTreeMap<FlowId, Arc<BTreeSet<ObjectId>>>,
	tracker: &FlowPositionTracker,
) -> BTreeMap<ObjectId, BTreeSet<FlowId>> {
	let mut sets: BTreeMap<ObjectId, BTreeSet<FlowId>> = BTreeMap::new();
	for (flow_id, objects) in sources {
		let mut closure = BTreeSet::from([*flow_id]);
		let mut pending = vec![*flow_id];
		while let Some(reader) = pending.pop() {
			for producer in tracker.upstreams(reader).keys() {
				if closure.insert(*producer) {
					pending.push(*producer);
				}
			}
		}
		for object in objects.iter() {
			sets.entry(*object).or_default().extend(closure.iter().copied());
		}
	}
	sets
}

fn wake_targets(sets: &BTreeMap<ObjectId, BTreeSet<FlowId>>, changed: &BTreeSet<ObjectId>) -> BTreeSet<FlowId> {
	changed.iter().filter_map(|object| sets.get(object)).flatten().copied().collect()
}

fn stored_checkpoint(operators: &OperatorStore, flow_id: FlowId) -> Option<FlowCheckpoint> {
	match operators.checkpoint_get(flow_id) {
		Ok(checkpoint) => checkpoint.filter(|checkpoint| checkpoint.version > CommitVersion(0)),
		Err(err) => panic!("flow {} checkpoint unreadable at bootstrap: {err}", flow_id.0),
	}
}

fn remove_view_keys(txn: &mut CommandTransaction, view: ViewId, queue: Option<QueueId>) -> Result<usize, ValueError> {
	let mut stream =
		txn.range(RingBufferMetadataKey::full_scan_for_storage(StorageId::View(view)), RangeScope::All, 1024)?;
	let mut ring_keys = Vec::new();
	for entry in stream.by_ref() {
		let TaggedKey::RingBufferMetadata(key) = entry?.key else {
			return_internal_error!(
				"ring buffer metadata scan yielded a key that is not a RingBufferMetadataKey"
			);
		};
		ring_keys.push(key);
	}
	drop(stream);
	let mut removed = ring_keys.len();
	for key in ring_keys {
		txn.remove(vec![(key.clone().into(), None)])?;
	}

	let mut stream = txn.range(PartitionKey::full_scan(ObjectId::View(view)), RangeScope::All, 1024)?;
	let mut view_keys = Vec::new();
	for entry in stream.by_ref() {
		let TaggedKey::Partition(key) = entry?.key else {
			return_internal_error!("partition scan yielded a key that is not a PartitionKey");
		};
		view_keys.push(key);
	}
	drop(stream);
	removed += view_keys.len();
	for key in view_keys {
		txn.remove(vec![(key.clone().into(), None)])?;
	}
	if let Some(queue) = queue {
		let mut stream = txn.range(PartitionKey::full_scan(ObjectId::Queue(queue)), RangeScope::All, 1024)?;
		let mut queue_keys = Vec::new();
		for entry in stream.by_ref() {
			let TaggedKey::Partition(key) = entry?.key else {
				return_internal_error!("partition scan yielded a key that is not a PartitionKey");
			};
			queue_keys.push(key);
		}
		drop(stream);
		removed += queue_keys.len();
		for key in queue_keys {
			txn.remove(vec![(key.clone().into(), None)])?;
		}
	}

	reifydb_assertions! {
		let mut leftover = txn.range(
			reifydb_core::key::series::SeriesPartitionMetadataKey::full_scan(StorageId::View(view)),
			RangeScope::All,
			1,
		)?;
		assert!(
			leftover.next().is_none(),
			"dropped view {} still has series partition metadata",
			view.0
		);
		drop(leftover);
	}

	Ok(removed)
}

fn remove_orphan_view_keys(engine: &StandardEngine) -> Result<(), ValueError> {
	let mut txn = engine.begin_command(IdentityId::system())?;

	let mut views: BTreeSet<ViewId> = BTreeSet::new();
	let mut queues: BTreeSet<QueueId> = BTreeSet::new();
	let mut stream = txn.range(TaggedKeyBoundRange::kind(RingBufferMetadataKey::TAG), RangeScope::All, 1024)?;
	for entry in stream.by_ref() {
		if let TaggedKey::RingBufferMetadata(key) = entry?.key
			&& let StorageId::View(view) = key.storage
		{
			views.insert(view);
		}
	}
	drop(stream);
	let mut stream = txn.range(TaggedKeyBoundRange::kind(PartitionKey::TAG), RangeScope::All, 1024)?;
	for entry in stream.by_ref() {
		if let TaggedKey::Partition(key) = entry?.key {
			match key.object {
				ObjectId::View(view) => {
					views.insert(view);
				}
				ObjectId::Queue(queue) => {
					queues.insert(queue);
				}
				_ => {}
			}
		}
	}
	drop(stream);

	let mut removed = 0;
	for view in views {
		if txn.get(&[ViewKey::new(view).into()])?.pop().flatten().is_none() {
			removed += remove_view_keys(&mut txn, view, None)?;
		}
	}
	for queue in queues {
		if txn.get(&[QueueKey::new(queue).into()])?.pop().flatten().is_none() {
			let mut stream =
				txn.range(PartitionKey::full_scan(ObjectId::Queue(queue)), RangeScope::All, 1024)?;
			let mut queue_keys = Vec::new();
			for entry in stream.by_ref() {
				let TaggedKey::Partition(key) = entry?.key else {
					return_internal_error!(
						"partition scan yielded a key that is not a PartitionKey"
					);
				};
				queue_keys.push(key);
			}
			drop(stream);
			removed += queue_keys.len();
			for key in queue_keys {
				txn.remove(vec![(key.clone().into(), None)])?;
			}
		}
	}

	if removed == 0 {
		txn.rollback()?;
	} else {
		txn.commit()?;
	}
	Ok(())
}

fn remove_orphan_operators(operators: &OperatorStore, owned: &BTreeSet<OperatorId>) -> Result<(), StoreOperatorError> {
	for operator in operators.stored_operators()? {
		if owned.contains(&operator) {
			continue;
		}
		operators.drop_operator(operator)?;
	}
	Ok(())
}

fn remove_orphan_checkpoints(operators: &OperatorStore, known: &BTreeSet<FlowId>) -> Result<(), StoreOperatorError> {
	for flow_id in operators.checkpoint_list()? {
		if known.contains(&flow_id) {
			continue;
		}
		operators.checkpoint_remove(flow_id)?;
	}
	Ok(())
}

impl Actor for FlowSupervisor {
	type State = SupervisorState;
	type Message = FlowSupervisorMessage;

	fn init(&self, ctx: &Context<Self::Message>) -> Self::State {
		ctx.schedule_once(self.output_watermark_persist, || FlowSupervisorMessage::PersistOutputWatermarks);
		ctx.schedule_once(Duration::from_milliseconds(FLOW_STALL_CHECK_INTERVAL_MS).unwrap(), || {
			FlowSupervisorMessage::CheckStalls
		});
		SupervisorState {
			analyzer: FlowGraphAnalyzer::new(),
			flows: BTreeMap::new(),
			sources: BTreeMap::new(),
			owned_queues: BTreeMap::new(),
			scan_cursor: CommitVersion(0),
			scan_lsn: Lsn::new(0),
			scan_lease: None,
			loading: false,
			start_lsns: BTreeMap::new(),
			last_log_floor_at: self.clock.now(),
			wake_sets: BTreeMap::new(),
			full_wake_armed: false,
			stall_watches: BTreeMap::new(),
			units: BTreeMap::new(),
			joining: false,
			stops_in_flight: 0,
		}
	}

	fn handle(&self, state: &mut Self::State, msg: Self::Message, ctx: &Context<Self::Message>) -> Directive {
		match msg {
			FlowSupervisorMessage::Bootstrap {
				scan_from,
				scan_lease,
			} => self.handle_bootstrap(state, ctx, scan_from, scan_lease),
			FlowSupervisorMessage::Wake => self.handle_wake(state, ctx),
			FlowSupervisorMessage::WakeAll => self.handle_wake_all(state),
			FlowSupervisorMessage::PersistOutputWatermarks => self.handle_persist_output_watermarks(ctx),
			FlowSupervisorMessage::CheckStalls => self.handle_check_stalls(state, ctx),
			FlowSupervisorMessage::Reform {
				head,
				dropped,
			} => self.handle_reform(state, head, dropped, ctx),
			FlowSupervisorMessage::RemoveDropped {
				dropped,
			} => self.handle_remove_dropped(dropped),
			FlowSupervisorMessage::Join {
				head,
				joiners,
			} => self.handle_join(state, head, joiners, ctx),
			FlowSupervisorMessage::TryJoin => self.try_join(state, ctx),
			FlowSupervisorMessage::Loaded {
				outcome,
			} => self.handle_loaded(state, ctx, outcome),
			FlowSupervisorMessage::Poisoned {
				flows,
				reason,
			} => self.handle_poisoned(state, flows, reason, ctx),
			FlowSupervisorMessage::Stopped => self.handle_stopped(state, ctx),
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

fn downstream_units(state: &SupervisorState, flows: &[FlowId]) -> Vec<(Vec<FlowId>, ViewId)> {
	let graph = state.analyzer.get_dependency_graph();
	let poisoned: BTreeSet<FlowId> = flows.iter().copied().collect();
	let mut readers: BTreeMap<FlowId, ViewId> = BTreeMap::new();
	for (view, producer) in &graph.sink_views {
		if !poisoned.contains(producer) {
			continue;
		}
		let sources = graph.source_views.get(view).into_iter().flatten();
		let lookups = graph.lookup_views.get(view).into_iter().flatten();
		for reader in sources.chain(lookups) {
			if !poisoned.contains(reader) {
				readers.entry(*reader).or_insert(*view);
			}
		}
	}
	let mut units: BTreeMap<FlowId, (Vec<FlowId>, ViewId)> = BTreeMap::new();
	for (reader, view) in readers {
		let unit = state
			.units
			.values()
			.find(|unit| unit.head == reader || unit.members.iter().any(|(member, _)| *member == reader));
		let ids = unit.map(|unit| unit.flow_ids()).unwrap_or_else(|| vec![reader]);
		units.entry(ids[0]).or_insert((ids, view));
	}
	units.into_values().collect()
}

fn flow_log_floor(
	operators: &OperatorStore,
	scan_lsn: Lsn,
	start_lsns: BTreeMap<FlowId, Lsn>,
) -> (Lsn, BTreeMap<FlowId, Lsn>) {
	let mut log_floor = scan_lsn;
	let mut waiting = BTreeMap::new();
	for (flow_id, lsn) in start_lsns {
		match operators.checkpoint_get(flow_id) {
			Ok(Some(_)) => {}
			Ok(None) => {
				log_floor = log_floor.min(lsn);
				waiting.insert(flow_id, lsn);
			}
			Err(e) => panic!("flow {} checkpoint unreadable for the flow log floor: {e}", flow_id.0),
		}
	}
	log_floor_interlock();
	match operators.lowest_checkpoint_lsn() {
		Ok(Some(lsn)) => log_floor = log_floor.min(lsn),
		Ok(None) => {}
		Err(e) => panic!("flow supervisor cannot read the lowest flow checkpoint lsn: {e}"),
	}
	(log_floor, waiting)
}

#[cfg(test)]
thread_local! {
	static LOG_FLOOR_INTERLOCK: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

#[cfg(test)]
fn log_floor_interlock() {
	if let Some(interlock) = LOG_FLOOR_INTERLOCK.with(|slot| slot.borrow_mut().take()) {
		interlock();
	}
}

#[cfg(not(test))]
fn log_floor_interlock() {}

#[cfg(test)]
mod tests {
	use std::{
		collections::{BTreeMap, BTreeSet},
		sync::{
			Arc,
			atomic::{AtomicBool, Ordering},
		},
	};

	use reifydb_core::{
		actors::flow::FlowActorMessage,
		common::CommitVersion,
		flow::{
			dag::FlowDag,
			operator::{FlowNode, OperatorDef},
		},
		interface::{
			catalog::{
				flow::{FlowId, OperatorId},
				id::{QueueId, TableId, ViewId},
				object::ObjectId,
				view::View,
			},
			operator::FlowCheckpoint,
		},
	};
	use reifydb_runtime::{
		actor::{
			context::Context,
			system::{ActorConfig, ActorSystem},
			traits::{Actor, Directive},
		},
		context::clock::Clock,
		shutdown::Shutdown,
		sync::waiter::WaiterHandle,
	};
	use reifydb_store_operator::store::OperatorStore;
	use reifydb_test_harness::engine::TestEngine;
	use reifydb_transaction::transaction::Transaction;
	use reifydb_value::value::{duration::Duration, identity::IdentityId};
	use reifydb_wal::lsn::Lsn;
	use rustc_hash::{FxHashMap, FxHashSet};

	use super::{
		LOG_FLOOR_INTERLOCK, flow_log_floor, owned_queues_of, queues_at_spawn, remove_orphan_checkpoints,
		retire_flow, stored_checkpoint, wake_sets, wake_targets,
	};
	use crate::progress::tracker::FlowPositionTracker;

	fn checkpoint_at(version: u64) -> FlowCheckpoint {
		FlowCheckpoint {
			version: CommitVersion(version),
			lsn: Lsn::new(version + 1_000),
		}
	}

	struct StopRecorder {
		deleted: Arc<AtomicBool>,
		waiter: Arc<WaiterHandle>,
	}

	impl Actor for StopRecorder {
		type State = ();
		type Message = FlowActorMessage;

		fn init(&self, _ctx: &Context<Self::Message>) {}

		fn handle(&self, _state: &mut (), msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
			if let FlowActorMessage::Stop {
				delete_checkpoint,
				..
			} = msg
			{
				self.deleted.store(delete_checkpoint, Ordering::Release);
				self.waiter.notify();
			}
			Directive::Continue
		}

		fn config(&self) -> ActorConfig {
			ActorConfig::new()
		}
	}

	#[test]
	fn a_flow_stopped_for_a_reform_keeps_its_start_lsn_in_the_log_floor_until_it_checkpoints() {
		// Absent from the live map is not gone: its backfill checkpoint lands after the stop, below the scan
		// lsn.
		let store = OperatorStore::testing_memory();
		let flow = FlowId(7);
		let start_lsns = BTreeMap::from([(flow, Lsn::new(100))]);

		let (log_floor, waiting) = flow_log_floor(&store, Lsn::new(500), start_lsns);

		assert_eq!(
			log_floor,
			Lsn::new(100),
			"the log floor must stay at the start lsn of a flow with no checkpoint"
		);
		assert_eq!(waiting.get(&flow), Some(&Lsn::new(100)), "the start lsn must be kept for the next round");
	}

	#[test]
	fn a_first_checkpoint_landing_between_the_log_floor_reads_never_lets_the_log_floor_pass_it() {
		// A checkpoint in neither log floor term lets gc drop records its flow still needs, and a log floor
		// never moves back.
		let store = OperatorStore::testing_memory();
		let flow = FlowId(7);
		let landing = store.clone();
		LOG_FLOOR_INTERLOCK.with(|slot| {
			*slot.borrow_mut() = Some(Box::new(move || {
				landing.checkpoint_set(
					flow,
					FlowCheckpoint {
						version: CommitVersion(7),
						lsn: Lsn::new(150),
					},
				)
				.expect("the committer stores the first checkpoint");
			}));
		});
		let start_lsns = BTreeMap::from([(flow, Lsn::new(100))]);

		let (log_floor, waiting) = flow_log_floor(&store, Lsn::new(500), start_lsns);

		assert!(
			log_floor <= Lsn::new(150),
			"the log floor passed the checkpoint lsn the flow resumes from: log_floor={} checkpoint=150",
			log_floor.as_u64()
		);
		assert!(
			!waiting.contains_key(&flow) || log_floor <= Lsn::new(100),
			"a kept start lsn must bound the log floor"
		);
	}

	#[test]
	fn a_flow_with_a_checkpoint_resumes_from_it_and_one_without_has_none_so_it_backfills() {
		// mixing up "no checkpoint" and a stored one either replays folded-in slices or skips the backfill
		let store = OperatorStore::testing_memory();
		store.checkpoint_set(FlowId(1), checkpoint_at(77)).unwrap();

		assert_eq!(
			stored_checkpoint(&store, FlowId(1)),
			Some(checkpoint_at(77)),
			"a stored checkpoint is the resume point; dropping it makes the flow wipe its view and rescan \
			 every source instead of resuming at 77"
		);
		assert_eq!(
			stored_checkpoint(&store, FlowId(2)),
			None,
			"a flow that never checkpointed must get none so it wipes its view and backfills; any version \
			 here makes it replay commit log into a view that was never built"
		);
	}

	#[test]
	fn a_checkpoint_stored_at_zero_counts_as_none_so_the_flow_backfills() {
		// older stores seeded new flows at 0; resuming there replays commit log from 0 into an empty view
		let store = OperatorStore::testing_memory();
		store.checkpoint_set(FlowId(1), checkpoint_at(0)).unwrap();

		assert_eq!(
			stored_checkpoint(&store, FlowId(1)),
			None,
			"a checkpoint of 0 was never a committed slice, so the flow must wipe its view and backfill"
		);
	}

	#[test]
	#[should_panic(expected = "checkpoint unreadable at bootstrap")]
	fn a_checkpoint_that_cannot_be_read_at_bootstrap_stops_instead_of_being_taken_as_absent() {
		// an unreadable checkpoint taken as absent silently wipes the view and backfills it again
		let (store, _guard) = OperatorStore::testing_memory_with_persistent_sqlite();
		store.shutdown().unwrap();

		stored_checkpoint(&store, FlowId(1));
	}

	#[test]
	fn an_unreadable_checkpoint_list_fails_the_removal_instead_of_removing_nothing() {
		// a list read as empty removes nothing, so every orphan keeps pinning commit log gc forever
		let (store, _guard) = OperatorStore::testing_memory_with_persistent_sqlite();
		store.checkpoint_set(FlowId(2), checkpoint_at(20)).unwrap();
		store.shutdown().unwrap();

		assert!(
			remove_orphan_checkpoints(&store, &BTreeSet::from([FlowId(1)])).is_err(),
			"a closed store must surface as an error, never as an empty checkpoint table"
		);
	}

	#[test]
	fn bootstrap_removes_a_checkpoint_whose_flow_the_catalog_no_longer_lists() {
		// the flow log floor is the minimum over these rows, so one orphan pins commit log truncation forever
		let store = OperatorStore::testing_memory();
		store.checkpoint_set(FlowId(1), checkpoint_at(10)).unwrap();
		store.checkpoint_set(FlowId(2), checkpoint_at(20)).unwrap();

		remove_orphan_checkpoints(&store, &BTreeSet::from([FlowId(1)])).unwrap();

		assert_eq!(
			store.checkpoint_get(FlowId(1)).unwrap(),
			Some(checkpoint_at(10)),
			"a live flow's checkpoint is its resume point; removing it in the same pass replays every \
			 slice the flow ever consumed and double-counts every aggregate"
		);
		assert!(
			store.checkpoint_get(FlowId(2)).unwrap().is_none(),
			"the orphan must be deleted, otherwise it stays the lowest checkpoint and no commit log entry in the \
			 database is ever collected again"
		);
	}

	#[test]
	fn retiring_a_live_flow_leaves_the_delete_to_the_stop_message() {
		// an out-of-band delete loses to the completion of a slice already in flight, stranding the row
		let store = OperatorStore::testing_memory();
		store.checkpoint_set(FlowId(1), checkpoint_at(10)).unwrap();

		let actor_system = ActorSystem::testing(Clock::testing());
		let deleted = Arc::new(AtomicBool::new(false));
		let waiter = Arc::new(WaiterHandle::new());
		let handle = actor_system.spawner().spawn_flow(
			"retire-test",
			StopRecorder {
				deleted: Arc::clone(&deleted),
				waiter: Arc::clone(&waiter),
			},
		);

		let mut flows = BTreeMap::new();
		flows.insert(FlowId(1), handle);

		let stopped = retire_flow(&store, &mut flows, FlowId(1), Box::new(|| {})).unwrap();

		assert!(stopped, "a live handle must be stopped");
		assert_eq!(
			store.checkpoint_get(FlowId(1)).unwrap(),
			Some(checkpoint_at(10)),
			"the supervisor must not delete out of band; only the stop slice may, because it is ordered \
			 behind every slice the flow already has in flight"
		);
		assert!(waiter.wait_timeout(Duration::from_seconds(5).unwrap()), "the stop message must arrive");
		assert!(
			deleted.load(Ordering::Acquire),
			"the stop must carry the delete, or nothing ever removes the row"
		);
	}

	#[test]
	fn a_dropped_flow_loses_its_checkpoint_even_when_this_process_holds_no_actor_for_it() {
		// the stop message carries the delete, but a flow dropped before its actor spawned never gets one
		let store = OperatorStore::testing_memory();
		store.checkpoint_set(FlowId(1), checkpoint_at(10)).unwrap();
		let mut flows = BTreeMap::new();

		let stopped = retire_flow(&store, &mut flows, FlowId(1), Box::new(|| {})).unwrap();

		assert!(!stopped, "there is no live handle to stop, which is the case the stop path cannot cover");
		assert!(
			store.checkpoint_get(FlowId(1)).unwrap().is_none(),
			"the delete must not be conditional on the handle; leaving the row behind turns every such \
			 drop into a permanent pin on commit log gc"
		);
	}

	#[test]
	fn a_changed_input_wakes_its_readers_and_every_flow_upstream_of_them_and_no_other_flow() {
		// A reader waits on its upstream flow's position, so an idle upstream must be woken with the reader.
		let tracker = FlowPositionTracker::new();
		let (a, b, c, d) = (FlowId(1), FlowId(2), FlowId(3), FlowId(4));
		let (table_a, table_b, table_c, table_d) = (
			ObjectId::Table(TableId(11)),
			ObjectId::Table(TableId(12)),
			ObjectId::Table(TableId(13)),
			ObjectId::Table(TableId(14)),
		);
		let (view_a, view_b) = (ObjectId::View(ViewId(21)), ObjectId::View(ViewId(22)));
		tracker.set_upstreams(b, FxHashMap::from_iter([(a, FxHashSet::from_iter([view_a]))]));
		tracker.set_upstreams(d, FxHashMap::from_iter([(b, FxHashSet::from_iter([view_b]))]));
		let sources = BTreeMap::from([
			(a, Arc::new(BTreeSet::from([table_a]))),
			(b, Arc::new(BTreeSet::from([table_b, view_a]))),
			(c, Arc::new(BTreeSet::from([table_c]))),
			(d, Arc::new(BTreeSet::from([table_d, view_b]))),
		]);

		let sets = wake_sets(&sources, &tracker);

		assert_eq!(
			wake_targets(&sets, &BTreeSet::from([table_b])),
			BTreeSet::from([a, b]),
			"a changed input must wake its reader and the reader's upstream flow and nothing else, or the reader stays gated on the idle upstream"
		);
		assert_eq!(
			wake_targets(&sets, &BTreeSet::from([table_d])),
			BTreeSet::from([a, b, d]),
			"the upstream walk must be transitive, or a reader two hops down stays gated until the full wake"
		);
		assert_eq!(
			wake_targets(&sets, &BTreeSet::from([table_c, view_a])),
			BTreeSet::from([a, b, c]),
			"every changed input must add its own readers"
		);
		assert!(
			wake_targets(&sets, &BTreeSet::from([ObjectId::Table(TableId(99))])).is_empty(),
			"an input no flow reads must wake nobody, or every round wakes flows with nothing to do"
		);
	}

	fn queue_view_engine() -> (TestEngine, ViewId, QueueId) {
		let te = TestEngine::new();
		te.admin("CREATE NAMESPACE test");
		te.admin("CREATE TABLE test::src { id: int4 } WITH { time: processing }");
		te.admin("CREATE DEFERRED QUEUE VIEW test::q { id: int4 } WITH { fifo: {} } AS { from test::src }");
		let catalog = te.inner().catalog();
		let mut query = te.inner().begin_query(IdentityId::system()).unwrap();
		let mut txn = Transaction::Query(&mut query);
		let namespace = catalog.find_namespace_by_name(&mut txn, "test").unwrap().unwrap();
		let Some(View::Queue(view)) = catalog.find_view_by_name(&mut txn, namespace.id(), "q").unwrap() else {
			panic!("precondition: test::q must be a queue view");
		};
		(te, view.id, view.queue)
	}

	fn sink_only_flow(sink: OperatorDef) -> FlowDag {
		let mut builder = FlowDag::builder(FlowId(1));
		builder.add_node(FlowNode::new(OperatorId(1), sink));
		builder.build()
	}

	#[test]
	fn the_owned_queue_of_a_queue_view_is_read_at_the_version_its_flow_was_created() {
		// the lookup must run at the pinned version, otherwise a view dropped since then stops the supervisor
		let (te, view, queue) = queue_view_engine();
		let engine = te.inner().clone();
		let lease = engine
			.acquire_version_lease(engine.current_version().unwrap())
			.expect("leasing at the current head must succeed");
		te.admin("DROP VIEW test::q");
		assert!(engine.catalog().cache().find_view(view).is_none(), "precondition: the view is gone at latest");

		let flow = sink_only_flow(OperatorDef::SinkQueueView {
			view,
		});
		let mut query = engine.begin_query_at_version(&lease, IdentityId::system()).unwrap();
		let owned = owned_queues_of(&engine.catalog(), &mut Transaction::Query(&mut query), &flow);

		assert_eq!(
			*owned,
			BTreeSet::from([queue]),
			"the flow owns the queue its view had at the pinned version"
		);
	}

	#[test]
	fn a_flow_with_no_queue_view_owns_no_queue() {
		// only a queue view hands over a queue, otherwise a table view flow could write a queue it does not own
		let (te, _view, _queue) = queue_view_engine();
		te.admin("CREATE DEFERRED VIEW test::v { id: int4 } AS { from test::src }");
		let engine = te.inner().clone();
		let table_view = {
			let catalog = engine.catalog();
			let mut query = engine.begin_query(IdentityId::system()).unwrap();
			let mut txn = Transaction::Query(&mut query);
			let namespace = catalog.find_namespace_by_name(&mut txn, "test").unwrap().unwrap();
			catalog.find_view_by_name(&mut txn, namespace.id(), "v").unwrap().expect("test::v exists").id()
		};

		let flow = sink_only_flow(OperatorDef::SinkTableView {
			view: table_view,
		});
		let mut query = engine.begin_query(IdentityId::system()).unwrap();
		let owned = owned_queues_of(&engine.catalog(), &mut Transaction::Query(&mut query), &flow);

		assert!(owned.is_empty(), "a table view has no queue, even while a queue view exists next to it");
	}

	#[test]
	fn a_unit_spawns_with_the_queues_of_its_head_and_of_every_member() {
		// a head-only read loses a member's queue, a whole-map read lets a unit write another flow's queue
		let owned = BTreeMap::from([
			(FlowId(1), Arc::new(BTreeSet::from([QueueId(7)]))),
			(FlowId(2), Arc::new(BTreeSet::from([QueueId(8)]))),
			(FlowId(3), Arc::new(BTreeSet::from([QueueId(9)]))),
		]);

		let queues = queues_at_spawn(&owned, FlowId(1), &[FlowId(2)]);

		assert_eq!(
			*queues,
			BTreeSet::from([QueueId(7), QueueId(8)]),
			"exactly the head's and the member's queues"
		);
	}

	#[test]
	#[should_panic(expected = "flow 2 has no resolved queue set at spawn")]
	fn a_flow_with_no_kept_queue_set_stops_the_spawn() {
		// a missing entry read as owning nothing would hide a fill or remove at the wrong place
		let owned = BTreeMap::from([(FlowId(1), Arc::new(BTreeSet::from([QueueId(7)])))]);

		queues_at_spawn(&owned, FlowId(1), &[FlowId(2)]);
	}
}
