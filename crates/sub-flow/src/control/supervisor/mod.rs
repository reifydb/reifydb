// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod bootstrap;
mod ddl;
mod handler;
mod join;
mod orphan;
mod poison;
mod spawn;
mod wake;

use std::{
	collections::{BTreeMap, BTreeSet},
	iter::once,
	sync::{
		Arc,
		atomic::{AtomicUsize, Ordering},
	},
};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_core::{
	actors::flow::{FlowActorHandle, FlowActorMessage},
	commit::{
		loader::CommitLoaderMessage,
		queue::{CommitQueue, CommitQueuePosition},
	},
	interface::{
		commit::{CommitFloor, CommitLog, Loaded},
		operator::FlowCheckpoint,
	},
};
use reifydb_engine::{engine::StandardEngine, vm::flow_lineage::ViewLineage};
use reifydb_flow::analyzer::FlowGraphAnalyzer;
use reifydb_flow_async::{operator::metrics::OperatorMetricsRegistry, transaction::substrate::FlowSubstrate};
use reifydb_model::{
	commit::position::ReaderPosition,
	common::CommitVersion,
	flow::dag::FlowDag,
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		flow::FlowId,
		id::{buffer::QueueId, object::ViewId},
		object::ObjectId,
		view::View,
	},
};
use reifydb_runtime::{
	actor::{
		context::Context,
		mailbox::{ActorRef, SendError},
		system::{ActorHandle, ActorSpawner},
	},
	context::clock::Clock,
};
use reifydb_store_operator::{
	api::Checkpoints,
	error::StoreOperatorError,
	store::{OperatorStore, pin::CheckpointPin},
};
use reifydb_transaction::{multi::lease::VersionLeaseGuard, transaction::Transaction};
use reifydb_value::{
	byte_size::ByteSize,
	error::ValueError,
	value::{datetime::DateTime, duration::Duration},
};
use reifydb_wal::lsn::Lsn;

use crate::{
	commit::committer::CommitterMessage,
	control::{
		evictor::EvictorMessage,
		health::{FlowHealthRegistry, StallWatch},
		scanner::Scan,
	},
	discovery::{ddl::DroppedView, routing},
	marker::MarkerMap,
	operator::registry::CustomOperators,
	progress::{
		pull_limit::PullLimit,
		tracker::{FlowPositionTracker, ObjectVersionTracker},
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

	JoinRecorded {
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
	pub evictor: ActorRef<EvictorMessage>,
	pub loader: ActorRef<CommitLoaderMessage>,
	pub scanner: ActorRef<Scan>,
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
	evictor: ActorRef<EvictorMessage>,
	loader: ActorRef<CommitLoaderMessage>,
	scanner: ActorRef<Scan>,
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
	held_poisons: Vec<(Vec<FlowId>, String)>,
}

pub(crate) enum FlowStart {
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
			evictor: params.evictor,
			loader: params.loader,
			scanner: params.scanner,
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

fn expect_sent_unless_stopping<M>(
	ctx: &Context<FlowSupervisorMessage>,
	sent: Result<(), SendError<M>>,
	failure: impl FnOnce() -> String,
) {
	if sent.is_err() && !ctx.is_cancelled() {
		panic!("{}", failure());
	}
}

fn retire_flow(
	operators: &OperatorStore,
	tracker: &FlowPositionTracker,
	flows: &mut BTreeMap<FlowId, FlowActorHandle>,
	flow_id: FlowId,
	reply: Box<dyn FnOnce() + Send>,
) -> Result<bool, StoreOperatorError> {
	let Some(handle) = flows.remove(&flow_id) else {
		operators.checkpoint_remove(flow_id)?;
		tracker.remove(flow_id);
		reply();
		return Ok(false);
	};
	let sent = handle.actor_ref().send(FlowActorMessage::Stop {
		delete_checkpoint: true,
		reply,
	});
	if let Err(SendError::Closed(unsent) | SendError::Full(unsent)) = sent {
		operators.checkpoint_remove(flow_id)?;
		tracker.remove(flow_id);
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
	reader_units(state, readers)
}

fn reader_units(state: &SupervisorState, readers: BTreeMap<FlowId, ViewId>) -> Vec<(Vec<FlowId>, ViewId)> {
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
	#[cfg(test)]
	tests::log_floor_interlock();
	match operators.lowest_checkpoint_lsn() {
		Ok(Some(lsn)) => log_floor = log_floor.min(lsn),
		Ok(None) => {}
		Err(e) => panic!("flow supervisor cannot read the lowest flow checkpoint lsn: {e}"),
	}
	(log_floor, waiting)
}

#[cfg(test)]
mod tests;
