// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod drain;
mod handler;
mod lifecycle;
mod scan;
mod spans;
mod step;
mod tick;

use std::{
	collections::{BTreeMap, BTreeSet, HashMap},
	iter::once,
	sync::{Arc, atomic::AtomicBool},
};

use reifydb_core::{
	commit::{loader::CommitLoaderMessage, queue::CommitQueue},
	interface::commit::CommitEntry,
	wal::lsn::Lsn,
};
use reifydb_engine_api::engine::StandardEngine;
use reifydb_flow_async::{
	engine::{FlowEngineInner, output_watermark_hold::OutputWatermarkHolds},
	operator::metrics::OperatorMetricsRegistry,
	transaction::substrate::FlowSubstrate,
};
use reifydb_model::{
	actors::pending::Pending,
	common::CommitVersion,
	flow::{dag::FlowDag, operator::OperatorDef},
	interface::catalog::{
		flow::FlowId,
		id::{buffer::QueueId, object::ViewId},
		object::ObjectId,
	},
	operator_with::Emit,
};
use reifydb_runtime::{actor::mailbox::ActorRef, context::clock::Clock, sync::mutex::Mutex};
use reifydb_store_api::operator::store::pin::CheckpointPin;
use reifydb_transaction_api::multi::lease::VersionLeaseGuard;
use reifydb_value::{
	byte_size::ByteSize,
	value::{datetime::DateTime, duration::Duration},
};

use crate::{
	commit::{
		backfill::{BackfillProgress, Snapshot},
		committer::CommitterMessage,
		merge::{HeldReads, ReadCache, ReadStream, StreamRead, UpstreamReads},
		slice::{HoldCache, SliceComputer, SliceConfig},
	},
	control::{
		actor::spans::WaitSpans, health::FlowHealthRegistry, scanner::Scan, supervisor::FlowSupervisorMessage,
	},
	marker::MarkerMap,
	operator::registry::CustomOperators,
	progress::{pull_limit::PullLimit, tracker::FlowPositionTracker},
};

pub struct FlowActorParams {
	pub engine: StandardEngine,
	pub supervisor: ActorRef<FlowSupervisorMessage>,
	pub committer: ActorRef<CommitterMessage>,
	pub terminal_committer: ActorRef<CommitterMessage>,
	pub queue: CommitQueue,
	pub loader: ActorRef<CommitLoaderMessage>,
	pub scanner: ActorRef<Scan>,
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
	scanner: ActorRef<Scan>,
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
pub(crate) enum Strike {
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
pub(crate) enum CommitWait {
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
	read_marks: BTreeMap<CommitVersion, Lsn>,
	held_reads: HeldReads,
	loading_from: CommitVersion,
	backfilling: bool,
	snapshot: Option<Snapshot>,
	backfill_progress: Option<BackfillProgress>,
	lookup_lease: Option<VersionLeaseGuard>,
	hold_cache: Option<HoldCache>,
	backlog: bool,
	split: Option<Split>,
	expired: Option<Pending>,
	forget_scan: u64,
	row_scan: u64,
	cell_scan: u64,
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
					|node| matches!(&node.ty, OperatorDef::Lookup { with, .. } if with.exact || with.emit != Emit::Off),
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
			scanner: params.scanner,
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
}

impl FlowActorState {
	fn mark_read(&mut self, from: CommitVersion, entries: &[Arc<CommitEntry>], read_to: CommitVersion) {
		let (Some(first), Some(last)) = (entries.first(), entries.last()) else {
			return;
		};
		let before = Lsn::new(first.lsn.as_u64().saturating_sub(1));
		for (version, lsn) in [(from, before), (read_to, last.lsn)] {
			let mark = self.read_marks.entry(version).or_insert(lsn);
			*mark = lsn.max(*mark);
		}
	}

	fn read_lsn(&self, from: CommitVersion) -> Lsn {
		self.read_marks.range(..=from).next_back().map_or(self.cursor_lsn, |(_, lsn)| self.cursor_lsn.max(*lsn))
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

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
