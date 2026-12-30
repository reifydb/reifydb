// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	mem::replace,
	num::NonZeroU64,
	panic::{AssertUnwindSafe, catch_unwind},
	sync::{Arc, Mutex, atomic::Ordering, mpsc},
};

use reifydb_codec::row::{bytes::EncodedBytes, pod::EncodedPodRow};
use reifydb_core::{
	actors::flow::{FlowActorHandle, FlowActorMessage, ForgetScanned},
	commit::{
		loader::{CommitLoader, CommitLoaderHandle, CommitLoaderMetrics},
		queue::{CommitPull, CommitQueuePosition, FlowQueuePosition},
		tracker::WriteTracker,
	},
	interface::{
		commit::{CommitEntry, CommitLog, FlowWal, Loaded},
		operator::FlowCheckpoint,
		store::{RowLimit, WalkStep},
	},
	wal::sync::WalMode,
};
use reifydb_engine_api::lift::{entry_changed_objects, lift_entry_changes, tagged_row_target};
use reifydb_flow_async::{
	operator::provider::EmptyOperatorProvider,
	transaction::{
		DeferredParams, FlowTransaction, deferred::DeferredTransaction, source_watermark::SourceWatermarks,
	},
};
use reifydb_model::{
	actors::pending::Pending,
	commit::position::ReaderPosition,
	common::SourceVersion,
	default::flow::LOOKUP_TRACKER_ENTRIES_TESTING,
	delta::{Delta, RemoveAnnounce, RemoveVisibility, SetPre},
	interface::{
		catalog::{
			config::ConfigKey,
			flow::OperatorId,
			ringbuffer::{RingBufferMetadata, decode_ringbuffer_metadata},
		},
		change::{Change, ChangeOrigin, Diff},
	},
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		operator::state::{
			GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, mask::KeyspaceMask,
			range::managed_key_in,
		},
		tag::KeyTag,
	},
	metrics::{collect::MetricsCollector, sample::Reading},
};
use reifydb_runtime::context::{RuntimeContext, spawner::Spawner, transaction::TransactionContext};
use reifydb_store_api::operator::store::OperatorStore;
use reifydb_testing::{
	engine::TestEngine,
	flow::rows::{layout_of, rows_of},
	prelude::*,
};
use reifydb_transaction_api::{error::TransactionError, multi::RangeScope, transaction::Transaction};
use reifydb_value::{
	byte_size::ByteSize,
	value::{Value, identity::IdentityId},
};

use super::*;
use crate::{
	commit::{
		backfill::Piece,
		committer::{Committer, CommitterActor, CommitterHandle},
		quiescence::FlowMaterialization,
		tests::{persist, sqlite_store},
	},
	control::{
		actor::spans::WaitSpans,
		scanner::{ForgetScan, RowScan, Scan, Scanner, scan::scan_rows},
	},
	discovery::routing,
	progress::tracker::{FLOW_WAKE_COALESCE_NANOS, FlowUpstreams, FlowWaker},
};

const REFRESHED: &str = "| aggregate { v: math::max(v) } by { id }";
const FLOW: FlowId = FlowId(9_000);
const SOURCE: OperatorId = OperatorId(9_001);
const TIMED: OperatorId = OperatorId(9_002);
const DUE_MS: i64 = 5_000;
const FLOW_WATERMARK_MS: i64 = 10_000;
const RETRY_LIMIT: u32 = 3;
const SINK: OperatorId = OperatorId(9_003);
const MEMBER_SOURCE: OperatorId = OperatorId(9_101);
const MEMBER_SEEN: OperatorId = OperatorId(9_102);
const MEMBER_SINK: OperatorId = OperatorId(9_103);

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

struct Harness {
	te: TestEngine,
	engine: StandardEngine,
	queue: CommitQueue,
	flow_position: CommitQueuePosition,
	control: PullLimit,
	tracker: FlowPositionTracker,
	committer_handle: CommitterHandle,
	loader_handle: CommitLoaderHandle,
	scanner: ActorRef<Scan>,
	custom_operators: CustomOperators,
	flow: FlowDag,
	flow_id: FlowId,
	source_objects: Arc<BTreeSet<ObjectId>>,
	substrate: FlowSubstrate,
	health: FlowHealthRegistry,
}

fn held_rows(store: &OperatorStore) -> usize {
	store.stored_operators()
		.unwrap()
		.into_iter()
		.map(|operator| {
			store.walk(OperatorStateKey::node_range(operator), WalkStep::of(64)).map(Result::unwrap).count()
		})
		.sum()
}

fn harness() -> Harness {
	harness_with(
		"CREATE TABLE app::t { id: int32 }",
		"CREATE DEFERRED VIEW app::v { id: int32 } AS { FROM app::t MAP { id } }",
	)
}

fn harness_with(table_rql: &str, view_rql: &str) -> Harness {
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	let engine = te.inner().clone();

	{
		let catalog = engine.catalog();
		let mut admin = engine.begin_admin(IdentityId::system()).expect("begin admin");
		catalog.set_config(&mut admin, ConfigKey::FlowTick, Value::duration_seconds(3600))
			.expect("set flow tick");
		admin.commit().expect("commit config");
	}

	te.admin("CREATE NAMESPACE app");
	te.admin(table_rql);
	te.admin(view_rql);

	let mut query = engine.begin_query(IdentityId::system()).expect("query");
	let flows = engine.catalog().list_flows_all(&mut Transaction::Query(&mut query)).expect("list flows");
	let flow_id = flows.first().expect("one flow").id;
	drop(query);

	let substrate = FlowSubstrate::with_dictionary(
		engine.dictionary_allocators(),
		engine.operator_state(),
		WriteTracker::detached(),
	);
	let mut probe = FlowEngineInner::new(
		engine.catalog(),
		engine.executor().routines.clone(),
		RuntimeContext::builder(Spawner::inline()).clock(engine.clock().clone()).build(),
		Arc::new(EmptyOperatorProvider),
		substrate.clone(),
		OperatorMetricsRegistry::new(),
	);
	let mut txn = engine.begin_command(IdentityId::system()).expect("command");
	let flow = engine.catalog().get_flow_dag(&mut Transaction::Command(&mut txn), flow_id).expect("load flow");
	probe.register(&mut txn, flow.clone()).expect("register probe");
	txn.rollback().expect("rollback probe");

	let source_objects = {
		let graph = probe.get_dependency_graph();
		let registered = |f: FlowId| f == flow_id;
		let view_kind = |vid| engine.catalog().cache().find_view(vid).map(|v| v.kind());
		Arc::new(routing::flow_source_objects(&graph, flow_id, &registered, &view_kind))
	};

	let tracker = FlowPositionTracker::new();
	let committer = Committer::new(
		engine.clone(),
		tracker.clone(),
		FlowMaterialization::new(ReaderPosition::new(), FlowPositionTracker::new()),
		substrate.operators.clone().expect("the test substrate carries an operator store"),
	);
	let committer_handle = engine.spawner().spawn_flow("pull-protocol-committer", CommitterActor::new(committer));

	let flow_wal = engine.ioc().resolve::<FlowWal>().expect("test harness must register the flow wal");
	let loader_handle = engine.spawner().spawn_flow(
		"pull-protocol-loader",
		CommitLoader::new(flow_wal.log.clone(), CommitLoaderMetrics::default()),
	);

	let scanner = engine
		.spawner()
		.spawn_maintenance("pull-protocol-scanner", Scanner::new(engine.clone()))
		.actor_ref()
		.clone();

	let queue = engine.ioc().resolve::<CommitQueue>().expect("test harness must register the commit queue");
	let FlowQueuePosition(flow_position) = engine
		.ioc()
		.resolve::<FlowQueuePosition>()
		.expect("test harness must register the flow queue position");

	Harness {
		te,
		engine,
		queue,
		flow_position,
		control: PullLimit::new(),
		tracker,
		committer_handle,
		loader_handle,
		scanner,
		custom_operators: CustomOperators::default(),
		flow,
		flow_id,
		source_objects,
		substrate,
		health: FlowHealthRegistry::new(),
	}
}

impl Harness {
	fn spawn_actor(&self, cursor: CommitVersion) -> FlowActorHandle {
		self.control.store(CommitVersion(u64::MAX));
		self.spawn_actor_with_bounded_control(cursor)
	}

	fn spawn_actor_with_bounded_control(&self, cursor: CommitVersion) -> FlowActorHandle {
		self.spawn_actor_with_substrate(cursor, self.substrate.clone())
	}

	fn spawn_actor_with_substrate(&self, cursor: CommitVersion, substrate: FlowSubstrate) -> FlowActorHandle {
		self.spawn_flow_actor(self.flow.clone(), self.source_objects.clone(), cursor, substrate)
	}

	fn spawn_flow_actor(
		&self,
		flow: FlowDag,
		source_objects: Arc<BTreeSet<ObjectId>>,
		cursor: CommitVersion,
		substrate: FlowSubstrate,
	) -> FlowActorHandle {
		self.spawn_flow_actor_on(self.queue.clone(), flow, source_objects, cursor, substrate)
	}

	fn spawn_flow_actor_on(
		&self,
		queue: CommitQueue,
		flow: FlowDag,
		source_objects: Arc<BTreeSet<ObjectId>>,
		cursor: CommitVersion,
		substrate: FlowSubstrate,
	) -> FlowActorHandle {
		let flow_id = flow.id;
		self.await_readable_through(cursor);

		let handle = self.engine.spawner().spawn_flow(
			"pull-protocol-flow",
			FlowActor::new(FlowActorParams {
				engine: self.engine.clone(),
				supervisor: idle(&self.engine, "pull-protocol-supervisor"),
				committer: self.committer_handle.actor_ref().clone(),
				terminal_committer: self.committer_handle.actor_ref().clone(),
				queue,
				loader: self.loader_handle.actor_ref().clone(),
				scanner: self.scanner.clone(),
				control: self.control.clone(),
				custom_operators: self.custom_operators.clone(),
				substrate,
				operator_metrics: OperatorMetricsRegistry::new(),
				clock: self.engine.clock().clone(),
				health: self.health.clone(),
				flow_tracker: self.tracker.clone(),
				flow,
				members: Vec::new(),
				source_objects,
				completeness_objects: None,
				cursor: CommitVersion(cursor.0 - 1),
				cursor_lsn: Lsn::new(0),
				pull_batch_bytes: ByteSize::from_mib(8),
				load_batch_bytes: ByteSize::from_mib(8),
				checkpoint_lag: 10_000,
				checkpoint_max_age: Duration::from_milliseconds(5_000).unwrap(),
				retry_limit: 3,
				retry_backoff: Duration::from_milliseconds(50).unwrap(),
				wake_coalesce: Duration::from_nanoseconds_const(FLOW_WAKE_COALESCE_NANOS),
				batch_size: 8,
			}),
		);

		assert_eq!(
			self.await_flow_position(flow_id, cursor, seconds(10)),
			Some(cursor),
			"the init Drain must be consumed, and the cursor settled at {}, before the test \
			 writes anything a wake will deliver",
			cursor.0
		);
		handle
	}

	fn unit_actor(&self) -> FlowActor {
		FlowActor::new(FlowActorParams {
			engine: self.engine.clone(),
			supervisor: idle(&self.engine, "pull-protocol-supervisor"),
			committer: self.committer_handle.actor_ref().clone(),
			terminal_committer: self.committer_handle.actor_ref().clone(),
			queue: self.queue.clone(),
			loader: self.loader_handle.actor_ref().clone(),
			scanner: self.scanner.clone(),
			control: self.control.clone(),
			custom_operators: self.custom_operators.clone(),
			substrate: self.substrate.clone(),
			operator_metrics: OperatorMetricsRegistry::new(),
			clock: self.engine.clock().clone(),
			health: self.health.clone(),
			flow_tracker: self.tracker.clone(),
			flow: self.flow.clone(),
			members: Vec::new(),
			source_objects: self.source_objects.clone(),
			completeness_objects: None,
			cursor: CommitVersion(self.engine.current_version().expect("current version").0),
			cursor_lsn: Lsn::new(0),
			pull_batch_bytes: ByteSize::from_mib(8),
			load_batch_bytes: ByteSize::from_mib(8),
			checkpoint_lag: 10_000,
			checkpoint_max_age: Duration::from_milliseconds(5_000).unwrap(),
			retry_limit: 3,
			retry_backoff: Duration::from_milliseconds(50).unwrap(),
			wake_coalesce: Duration::from_nanoseconds_const(FLOW_WAKE_COALESCE_NANOS),
			batch_size: 8,
		})
	}

	fn spawn_flow_actor_with_waker(
		&self,
		flow: FlowDag,
		source_objects: Arc<BTreeSet<ObjectId>>,
		cursor: CommitVersion,
		substrate: FlowSubstrate,
	) -> FlowActorHandle {
		let flow_id = flow.id;
		self.await_readable_through(cursor);

		let actor = FlowActor::new(FlowActorParams {
			engine: self.engine.clone(),
			supervisor: idle(&self.engine, "pull-protocol-supervisor"),
			committer: self.committer_handle.actor_ref().clone(),
			terminal_committer: self.committer_handle.actor_ref().clone(),
			queue: self.queue.clone(),
			loader: self.loader_handle.actor_ref().clone(),
			scanner: self.scanner.clone(),
			control: self.control.clone(),
			custom_operators: CustomOperators::default(),
			substrate,
			operator_metrics: OperatorMetricsRegistry::new(),
			clock: self.engine.clock().clone(),
			health: self.health.clone(),
			flow_tracker: self.tracker.clone(),
			flow,
			members: Vec::new(),
			source_objects,
			completeness_objects: None,
			cursor: CommitVersion(cursor.0 - 1),
			cursor_lsn: Lsn::new(0),
			pull_batch_bytes: ByteSize::from_mib(8),
			load_batch_bytes: ByteSize::from_mib(8),
			checkpoint_lag: 10_000,
			checkpoint_max_age: Duration::from_milliseconds(5_000).unwrap(),
			retry_limit: 3,
			retry_backoff: Duration::from_milliseconds(50).unwrap(),
			wake_coalesce: Duration::from_nanoseconds_const(FLOW_WAKE_COALESCE_NANOS),
			batch_size: 8,
		});
		let pending = actor.wake_pending();
		let handle = self.engine.spawner().spawn_flow("pull-protocol-flow", actor);
		self.tracker.set_waker(
			flow_id,
			FlowWaker::new(handle.actor_ref().clone(), pending, self.engine.clock().clone()),
		);

		assert_eq!(
			self.await_flow_position(flow_id, cursor, seconds(10)),
			Some(cursor),
			"the init Drain must be consumed, and the cursor settled at {}, before the test \
			 writes anything a wake will deliver",
			cursor.0
		);
		handle
	}

	fn wake(&self, actor: &FlowActorHandle) {
		assert!(actor.actor_ref().send(FlowActorMessage::Wake).is_ok(), "send wake");
	}

	fn view_rows(&self) -> usize {
		self.te.query("FROM app::v").first().map(|f| f.row_count()).unwrap_or(0)
	}

	fn view_bearing_records(&self, up_to: CommitVersion) -> usize {
		self.logged_entries()
			.iter()
			.filter(|entry| entry.version.commit > up_to)
			.filter(|entry| {
				entry_changed_objects(entry).iter().any(|object| matches!(object, ObjectId::View(_)))
			})
			.count()
	}

	fn await_view_rows(&self, want: usize, timeout: Duration) -> usize {
		self.poll_until(|| Some(self.view_rows()).filter(|got| *got >= want), timeout)
			.unwrap_or_else(|| self.view_rows())
	}

	fn await_readable_through(&self, want: CommitVersion) {
		let reached = self.poll_until(
			|| (self.queue.released_through().min(self.engine.done_until()) >= want).then_some(()),
			seconds(10),
		);
		assert!(reached.is_some(), "readable through never reached {}", want.0);
	}

	fn await_position(&self, want: CommitVersion, timeout: Duration) -> Option<CommitVersion> {
		self.await_flow_position(self.flow_id, want, timeout)
	}

	fn await_flow_position(
		&self,
		flow_id: FlowId,
		want: CommitVersion,
		timeout: Duration,
	) -> Option<CommitVersion> {
		let position = || self.tracker.all().get(&flow_id).copied();
		self.poll_until(|| position().filter(|got| *got == want), timeout).or_else(position)
	}

	fn poll_until<T>(&self, probe: impl FnMut() -> Option<T>, timeout: Duration) -> Option<T> {
		self.te.actor_system().poll_until(probe, timeout)
	}

	fn await_position_at_least(&self, target: CommitVersion, timeout: Duration) -> Option<CommitVersion> {
		self.poll_until(|| self.tracker.all().get(&self.flow_id).copied().filter(|got| *got >= target), timeout)
	}

	fn await_version_beyond(&self, after: CommitVersion, timeout: Duration) -> Option<CommitVersion> {
		self.poll_until(|| self.engine.current_version().ok().filter(|got| *got > after), timeout)
	}

	fn advance_source_watermarks(&self, substrate: &FlowSubstrate, at: DateTime) {
		let sources: Vec<OperatorId> = self
			.flow
			.get_operator_ids()
			.filter(|id| self.flow.get_operator(id).is_some_and(|op| op.ty.is_source()))
			.collect();
		assert!(!sources.is_empty(), "the flow under test must have a source to advance");
		let mut txn = DeferredTransaction::new(DeferredParams {
			ctx: system_ctx(),
			version: self.engine.current_version().expect("current version"),
			pending: Pending::new(),
			query: Some(self
				.engine
				.multi()
				.begin_query(self.engine.multi().generate_transaction_id())
				.expect("query")),
			state_query: Some(self
				.engine
				.multi()
				.begin_query(self.engine.multi().generate_transaction_id())
				.expect("state query")),
			catalog: self.engine.catalog(),
			interceptors: self.engine.create_interceptors(),
			clock: self.engine.clock().clone(),
			substrate: substrate.clone(),
			lookup: None,
		});
		for source in sources {
			SourceWatermarks::advance(source, &mut txn, at).expect("advance source watermark");
		}

		let advanced = txn.take_pending();
		let store = substrate.operators.as_ref().expect("the test substrate carries an operator store");
		persist(store, &advanced);
	}

	fn logged_entries(&self) -> Vec<Arc<CommitEntry>> {
		let released = self.te.await_released();
		let wal = self.engine.ioc().resolve::<FlowWal>().expect("the harness registers the flow wal");
		wal.log.read((CommitVersion(0), Lsn::new(0)), released, ByteSize::from_bytes(u64::MAX))
			.expect("read the commit log")
			.entries
	}

	fn view_change_beyond(&self, after: CommitVersion) -> Option<Change> {
		let catalog = self.engine.catalog();
		let mut query = self.engine.begin_query(IdentityId::system()).expect("query transaction");
		let mut txn = Transaction::Query(&mut query);
		self.logged_entries()
			.into_iter()
			.filter(|entry| entry.version.commit > after)
			.flat_map(|entry| {
				lift_entry_changes(&entry, &catalog, &mut txn, |_| true).expect("lift changes")
			})
			.find(|change| matches!(change.origin, ChangeOrigin::Object(ObjectId::View(_))))
	}

	fn reader_flow(&self) -> (FlowDag, Arc<BTreeSet<ObjectId>>, FlowUpstreams) {
		let mut query = self.engine.begin_query(IdentityId::system()).expect("query");
		let reader_id = self
			.engine
			.catalog()
			.list_flows_all(&mut Transaction::Query(&mut query))
			.expect("list flows")
			.into_iter()
			.map(|flow| flow.id)
			.find(|id| *id != self.flow_id)
			.expect("a second flow reads the producer's view");
		drop(query);

		let mut probe = FlowEngineInner::new(
			self.engine.catalog(),
			self.engine.executor().routines.clone(),
			RuntimeContext::builder(Spawner::inline()).clock(self.engine.clock().clone()).build(),
			Arc::new(EmptyOperatorProvider),
			self.substrate.clone(),
			OperatorMetricsRegistry::new(),
		);
		let mut txn = self.engine.begin_command(IdentityId::system()).expect("command");
		let reader = self
			.engine
			.catalog()
			.get_flow_dag(&mut Transaction::Command(&mut txn), reader_id)
			.expect("load reader");
		probe.register(&mut txn, self.flow.clone()).expect("register producer probe");
		probe.register(&mut txn, reader.clone()).expect("register reader probe");
		txn.rollback().expect("rollback probe");

		let graph = probe.get_dependency_graph();
		let registered = |f: FlowId| f == self.flow_id || f == reader_id;
		let view_kind = |vid| self.engine.catalog().cache().find_view(vid).map(|v| v.kind());
		let source_objects = Arc::new(routing::flow_source_objects(&graph, reader_id, &registered, &view_kind));
		let upstreams = routing::flow_upstreams(&graph, reader_id, &view_kind);
		(reader, source_objects, upstreams)
	}

	fn flow_position(&self, flow_id: FlowId) -> Option<CommitVersion> {
		self.tracker.all().get(&flow_id).copied()
	}

	fn await_query_rows(&self, rql: &str, want: usize, timeout: Duration) -> Option<usize> {
		self.poll_until(
			|| {
				Some(self.te.query(rql).first().map(|f| f.row_count()).unwrap_or(0))
					.filter(|got| *got >= want)
			},
			timeout,
		)
	}

	fn await_query_rows_stepping(&self, rql: &str, want: usize, timeout: Duration) -> Option<usize> {
		self.poll_until(
			|| {
				self.te.mock_clock().advance_nanos(FLOW_WAKE_COALESCE_NANOS.unsigned_abs());
				Some(self.te.query(rql).first().map(|f| f.row_count()).unwrap_or(0))
					.filter(|got| *got >= want)
			},
			timeout,
		)
	}

	fn pull_behinds(&self) -> Reading {
		let mut samples = Vec::new();
		self.queue.collect(&mut samples);
		samples.into_iter()
			.find(|sample| sample.metric == "pull_behinds")
			.expect("the commit queue reports its behind count")
			.reading
	}
}

fn seconds(seconds: i64) -> Duration {
	Duration::from_seconds(seconds).expect("duration from seconds")
}

fn millis(milliseconds: i64) -> Duration {
	Duration::from_milliseconds(milliseconds).expect("duration from milliseconds")
}

#[test]
fn a_flow_passes_its_own_commit_when_the_supervisor_scanned_it_first() {
	// Without a self drain the flow stays behind its own output until the full wake timer.
	let h = harness();
	let v0 = h.engine.current_version().expect("current version");
	let actor = h.spawn_actor(v0);

	h.te.command("INSERT app::t [{ id: 1 }]");
	let input = h.engine.current_version().expect("current version");
	h.await_readable_through(input);
	h.wake(&actor);

	let output = h.await_version_beyond(input, seconds(10)).expect("the flow must commit its view row");
	assert_eq!(
		h.await_position(output, seconds(2)),
		Some(output),
		"the flow must pass its own commit with no second wake"
	);
}

#[test]
fn a_wake_that_lands_during_a_commit_is_not_lost() {
	let h = harness();
	let v0 = h.engine.current_version().expect("current version");
	let actor = h.spawn_actor(v0);

	h.te.command("INSERT app::t [{ id: 1 }]");
	let first = h.engine.current_version().expect("current version");
	h.await_readable_through(first);
	h.wake(&actor);

	h.te.command("INSERT app::t [{ id: 2 }]");
	let target = h.engine.current_version().expect("current version");
	h.await_readable_through(target);
	h.wake(&actor);

	let rows = h.await_view_rows(2, seconds(10));
	assert_eq!(
		rows, 2,
		"a wake received during a commit must schedule a follow-up pull; nothing else \
		 wakes this actor, so losing it strands the second row"
	);
	assert!(
		h.await_position_at_least(target, seconds(5)).is_some(),
		"the follow-up pull must advance the flow position to at least the safe bound at \
		 the time of the wake"
	);
	drop(actor);
}

#[test]
fn a_burst_of_commits_loses_no_version_and_commits_none_twice() {
	let h = harness();
	let v0 = h.engine.current_version().expect("current version");
	let actor = h.spawn_actor(v0);

	let total = 9;
	for id in 0..total {
		h.te.command(&format!("INSERT app::t [{{ id: {id} }}]"));
		h.wake(&actor);
	}
	let target = h.engine.current_version().expect("current version");
	h.await_readable_through(target);
	h.wake(&actor);

	let rows = h.await_view_rows(total, seconds(15));
	assert_eq!(rows, total, "a burst must not drop an accumulated version");

	h.await_readable_through(h.engine.current_version().expect("current version"));
	let commits = h.view_bearing_records(v0);
	assert!(
		commits > 0 && commits <= total,
		"a flow with no readers folds pending source versions into one commit, so {total} inserts must \
		 yield between one and {total} commits: more means a version was committed twice, got {commits}"
	);
	drop(actor);
}

#[test]
fn a_flow_behind_the_backlog_recovers_through_the_loader() {
	let h = harness();
	let v0 = h.engine.current_version().expect("current version");
	let actor = h.spawn_actor(v0);

	let total = 12;
	for id in 0..total {
		h.te.command(&format!("INSERT app::t [{{ id: {id} }}]"));
	}
	let target = h.engine.current_version().expect("current version");
	h.await_readable_through(target);

	h.flow_position.advance(target);
	h.wake(&actor);

	let rows = h.await_view_rows(total, seconds(15));
	assert_eq!(rows, total, "the loader path must recover every version evicted from the backlog");
	assert!(
		h.await_position_at_least(target, seconds(10)).is_some(),
		"the catch-up must advance the flow position to at least the safe bound it \
		 recovered through"
	);

	h.te.actor_system().idle_for(millis(200));
	assert_eq!(
		h.view_rows(),
		total,
		"no version may be applied twice across the loader chunk and later backlog pulls"
	);
	drop(actor);
}

#[test]
fn a_flow_behind_the_queue_reads_the_log_only_up_to_where_the_queue_starts() {
	// The log holds no volatile rows, so a load past the queue's start skips volatile commits still in the queue.
	let h = harness_with(
		"CREATE TABLE app::t { id: int32 } WITH { durability: volatile }",
		"CREATE DEFERRED VIEW app::v { id: int32 } AS { FROM app::t MAP { id } }",
	);
	h.te.admin("CREATE TABLE app::keep { id: int32, pad: utf8 }");
	let v0 = h.engine.current_version().expect("current version");
	let actor = h.spawn_actor(v0);

	let pad = "x".repeat(128 * 1024);
	for id in 1..=2 {
		h.te.command(&format!("INSERT app::keep [{{ id: {id}, pad: \"{pad}\" }}]"));
		h.te.command(&format!("INSERT app::t [{{ id: {id} }}]"));
	}
	let target = h.engine.current_version().expect("current version");
	h.await_readable_through(target);
	match h.queue.pull(v0, target, ByteSize::from_bytes(u64::MAX)) {
		CommitPull::Behind {
			covered_from,
		} => assert!(
			v0 < covered_from && covered_from < target,
			"precondition: the queue must have dropped the first commit and still hold later ones, it starts at \
			 {covered_from:?}"
		),
		CommitPull::Hit {
			..
		} => panic!("precondition: a flow at {v0:?} must be behind the queue"),
	}

	h.wake(&actor);

	assert!(
		h.await_position_at_least(target, seconds(10)).is_some(),
		"the flow must read through every insert before its rows are counted"
	);
	assert_eq!(h.view_rows(), 2, "the view must hold every row of the volatile table");
	drop(actor);
}

#[test]
fn a_gated_reader_resumes_from_its_published_position_after_the_backlog_is_evicted_there() {
	let h = harness();
	h.te.admin("CREATE DEFERRED VIEW app::w { id: int32 } AS { FROM app::v MAP { id } }");
	let (reader, reader_sources, upstreams) = h.reader_flow();
	let reader_id = reader.id;
	assert!(
		upstreams.contains_key(&h.flow_id),
		"precondition: the reader must gate on the producer, otherwise it never takes the merged path"
	);
	h.tracker.set_upstreams(reader_id, upstreams);

	let v0 = h.engine.current_version().expect("current version");
	let producer = h.spawn_actor(v0);
	let consumer = h.spawn_flow_actor(reader, reader_sources, v0, h.substrate.clone());

	h.te.command("INSERT app::t [{ id: 1 }]");
	let first = h.engine.current_version().expect("current version");
	h.await_readable_through(first);
	h.wake(&producer);
	assert_eq!(h.await_view_rows(1, seconds(10)), 1, "the producer must emit the first row");
	let producer_position =
		h.await_position_at_least(first, seconds(10)).expect("the producer must publish its first commit");

	h.te.command("INSERT app::t [{ id: 2 }]");
	let read_end = h.engine.current_version().expect("current version");
	assert!(
		producer_position < read_end,
		"precondition: the producer must lag the version the reader reads through, otherwise the gate \
		 does not hold the reader below its read end"
	);
	h.await_readable_through(read_end);
	h.wake(&consumer);
	assert_eq!(
		h.await_query_rows("FROM app::w", 1, seconds(10)),
		Some(1),
		"the reader must handle the view row stamped with the first insert"
	);
	let position = h
		.poll_until(|| h.flow_position(reader_id).filter(|position| *position >= first), seconds(10))
		.expect("the reader must publish the position its first commit reached");

	let behinds = h.pull_behinds();
	h.flow_position.advance(position);

	h.wake(&producer);
	assert_eq!(h.await_view_rows(2, seconds(10)), 2, "the producer must emit the second row");
	assert!(
		h.await_position_at_least(read_end, seconds(10)).is_some(),
		"the producer must publish the commit carrying the second row"
	);
	h.await_readable_through(h.engine.current_version().expect("current version"));
	h.wake(&consumer);

	assert_eq!(
		h.await_query_rows("FROM app::w", 2, seconds(15)),
		Some(2),
		"the reader must handle the view row stamped after its published position"
	);
	assert_eq!(
		h.pull_behinds(),
		behinds,
		"a pull from the published position fell behind an eviction at that position, so the position \
		 passed a version the reader had not handled"
	);
	drop(consumer);
	drop(producer);
}

#[test]
fn a_gated_reader_held_below_its_safe_bound_wakes_its_lagging_producer() {
	let h = harness();
	h.te.admin("CREATE DEFERRED VIEW app::w { id: int32 } AS { FROM app::v MAP { id } }");
	let (reader, reader_sources, upstreams) = h.reader_flow();
	let reader_id = reader.id;
	assert!(
		upstreams.contains_key(&h.flow_id),
		"precondition: the reader must gate on the producer, otherwise it never takes the merged path"
	);
	h.tracker.set_upstreams(reader_id, upstreams);
	let v0 = h.engine.current_version().expect("current version");
	h.control.store(CommitVersion(u64::MAX));
	let producer = h.spawn_flow_actor_with_waker(h.flow.clone(), h.source_objects.clone(), v0, h.substrate.clone());
	let consumer = h.spawn_flow_actor_with_waker(reader, reader_sources, v0, h.substrate.clone());

	h.te.command("INSERT app::t [{ id: 1 }]");
	let safe = h.engine.current_version().expect("current version");
	h.await_readable_through(safe);
	assert_eq!(
		h.flow_position(h.flow_id),
		Some(v0),
		"precondition: the producer must still sit at v0, or the reader is never held on it"
	);
	h.wake(&consumer);

	assert!(
		h.await_position_at_least(safe, seconds(2)).is_some(),
		"the held reader must wake its producer, or the producer stays at v0 until a full wake that never comes"
	);
	assert_eq!(
		h.await_query_rows_stepping("FROM app::w", 1, seconds(2)),
		Some(1),
		"the producer's confirmed position must release the reader, so the row reaches app::w"
	);
	drop(consumer);
	drop(producer);
}

#[test]
fn a_reader_that_still_moves_wakes_its_producer_when_it_stops_below_its_safe_bound() {
	// A reader that moves part of the way must still wake its producer, otherwise both stop short of the bound.
	let h = harness();
	h.te.admin("CREATE DEFERRED VIEW app::w { id: int32 } AS { FROM app::v MAP { id } }");
	let (reader, reader_sources, upstreams) = h.reader_flow();
	let reader_id = reader.id;
	let v0 = h.engine.current_version().expect("current version");
	h.control.store(v0);
	let producer = h.spawn_flow_actor_with_waker(h.flow.clone(), h.source_objects.clone(), v0, h.substrate.clone());
	let consumer = h.spawn_flow_actor_with_waker(reader, reader_sources, v0, h.substrate.clone());

	h.te.command("INSERT app::t [{ id: 1 }]");
	let input = h.engine.current_version().expect("current version");
	h.await_readable_through(input);
	h.control.store(input);
	h.wake(&producer);
	assert_eq!(h.await_position(input, seconds(10)), Some(input), "precondition: the producer stops at the input");
	let output = h.engine.current_version().expect("current version");
	assert!(output > input, "precondition: the producer's own commit lies above its position");
	h.await_readable_through(output);
	assert_eq!(h.flow_position(reader_id), Some(v0), "precondition: the reader has not moved yet");

	h.tracker.set_upstreams(reader_id, upstreams);
	h.control.store(output);
	h.wake(&consumer);

	assert_eq!(
		h.await_position(output, seconds(2)),
		Some(output),
		"the reader moved to the producer's position and stopped, so it must wake the producer for the rest"
	);
	assert_eq!(
		h.await_flow_position(reader_id, output, seconds(2)),
		Some(output),
		"the producer's new position must release the reader"
	);
	drop(consumer);
	drop(producer);
}

#[test]
fn a_held_reader_wakes_its_lagging_producer_once_per_safe_bound() {
	struct DrainingRecorder {
		pending: Arc<AtomicBool>,
		received: mpsc::Sender<()>,
	}

	impl Actor for DrainingRecorder {
		type State = ();
		type Message = FlowActorMessage;

		fn init(&self, _ctx: &Context<Self::Message>) {}

		fn handle(&self, _state: &mut (), msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
			if matches!(msg, FlowActorMessage::Wake) {
				self.pending.store(false, Ordering::SeqCst);
				self.received.send(()).expect("the test still counts wakes");
			}
			Directive::Continue
		}

		fn config(&self) -> ActorConfig {
			ActorConfig::new()
		}
	}

	let h = harness();
	h.te.admin("CREATE DEFERRED VIEW app::w { id: int32 } AS { FROM app::v MAP { id } }");
	let (reader, reader_sources, upstreams) = h.reader_flow();
	let reader_id = reader.id;
	assert!(
		upstreams.contains_key(&h.flow_id),
		"precondition: the reader must gate on the producer, otherwise it never takes the merged path"
	);
	h.tracker.set_upstreams(reader_id, upstreams);
	h.control.store(CommitVersion(u64::MAX));
	let v0 = h.engine.current_version().expect("current version");
	let producer = h.spawn_actor(v0);
	let consumer = h.spawn_flow_actor(reader, reader_sources, v0, h.substrate.clone());

	let (sender, received) = mpsc::channel();
	let pending = Arc::new(AtomicBool::new(false));
	let recorder =
		h.engine.spawner()
			.spawn_ephemeral(
				"draining-recorder",
				DrainingRecorder {
					pending: Arc::clone(&pending),
					received: sender,
				},
			)
			.actor_ref()
			.clone();
	h.tracker.set_waker(h.flow_id, FlowWaker::new(recorder, pending, h.engine.clock().clone()));

	h.te.command("INSERT app::t [{ id: 1 }]");
	let safe = h.engine.current_version().expect("current version");
	h.await_readable_through(safe);
	for _ in 0..5 {
		assert!(consumer.actor_ref().send(FlowActorMessage::Drain).is_ok(), "send drain");
		h.te.actor_system().idle_for(millis(30));
	}
	h.te.actor_system().idle_for(millis(100));

	let wakes = received.try_iter().count();
	assert_eq!(
		wakes, 1,
		"five drains held at one safe bound must wake the producer exactly once, or each drain buys it an idle drain"
	);
	drop(consumer);
	drop(producer);
}

#[test]
fn a_gated_reader_far_behind_the_backlog_converges_through_the_loader() {
	let h = harness_with(
		"CREATE TABLE app::t { id: int32, pad: utf8 }",
		"CREATE DEFERRED VIEW app::v { id: int32, pad: utf8 } AS { FROM app::t MAP { id, pad } }",
	);
	h.te.admin("CREATE DEFERRED VIEW app::w { id: int32, pad: utf8 } AS { FROM app::v MAP { id, pad } }");
	let (reader, reader_sources, upstreams) = h.reader_flow();
	let reader_id = reader.id;
	h.tracker.set_upstreams(reader_id, upstreams);

	let v0 = h.engine.current_version().expect("current version");
	let producer = h.spawn_actor(v0);
	let consumer = h.spawn_flow_actor(reader, reader_sources, v0, h.substrate.clone());

	let total = 16;
	let pad = "x".repeat(700 * 1024);
	for id in 0..total {
		h.te.command(&format!("INSERT app::t [{{ id: {id}, pad: \"{pad}\" }}]"));
	}
	let target = h.engine.current_version().expect("current version");
	h.await_readable_through(target);
	h.wake(&producer);
	assert!(
		h.await_position_at_least(target, seconds(30)).is_some(),
		"the producer must consume every insert before the reader is exercised"
	);
	let produced = h.engine.current_version().expect("current version");
	h.await_readable_through(produced);
	h.wake(&producer);
	assert!(
		h.await_position_at_least(produced, seconds(30)).is_some(),
		"precondition: the producer must publish a position through every version the reader reads, or \
		 the reader parks below it and this harness has no waker to move it on"
	);
	assert_eq!(
		h.flow_position(reader_id),
		Some(v0),
		"precondition: the reader must not have consumed anything yet, or the eviction below proves nothing"
	);

	h.flow_position.advance(produced);
	h.wake(&consumer);

	assert!(
		h.poll_until(|| h.flow_position(reader_id).filter(|position| *position >= produced), seconds(30))
			.is_some(),
		"a reader far behind the backlog must converge through the loader; a merged drain that drops \
		 its partial reads on every loader round trip reloads the same windows forever and never \
		 advances its cursor"
	);
	drop(consumer);
	drop(producer);
}

struct RecordingLog {
	inner: Arc<dyn CommitLog>,
	reads: Arc<Mutex<Vec<((CommitVersion, Lsn), Vec<(CommitVersion, Lsn)>)>>>,
}

impl CommitLog for RecordingLog {
	fn read(
		&self,
		after: (CommitVersion, Lsn),
		up_to: CommitVersion,
		budget: ByteSize,
	) -> Result<Loaded, ValueError> {
		let loaded = self.inner.read(after, up_to, budget)?;
		let returned = loaded.entries.iter().map(|entry| (entry.version.commit, entry.lsn)).collect();
		self.reads.lock().unwrap().push((after, returned));
		Ok(loaded)
	}
}

#[test]
fn a_reader_never_walks_more_than_one_read_of_the_log_again() {
	// Without the right start every read of a view walks the whole backlog again, so a large backlog never drains.
	let mut h = harness_with(
		"CREATE TABLE app::t { id: int32, pad: utf8 }",
		"CREATE DEFERRED VIEW app::v { id: int32, pad: utf8 } AS { FROM app::t MAP { id, pad } }",
	);
	h.te.admin("CREATE DEFERRED VIEW app::w { id: int32 } AS { FROM app::v MAP { id } }");
	let (reader, reader_sources, upstreams) = h.reader_flow();
	let reader_id = reader.id;
	h.tracker.set_upstreams(reader_id, upstreams);

	let v0 = h.engine.current_version().expect("current version");
	let producer = h.spawn_actor(v0);
	let reads = Arc::new(Mutex::new(Vec::new()));
	let flow_wal = h.engine.ioc().resolve::<FlowWal>().expect("the harness registers the flow wal");
	let log = Arc::new(RecordingLog {
		inner: flow_wal.log.clone(),
		reads: reads.clone(),
	});
	let shared = replace(
		&mut h.loader_handle,
		h.engine.spawner()
			.spawn_flow("recording-loader", CommitLoader::new(log, CommitLoaderMetrics::default())),
	);
	let consumer = h.spawn_flow_actor(reader, reader_sources, v0, h.substrate.clone());

	let pad = "x".repeat(700 * 1024);
	for id in 0..40 {
		h.te.command(&format!("INSERT app::t [{{ id: {id}, pad: \"{pad}\" }}]"));
	}
	let target = h.engine.current_version().expect("current version");
	h.await_readable_through(target);
	h.wake(&producer);
	assert!(h.await_position_at_least(target, seconds(30)).is_some(), "the producer must consume every insert");
	let produced = h.engine.current_version().expect("current version");
	h.await_readable_through(produced);
	h.wake(&producer);
	assert!(h.await_position_at_least(produced, seconds(30)).is_some(), "the producer must pass its own commits");
	assert_eq!(h.flow_position(reader_id), Some(v0), "precondition: the reader has not consumed anything yet");

	h.flow_position.advance(produced);
	h.wake(&consumer);
	assert!(
		h.poll_until(|| h.flow_position(reader_id).filter(|position| *position >= produced), seconds(30))
			.is_some(),
		"the reader must converge through the loader"
	);
	assert_eq!(
		h.await_query_rows("FROM app::w", 40, seconds(10)),
		Some(40),
		"a read that starts too far into the log must not skip a record"
	);

	let reads = reads.lock().unwrap();
	assert!(reads.len() > 2, "precondition: the backlog must take several log reads, got {}", reads.len());
	let largest = reads.iter().map(|(_, returned)| returned.len()).max().unwrap_or(0);
	for (at, ((from, start), _)) in reads.iter().enumerate() {
		let again: BTreeSet<Lsn> = reads[..at]
			.iter()
			.flat_map(|(_, returned)| returned)
			.filter(|(commit, lsn)| commit <= from && lsn > start)
			.map(|(_, lsn)| *lsn)
			.collect();
		assert!(
			again.len() <= largest,
			"read {at} asked for versions after {} but walks {} records it already read, more than one whole read of {largest}",
			from.0,
			again.len()
		);
	}
	drop(consumer);
	drop(producer);
	drop(shared);
}

#[test]
fn the_pull_limit_bounds_how_far_a_flow_may_pull() {
	let h = harness();
	let v0 = h.engine.current_version().expect("current version");
	h.control.store(v0);
	let actor = h.spawn_actor_with_bounded_control(v0);

	h.te.command("INSERT app::t [{ id: 1 }]");
	h.te.command("INSERT app::t [{ id: 2 }]");
	let target = h.engine.current_version().expect("current version");
	h.await_readable_through(target);
	h.wake(&actor);

	h.te.actor_system().idle_for(millis(300));
	assert_eq!(
		h.tracker.all().get(&h.flow_id).copied(),
		Some(v0),
		"a flow must hold at the pull limit even though readable through is beyond it"
	);
	assert_eq!(h.view_rows(), 0, "no row above the pull limit may materialize");

	h.control.store(target);
	h.wake(&actor);
	assert_eq!(
		h.await_view_rows(2, seconds(10)),
		2,
		"raising the pull limit and waking must release exactly the held-back versions"
	);
	assert_eq!(h.await_position(target, seconds(5)), Some(target));
	drop(actor);
}

#[test]
fn a_released_through_overshoot_does_not_stall_or_overrun_the_pull() {
	let h = harness();
	let v0 = h.engine.current_version().expect("current version");
	h.control.store(CommitVersion(u64::MAX));
	let ahead = CommitQueue::new(
		ByteSize::from_mib(8),
		true,
		CommitVersion(h.engine.done_until().0 + 15),
		LOOKUP_TRACKER_ENTRIES_TESTING as usize,
		h.engine.clock().clone(),
	);
	let actor =
		h.spawn_flow_actor_on(ahead.clone(), h.flow.clone(), h.source_objects.clone(), v0, h.substrate.clone());

	h.te.command("INSERT app::t [{ id: 1 }]");
	let target = h.engine.current_version().expect("current version");
	h.await_readable_through(target);

	assert!(
		ahead.released_through().0 >= h.engine.done_until().0 + 5,
		"test precondition: released through must overshoot done_until by more than the 			 test's own commits"
	);

	h.wake(&actor);
	assert_eq!(
		h.await_view_rows(1, seconds(10)),
		1,
		"an overshooting released through must not stall the pull below done_until"
	);
	let done = h.engine.done_until();
	let position = h
		.await_position_at_least(target, seconds(5))
		.expect("the pull must advance at least through the insert");
	assert!(
		position <= done,
		"the pull advanced to {} which overruns done_until {}: versions beyond done \
		 until are not yet safe to consume",
		position.0,
		done.0
	);
	drop(actor);
}

#[test]
fn a_tick_that_commits_must_still_drain_afterwards() {
	let h = harness_with(
		"CREATE TABLE app::t { id: int32, g: int32, v: int32 } with { time: processing }",
		r#"CREATE DEFERRED VIEW app::v { g: int32, total: int64 } AS {
			FROM app::t
				| window tumbling { total: math::sum(v) }
					with { duration: 1s, drop: 0s }
					by { g }
		}"#,
	);
	assert!(h.flow.ticks(), "a flow whose operators never tick would skip on_tick's body entirely");
	h.te.admin("CREATE TABLE app::unrelated { id: int32 }");

	let Clock::Mock(clock) = h.engine.clock() else {
		panic!("this test separates arrival stamps by hand and needs the mock clock")
	};

	let v0 = h.engine.current_version().expect("current version");
	h.control.store(v0);
	let actor = h.spawn_actor_with_bounded_control(v0);

	let mut target = v0;
	for (id, expected_rows) in [(1u64, 1usize), (2, 2), (3, 3)] {
		if id > 1 {
			clock.advance_secs(3);
		}
		h.te.command(&format!("INSERT app::t [{{ id: {id}, g: 1, v: 5 }}]"));
		target = h.engine.current_version().expect("current version");
		h.await_readable_through(target);
		h.control.store(target);
		h.wake(&actor);
		assert_eq!(
			h.await_view_rows(expected_rows, seconds(10)),
			expected_rows,
			"each arrival must land in its own bucket, or the tick has no sealed group to commit"
		);
		assert_eq!(
			h.await_position(target, seconds(5)),
			Some(target),
			"the wake must settle the cursor before the tick, so that any later move is \
			 the tick's doing and nothing else's"
		);
	}

	h.te.command("INSERT app::unrelated [{ id: 1 }]");
	let gap = h.engine.current_version().expect("current version");
	h.await_readable_through(gap);
	h.control.store(gap);
	assert!(gap > target, "the test needs unconsumed safe versions above the settled cursor");

	assert!(actor.actor_ref().send(FlowActorMessage::Tick).is_ok(), "send tick");

	assert!(
		h.await_position_at_least(gap, seconds(10)).is_some(),
		"a tick that committed must still be drained afterwards: the cursor never reached \
		 {} though it was long safe, so the generation that tick promoted has nothing left \
		 to prune it (position is {:?})",
		gap.0,
		h.tracker.all().get(&h.flow_id).copied()
	);
	drop(actor);
}

#[test]
fn a_data_commit_that_held_a_forget_pass_asks_for_its_own_tick() {
	// Without the commit asking for a tick a held forget pass waits for the tick timer.
	let h = harness_with(
		"CREATE TABLE app::r { g: int32, name: utf8 } with { partition: { by: { g } } }; CREATE TABLE app::t { id: int32, g: int32, ts: datetime } with { time: event(ts) }",
		r#"CREATE DEFERRED VIEW app::v { id: int32, g: int32 } AS {
			FROM app::t
				left lookup { from app::r } as r using (g, r.g) with { emit: false, exact: false, forget: { left: 2s } }
				map { id, g }
		}"#,
	);
	let store = h.substrate.operators.clone().expect("the harness substrate carries an operator store");

	let v0 = h.engine.current_version().expect("current version");
	let actor = h.spawn_actor(v0);

	for (id, expected_rows) in [(1u64, 1usize), (2, 2), (3, 3), (4, 4)] {
		h.te.command(&format!(r#"INSERT app::t [{{ id: {id}, g: {id}, ts: "1970-01-01T00:0{id}:00Z" }}]"#));
		let target = h.engine.current_version().expect("current version");
		h.await_readable_through(target);
		h.wake(&actor);
		assert_eq!(h.await_view_rows(expected_rows, seconds(10)), expected_rows);
		assert!(h.await_position_at_least(target, seconds(5)).is_some(), "the wake must settle");
	}

	let forgotten = h.poll_until(|| Some(held_rows(&store)).filter(|held| *held <= 4), seconds(5));
	assert!(
		forgotten.is_some(),
		"each row moved the watermark past the row before it, so only the newest row may still be held; {} state \
		 rows are held because no tick ran the forget passes the data commits held back",
		held_rows(&store)
	);
	drop(actor);
}

#[test]
fn a_tick_commit_must_not_pass_itself_off_as_a_checkpoint() {
	// A tick commit counted as a checkpoint would stop the flow from ever saving a real one.
	let (_te, _health, actor) = quiet_actor();
	let mut harness = TestHarness::new(actor);
	let stale = DateTime::from_millis(0);
	harness.state_mut().cursor = CommitVersion(7);
	harness.state_mut().durable_cursor = CommitVersion(3);
	harness.state_mut().last_checkpoint_at = stale;
	harness.state_mut().committing = true;

	harness.send(FlowActorMessage::TickCommitted {
		result: Ok(()),
	});
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the reply must be handled");

	assert_eq!(harness.state().durable_cursor, CommitVersion(3), "a tick commit saves no checkpoint");
	assert_eq!(
		harness.state().last_checkpoint_at,
		stale,
		"a tick commit must not make the checkpoint look fresh, otherwise the next one is never due"
	);
}

fn ring_harness() -> Harness {
	harness_with(
		"CREATE TABLE app::t { id: int32, v: int32, ts: datetime } with { time: event(ts) }",
		"CREATE DEFERRED RINGBUFFER VIEW app::v { id: int32, v: int32 } \
		 WITH { capacity: 1000, row: { ttl: 1s } } \
		 AS { FROM app::t map { id, v } }",
	)
}

fn drive_ring_ttl_tick(h: &Harness) -> (FlowActorHandle, CommitVersion) {
	assert!(h.flow.ticks(), "a ring buffer sink with a row ttl must tick, or on_tick never runs");
	let substrate = h.substrate.clone();
	let v0 = h.engine.current_version().expect("current version");
	h.control.store(v0);
	let actor = h.spawn_actor_with_substrate(v0, substrate.clone());

	h.te.command(r#"INSERT app::t [{ id: 1, v: 10, ts: "1970-01-01T00:01:00Z" }]"#);
	let target = h.engine.current_version().expect("current version");
	h.await_readable_through(target);
	h.control.store(target);
	h.wake(&actor);
	assert_eq!(
		h.await_view_rows(1, seconds(10)),
		1,
		"the row must land in the ring before its ttl can have anything to evict"
	);
	assert_eq!(
		h.await_position(target, seconds(5)),
		Some(target),
		"the wake must settle before the tick, so the eviction is the tick's doing and \
		 nothing else's"
	);

	h.advance_source_watermarks(&substrate, DateTime::from_millis(120_000));

	let pre_tick = h.engine.current_version().expect("current version");
	assert!(actor.actor_ref().send(FlowActorMessage::Tick).is_ok(), "send tick");
	let tick_version =
		h.await_version_beyond(pre_tick, seconds(10)).expect("the tick must commit the eviction it fired");
	h.await_readable_through(tick_version);
	(actor, pre_tick)
}

#[test]
fn a_tick_fired_ttl_eviction_never_lands_in_the_commits_change_stream() {
	let h = ring_harness();
	let (_actor, pre_tick) = drive_ring_ttl_tick(&h);

	assert_eq!(
		h.poll_until(|| (h.view_rows() == 0).then_some(()), seconds(10)),
		Some(()),
		"precondition: the ttl eviction must still remove the expired row from storage, \
		 otherwise there is no eviction whose silence could be asserted"
	);
	assert!(
		h.view_change_beyond(pre_tick).is_none(),
		"a ttl eviction must leave no view change record on the tick commit"
	);
}

#[test]
fn a_tick_evictions_storage_delete_carries_the_slice_paths_pre_image() {
	let h = ring_harness();
	let (_actor, pre_tick) = drive_ring_ttl_tick(&h);

	let (evicted_key, evicted_pre) = h
		.poll_until(
			|| {
				h.logged_entries()
					.into_iter()
					.filter(|entry| entry.version.commit > pre_tick)
					.flat_map(|entry| entry.deltas.clone())
					.find_map(|delta| match delta {
						Delta::Remove {
							key,
							announce:
								RemoveAnnounce::Announced {
									pre,
								}
								| RemoveAnnounce::Unobserved {
									pre,
								},
						} if key.kind() == KeyTag::Row => Some((key, Some(pre))),
						_ => None,
					})
			},
			seconds(10),
		)
		.expect("the tick commit must delete the expired ring row");

	let inserted_post = h
		.logged_entries()
		.into_iter()
		.filter(|entry| entry.version.commit <= pre_tick)
		.flat_map(|entry| entry.deltas.clone())
		.find_map(|delta| match delta {
			Delta::Set {
				key,
				bytes,
				pre: SetPre::Absent,
			} if key == evicted_key => Some(bytes),
			_ => None,
		})
		.expect("the wake's slice commit must have inserted the ring row the tick later evicts");

	assert_eq!(
		evicted_pre,
		Some(inserted_post),
		"a tick-path Row remove must announce the same pre-image the slice path stored"
	);
}

#[test]
fn a_tick_evicts_an_expired_row_of_a_ttl_view_sink() {
	let h = harness_with(
		"CREATE TABLE app::t { id: int32, v: int32, ts: datetime } with { time: event(ts) }",
		"CREATE DEFERRED VIEW app::v { id: int32, v: int32 } \
		 WITH { row: { ttl: 1s } } \
		 AS { FROM app::t map { id, v } }",
	);
	let substrate = h.substrate.clone();
	let v0 = h.engine.current_version().expect("current version");
	h.control.store(v0);
	let actor = h.spawn_actor_with_substrate(v0, substrate.clone());

	h.te.command(r#"INSERT app::t [{ id: 1, v: 10, ts: "1970-01-01T00:01:00Z" }]"#);
	let target = h.engine.current_version().expect("current version");
	h.await_readable_through(target);
	h.control.store(target);
	h.wake(&actor);
	assert_eq!(
		h.await_view_rows(1, seconds(10)),
		1,
		"precondition: the row must land in the view before its ttl can have anything to evict"
	);
	assert_eq!(
		h.await_position(target, seconds(5)),
		Some(target),
		"precondition: the wake must settle before the tick, so the eviction is the tick's doing"
	);

	h.advance_source_watermarks(&substrate, DateTime::from_millis(120_000));
	assert!(actor.actor_ref().send(FlowActorMessage::Tick).is_ok(), "send tick");

	assert_eq!(
		h.poll_until(|| (h.view_rows() == 0).then_some(()), seconds(10)),
		Some(()),
		"a tick must fire the due ttl timer of a view sink, otherwise the expired row stays until \
		 the next input row arrives"
	);
}

#[test]
fn a_tick_that_evicts_the_owed_row_lifts_the_view_output_watermark() {
	let h = harness_with(
		"CREATE TABLE app::t { id: int32, v: int32, ts: datetime } with { time: event(ts) }",
		"CREATE DEFERRED VIEW app::v { id: int32, v: int32 } \
		 WITH { row: { ttl: 1s } } \
		 AS { FROM app::t map { id, v } }",
	);
	let substrate = h.substrate.clone();
	let published = || {
		substrate
			.output_watermarks
			.map()
			.entries()
			.into_iter()
			.filter(|(output, _)| matches!(output, ObjectId::View(_)))
			.map(|(_, published)| published.output_watermark.to_millis())
			.max()
	};
	let v0 = h.engine.current_version().expect("current version");
	h.control.store(v0);
	let actor = h.spawn_actor_with_substrate(v0, substrate.clone());

	h.te.command(r#"INSERT app::t [{ id: 1, v: 10, ts: "1970-01-01T00:01:00Z" }]"#);
	let target = h.engine.current_version().expect("current version");
	h.await_readable_through(target);
	h.control.store(target);
	h.wake(&actor);
	assert_eq!(h.await_view_rows(1, seconds(10)), 1, "precondition: the row must land in the view");
	assert_eq!(h.await_position(target, seconds(5)), Some(target), "precondition: the wake must settle");

	h.advance_source_watermarks(&substrate, DateTime::from_millis(120_000));
	assert!(
		published().is_none_or(|at| at < 120_000),
		"precondition: nothing may publish the full watermark before the tick evicts the owed row"
	);
	assert!(actor.actor_ref().send(FlowActorMessage::Tick).is_ok(), "send tick");

	assert_eq!(
		h.poll_until(|| (published() == Some(120_000)).then_some(()), seconds(10)),
		Some(()),
		"the tick evicted the owed row, so the view must be published complete through the watermark; \
		 last published {:?}",
		published()
	);
	assert_eq!(h.view_rows(), 0, "the eviction must be committed by the time the hold is lifted");
}

fn capacity_ring_harness() -> Harness {
	harness_with(
		"CREATE TABLE app::t { id: int32, v: int32, ts: datetime } with { time: event(ts) }",
		"CREATE DEFERRED RINGBUFFER VIEW app::v { id: int32, v: int32 } \
		 WITH { capacity: 2, row: { ttl: 1h } } \
		 AS { FROM app::t map { id, v } }",
	)
}

#[test]
fn only_the_capacity_eviction_of_the_three_changes_survives_the_lift_as_a_remove_then_an_insert() {
	let h = capacity_ring_harness();
	let substrate = h.substrate.clone();
	let v0 = h.engine.current_version().expect("current version");
	h.control.store(v0);
	let actor = h.spawn_actor_with_substrate(v0, substrate.clone());

	h.te.command(
		r#"INSERT app::t [{ id: 1, v: 10, ts: "1970-01-01T00:01:00Z" },
		                  { id: 2, v: 20, ts: "1970-01-01T00:01:01Z" }]"#,
	);
	let filled = h.engine.current_version().expect("current version");
	h.await_readable_through(filled);
	h.control.store(filled);
	h.wake(&actor);
	assert_eq!(
		h.await_view_rows(2, seconds(10)),
		2,
		"the ring must be filled to capacity before an overflow can evict anything"
	);
	assert_eq!(
		h.await_position(filled, seconds(5)),
		Some(filled),
		"the fill must settle first, so every delete counted below is an eviction"
	);
	let stable = h.engine.current_version().expect("current version");

	h.te.command(r#"INSERT app::t [{ id: 3, v: 30, ts: "1970-01-01T00:01:02Z" }]"#);
	let overflow = h.engine.current_version().expect("current version");
	h.await_readable_through(overflow);
	h.control.store(overflow);
	h.wake(&actor);
	assert_eq!(
		h.await_position(overflow, seconds(10)),
		Some(overflow),
		"the overflow row must be applied, or capacity never evicts the oldest row"
	);

	h.advance_source_watermarks(&substrate, DateTime::from_millis(7_200_000));
	let pre_tick = h.engine.current_version().expect("current version");
	assert!(actor.actor_ref().send(FlowActorMessage::Tick).is_ok(), "send tick");
	let tick_version =
		h.await_version_beyond(pre_tick, seconds(10)).expect("the tick must commit the ttl eviction");
	h.await_readable_through(tick_version);

	let deletes = h
		.poll_until(
			|| {
				let found: Vec<(TaggedKey, Option<EncodedBytes>, bool)> = h
					.logged_entries()
					.into_iter()
					.filter(|entry| entry.version.commit > stable)
					.flat_map(|entry| entry.deltas.clone())
					.filter_map(|delta| match delta {
						Delta::Remove {
							key,
							announce: RemoveAnnounce::Announced {
								pre,
							},
						} if key.kind() == KeyTag::Row => Some((key, Some(pre), true)),
						Delta::Remove {
							key,
							announce: RemoveAnnounce::Unobserved {
								pre,
							},
						} if key.kind() == KeyTag::Row => Some((key, Some(pre), false)),
						_ => None,
					})
					.collect();
				(found.len() == 3).then_some(found)
			},
			seconds(10),
		)
		.expect("the eviction and the two ttl expiries must reach the change stream");

	let victims: Vec<_> = deletes
		.iter()
		.filter(|(_, _, visible)| *visible)
		.map(|(key, _, _)| tagged_row_target(key).expect("row target").row)
		.collect();
	assert_eq!(victims.len(), 1, "only the capacity eviction is announced");
	assert!(
		deletes.iter().filter(|(_, _, visible)| !*visible).all(|(_, pre, _)| pre.is_some()),
		"both ttl expiries are hidden and keep their pre-image for replication"
	);
	let overwrites: Vec<TaggedKey> = h
		.logged_entries()
		.into_iter()
		.filter(|entry| entry.version.commit > stable)
		.flat_map(|entry| entry.deltas.clone())
		.filter_map(|delta| match delta {
			Delta::Set {
				key,
				pre: SetPre::Present(_),
				..
			} if key.kind() == KeyTag::Row => Some(key),
			_ => None,
		})
		.collect();
	assert!(overwrites.is_empty(), "an eviction never sets over a live row");

	let catalog = h.engine.catalog();
	let mut query = h.engine.begin_query(IdentityId::system()).expect("query transaction");
	let mut txn = Transaction::Query(&mut query);
	let lifted: Vec<Diff> = h
		.logged_entries()
		.into_iter()
		.filter(|entry| entry.version.commit > stable)
		.flat_map(|entry| lift_entry_changes(&entry, &catalog, &mut txn, |_| true).expect("lift changes"))
		.filter(|change| matches!(change.origin, ChangeOrigin::Object(ObjectId::View(_))))
		.flat_map(|change| change.diffs)
		.collect();

	assert_eq!(
		lifted.len(),
		2,
		"the lift must carry the eviction as a remove then an insert and drop both ttl expiries"
	);
	let Diff::Remove {
		pre,
		..
	} = &lifted[0]
	else {
		panic!("the eviction must lift as a remove first, got {lifted:?}");
	};
	assert_eq!(
		pre.iter().map(|row| row.row_number(0)).collect::<Vec<_>>(),
		vec![victims[0]],
		"the lifted remove names the evicted row"
	);
	let Diff::Insert {
		post,
		..
	} = &lifted[1]
	else {
		panic!("the eviction must lift as an insert second, got {lifted:?}");
	};
	let inserted = post.iter().map(|row| row.row_number(0)).collect::<Vec<_>>();
	assert_eq!(inserted.len(), 1, "the lifted insert names one row");
	assert!(inserted[0] > victims[0], "the lifted insert names a fresh row number above the evicted one");
	drop(actor);
}

#[test]
fn operator_state_lives_in_the_operator_store_and_never_reaches_the_multi_store() {
	let h = harness_with(
		"CREATE TABLE app::t { id: int32, g: int32, ts: datetime } with { time: event(ts) }",
		"CREATE DEFERRED VIEW app::v { g: int32, total: int64 } \
		 AS { FROM app::t AGGREGATE { total: math::count(id) } BY { g } }",
	);
	let v0 = h.engine.current_version().expect("current version");
	h.control.store(v0);
	let actor = h.spawn_actor_with_bounded_control(v0);

	h.te.command(
		r#"INSERT app::t [{id: 1, g: 1, ts: "1970-01-01T00:00:00Z"},
		                   {id: 2, g: 1, ts: "1970-01-01T00:01:00Z"},
		                   {id: 3, g: 2, ts: "1970-01-01T00:02:00Z"}]"#,
	);
	let target = h.engine.current_version().expect("current version");
	h.await_readable_through(target);
	h.control.store(target);
	h.wake(&actor);
	assert_eq!(h.await_view_rows(2, seconds(10)), 2, "the aggregate must materialize its two groups");
	assert_eq!(h.await_position(target, seconds(5)), Some(target));

	assert!(
		held_rows(h.substrate.operators.as_ref().expect("the harness substrate carries an operator store")) > 0,
		"the aggregate's operator state must land in the shared operator store"
	);

	let query = h.engine.multi().begin_query(h.engine.multi().generate_transaction_id()).expect("query");
	for operator in h.flow.get_operator_ids() {
		let leaked = query
			.range(&system_ctx(), OperatorStateKey::node_range(operator), RangeScope::All, 1024)
			.collect::<Result<Vec<_>, ValueError>>()
			.expect("scan the operator's state range");
		assert!(
			leaked.is_empty(),
			"the multi store must receive ZERO operator-state writes, operator {} has {}",
			operator.0,
			leaked.len()
		);
	}
	drop(query);

	let logged_state_keys = h
		.logged_entries()
		.into_iter()
		.flat_map(|entry| entry.deltas.clone())
		.filter(|delta| delta.key().kind() == KeyTag::OperatorState)
		.count();
	assert_eq!(logged_state_keys, 0, "no logged commit entry may carry an OperatorState key either");

	let (notify, stopped) = mpsc::channel();
	assert!(actor
		.actor_ref()
		.send(FlowActorMessage::Stop {
			delete_checkpoint: false,
			reply: Box::new(move || notify.send(()).expect("the test waits for the stop")),
		})
		.is_ok());
	h.te.actor_system().await_message(&stopped, "the first actor must stop before the restart");

	let (restarted_store, _restarted_guard) = sqlite_store(&h.engine.spawner());
	let substrate2 = FlowSubstrate::with_dictionary(
		h.engine.dictionary_allocators(),
		restarted_store,
		WriteTracker::detached(),
	);
	let operators2 = substrate2.operators.clone().expect("the test substrate carries an operator store");
	assert_eq!(held_rows(&operators2), 0, "the restarted operator store starts empty");
	let committer2 = Committer::new(
		h.engine.clone(),
		h.tracker.clone(),
		FlowMaterialization::new(ReaderPosition::new(), FlowPositionTracker::new()),
		operators2.clone(),
	);
	let committer2_handle =
		h.engine.spawner().spawn_flow("pull-protocol-committer-restart", CommitterActor::new(committer2));
	let health2 = FlowHealthRegistry::new();
	let (poisoned, reports) = mpsc::channel();
	let supervisor2 =
		h.engine.spawner()
			.spawn_ephemeral(
				"pull-protocol-restart-poison-recorder",
				PoisonRecorder {
					poisoned,
				},
			)
			.actor_ref()
			.clone();
	let actor2 = h.engine.spawner().spawn_flow(
		"pull-protocol-flow-restart",
		FlowActor::new(FlowActorParams {
			engine: h.engine.clone(),
			supervisor: supervisor2,
			committer: committer2_handle.actor_ref().clone(),
			terminal_committer: committer2_handle.actor_ref().clone(),
			queue: h.queue.clone(),
			loader: h.loader_handle.actor_ref().clone(),
			scanner: h.scanner.clone(),
			control: h.control.clone(),
			custom_operators: CustomOperators::default(),
			substrate: substrate2.clone(),
			operator_metrics: OperatorMetricsRegistry::new(),
			clock: h.engine.clock().clone(),
			health: health2.clone(),
			flow_tracker: h.tracker.clone(),
			flow: h.flow.clone(),
			members: Vec::new(),
			source_objects: h.source_objects.clone(),
			completeness_objects: None,
			cursor: target,
			cursor_lsn: Lsn::new(0),
			pull_batch_bytes: ByteSize::from_mib(8),
			load_batch_bytes: ByteSize::from_mib(8),
			checkpoint_lag: 10_000,
			checkpoint_max_age: Duration::from_milliseconds(5_000).unwrap(),
			retry_limit: 3,
			retry_backoff: Duration::from_milliseconds(50).unwrap(),
			wake_coalesce: Duration::from_nanoseconds_const(FLOW_WAKE_COALESCE_NANOS),
			batch_size: 8,
		}),
	);

	h.te.command(r#"INSERT app::t [{id: 4, g: 3, ts: "1970-01-01T00:03:00Z"}]"#);
	let after_restart = h.engine.current_version().expect("current version");
	h.await_readable_through(after_restart);
	h.control.store(after_restart);
	h.wake(&actor2);

	assert!(
		h.await_position_at_least(after_restart, seconds(10)).is_some(),
		"the restarted actor must boot against an empty operator store and keep consuming \
		 (position is {:?})",
		h.tracker.all().get(&h.flow_id).copied()
	);
	let reported = reports.try_recv();
	assert!(reported.is_err(), "an empty operator store at boot must not poison the flow: {reported:?}");
	assert!(held_rows(&operators2) > 0, "the restarted flow must rebuild its state in its own operator store");
	drop(actor2);
}

#[test]
fn the_ring_sink_metadata_mirror_tracks_the_mvcc_row() {
	let h = harness_with(
		"CREATE TABLE app::t { id: int32, v: int32, ts: datetime } with { time: event(ts) }",
		"CREATE DEFERRED RINGBUFFER VIEW app::v { id: int32, v: int32 } \
		 WITH { capacity: 3 } AS { FROM app::t map { id, v } }",
	);
	let v0 = h.engine.current_version().expect("current version");
	h.control.store(v0);
	let actor = h.spawn_actor_with_bounded_control(v0);

	for id in 1..=6u32 {
		h.te.command(&format!(r#"INSERT app::t [{{ id: {id}, v: {id}, ts: "1970-01-01T00:{id:02}:00Z" }}]"#));
		let target = h.engine.current_version().expect("current version");
		h.await_readable_through(target);
		h.control.store(target);
		h.wake(&actor);
		assert_eq!(
			h.await_position(target, seconds(10)),
			Some(target),
			"each row must settle, or the eviction it triggers has not run yet"
		);
	}
	assert_eq!(h.view_rows(), 3, "precondition: the ring must be at capacity, so head has moved");

	let stored = {
		let query = h.engine.multi().begin_query(h.engine.multi().generate_transaction_id()).expect("query");
		let rows: Vec<_> = query
			.range(&system_ctx(), TaggedKeyBoundRange::all(), RangeScope::All, 100_000)
			.collect::<Result<Vec<_>, ValueError>>()
			.expect("scan for the ringbuffer metadata row")
			.into_iter()
			.filter(|row| row.key.kind() == KeyTag::RingBufferMetadata)
			.collect();
		assert_eq!(rows.len(), 1, "the test view owns exactly one unpartitioned metadata row");
		decode_ringbuffer_metadata(EncodedPodRow::view(&rows[0].bytes)).expect("decode the metadata row")
	};

	let mirrored: Vec<RingBufferMetadata> =
		h.flow.get_operator_ids()
			.flat_map(|operator| {
				h.substrate
					.operators
					.as_ref()
					.expect("the harness substrate carries an operator store")
					.walk(OperatorStateKey::node_range(operator), WalkStep::new(NonZeroU64::MAX))
					.map(|item| item.expect("the mirrored metadata walk reads"))
					.filter(|(key, _)| {
						OperatorStateKey::decode_inner(key.as_slice())
							.is_some_and(|(_, ks, _)| ks == KeyspaceId::RINGBUFFER_META)
					})
					.map(|(_, row)| {
						decode_ringbuffer_metadata(&EncodedPodRow::new(row.body()))
							.expect("decode the mirrored metadata row")
					})
					.collect::<Vec<_>>()
			})
			.collect();

	assert_eq!(mirrored.len(), 1, "the sink must keep exactly one mirror for its global metadata");
	assert_eq!(
		mirrored[0], stored,
		"the operator state mirror and the mvcc row must carry the same count and head: \
		 the mirror is what a replay reads, so any drift makes the replay assign different \
		 storage row numbers than the live run did"
	);
	assert!(mirrored[0].head > 0, "precondition: an eviction must have moved the head");
	drop(actor);
}

use std::{
	fmt::Debug,
	marker::PhantomData,
	sync::{Mutex as StdMutex, atomic::AtomicUsize},
};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_engine_api::engine::StandardEngine;
use reifydb_engine_impl::engine::EngineInternals;
use reifydb_flow_async::{
	operator::{
		BoxedHostOperator, HostOperator, OperatorOutput,
		host::{HostContext, TxnHostContext},
	},
	timer::wheel::TimerWheel,
};
use reifydb_flow_window::{state::forget_pass::enqueue, timer::Timer};
use reifydb_model::{
	actors::pending::PendingWrite,
	common::TimeDomain,
	flow::operator::{FlowNode, OperatorDef},
	interface::{
		catalog::{flow::FlowEdge, id::object::ViewId},
		change::Diffs,
		flow::OperatorCapability,
	},
	internal_error,
	key::row::RowKey,
	operator_with::ApplyWith,
	state::timer::{StateStore, TimerKind},
};
use reifydb_runtime::{
	actor::{
		context::Context,
		system::ActorConfig,
		testing::TestHarness,
		traits::{Actor, Directive},
	},
	context::clock::MockClock,
};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	factory::time::at_millis,
	util::hash::Hash128,
	value::{
		row_number::RowNumber,
		system_columns::SystemColumn,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use tracing::{
	Subscriber,
	field::{Field, Visit},
	span::{Attributes, Id},
	subscriber::with_default,
};
use tracing_subscriber::{
	Layer, Registry,
	layer::{Context as LayerContext, SubscriberExt},
	registry::LookupSpan,
};

use crate::operator::registry::{CustomOperatorEntry, CustomOperators, tests::native_entry};

struct Boom {
	id: OperatorId,
}

impl HostOperator for Boom {
	fn id(&self) -> OperatorId {
		self.id
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		Ok(change.into())
	}

	fn on_timer(
		&mut self,
		_host: &mut dyn HostContext,
		_timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		Err(ValueError(Box::new(Diagnostic {
			code: "TEST_TIMER_HANDLER_FAILED".to_string(),
			message: "the timer handler failed".to_string(),
			..Default::default()
		})))
	}
}

struct Silent {
	id: OperatorId,
}

impl HostOperator for Silent {
	fn id(&self) -> OperatorId {
		self.id
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		Ok(change.into())
	}

	fn on_timer(
		&mut self,
		_host: &mut dyn HostContext,
		_timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		Ok(None)
	}
}

struct Ring {
	id: OperatorId,
}

impl HostOperator for Ring {
	fn id(&self) -> OperatorId {
		self.id
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		Ok(change.into())
	}

	fn on_timer(
		&mut self,
		_host: &mut dyn HostContext,
		timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		let layout = layout_of(&[
			("id", TypeSpec::bare(ValueType::Int32)),
			(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
			(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
		]);
		let rows = rows_of(
			&layout,
			vec![vec![
				("id", Value::Int32(1)),
				(SystemColumn::RowNumbers.name(), Value::Uint64(1)),
				(SystemColumn::Time.name(), Value::DateTime(timer.due)),
			]],
		);
		let mut diffs = Diffs::new();
		diffs.push(Diff::insert(rows));
		Ok(Some(OperatorOutput::all(diffs, timer.due)))
	}
}

struct Seen {
	id: OperatorId,
	rows: Arc<AtomicUsize>,
}

impl HostOperator for Seen {
	fn id(&self) -> OperatorId {
		self.id
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		self.rows.fetch_add(change.row_count(), Ordering::SeqCst);
		Ok(change.into())
	}

	fn on_timer(
		&mut self,
		_host: &mut dyn HostContext,
		_timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		Ok(None)
	}
}

struct Idle<M> {
	_marker: PhantomData<fn() -> M>,
}

impl<M: Send + 'static> Actor for Idle<M> {
	type State = ();
	type Message = M;

	fn init(&self, _ctx: &Context<Self::Message>) {}

	fn handle(&self, _state: &mut (), _msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

fn idle<M: Send + 'static>(engine: &StandardEngine, name: &str) -> ActorRef<M> {
	engine.spawner()
		.spawn_ephemeral(
			name,
			Idle::<M> {
				_marker: PhantomData,
			},
		)
		.actor_ref()
		.clone()
}

struct PoisonRecorder {
	poisoned: mpsc::Sender<(Vec<FlowId>, String)>,
}

impl Actor for PoisonRecorder {
	type State = ();
	type Message = FlowSupervisorMessage;

	fn init(&self, _ctx: &Context<Self::Message>) {}

	fn handle(&self, _state: &mut (), msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		if let FlowSupervisorMessage::Poisoned {
			flows,
			reason,
		} = msg
		{
			self.poisoned.send((flows, reason)).expect("the test still listens for poison reports");
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

struct TickRecorder {
	sources: mpsc::Sender<SourceVersion>,
}

impl Actor for TickRecorder {
	type State = ();
	type Message = CommitterMessage;

	fn init(&self, _ctx: &Context<Self::Message>) {}

	fn handle(&self, _state: &mut (), msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		if let CommitterMessage::Tick {
			source,
			..
		} = msg
		{
			self.sources.send(source).expect("the test still listens for tick commits");
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

fn recorder(engine: &StandardEngine, sources: mpsc::Sender<SourceVersion>) -> ActorRef<CommitterMessage> {
	engine.spawner()
		.spawn_ephemeral(
			"tick-stamp-committer",
			TickRecorder {
				sources,
			},
		)
		.actor_ref()
		.clone()
}

fn timer_operators() -> CustomOperators {
	let mut operators = CustomOperators::default();
	operators.register(test_entry(
		"boom",
		Arc::new(|id| {
			Box::new(Boom {
				id,
			}) as BoxedHostOperator
		}),
	));
	operators.register(test_entry(
		"silent",
		Arc::new(|id| {
			Box::new(Silent {
				id,
			}) as BoxedHostOperator
		}),
	));
	operators
}

fn test_entry(name: &str, factory: Arc<dyn Fn(OperatorId) -> BoxedHostOperator + Send + Sync>) -> CustomOperatorEntry {
	native_entry(name, Arc::new(move |id, _params, _with| Ok(factory(id))))
}

fn unit_operators(rows: Arc<AtomicUsize>) -> CustomOperators {
	let mut operators = CustomOperators::default();
	operators.register(test_entry(
		"ring",
		Arc::new(|id| {
			Box::new(Ring {
				id,
			}) as BoxedHostOperator
		}),
	));
	operators.register(test_entry(
		"seen",
		Arc::new(move |id| {
			Box::new(Seen {
				id,
				rows: rows.clone(),
			}) as BoxedHostOperator
		}),
	));
	operators
}

fn failing_unit_operators() -> CustomOperators {
	let mut operators = CustomOperators::default();
	operators.register(test_entry(
		"boom",
		Arc::new(|id| {
			Box::new(Boom {
				id,
			}) as BoxedHostOperator
		}),
	));
	operators.register(test_entry(
		"seen",
		Arc::new(|id| {
			Box::new(Seen {
				id,
				rows: Arc::new(AtomicUsize::new(0)),
			}) as BoxedHostOperator
		}),
	));
	operators
}

fn flow_named(engine: &StandardEngine, name: &str) -> FlowId {
	let mut query = engine.begin_query(IdentityId::system()).expect("query");
	let mut txn = Transaction::Query(&mut query);
	let namespace = engine
		.catalog()
		.find_namespace_by_name(&mut txn, "app")
		.expect("namespace")
		.expect("the test declares namespace app");
	engine.catalog()
		.find_flow_by_name(&mut txn, namespace.id(), name)
		.expect("flow lookup")
		.expect("every deferred view the test declares has a flow")
		.id
}

fn view_named(engine: &StandardEngine, name: &str) -> ViewId {
	let mut query = engine.begin_query(IdentityId::system()).expect("query");
	let mut txn = Transaction::Query(&mut query);
	let namespace = engine
		.catalog()
		.find_namespace_by_name(&mut txn, "app")
		.expect("namespace")
		.expect("the test declares namespace app");
	engine.catalog()
		.find_view_by_name(&mut txn, namespace.id(), name)
		.expect("view lookup")
		.expect("the test declares the view")
		.id()
}

fn apply_node(id: OperatorId, operator: &str) -> FlowNode {
	FlowNode::new(
		id,
		OperatorDef::Apply {
			operator: operator.to_string(),
			params: Vec::new(),
			with: ApplyWith::default(),
		},
	)
}

fn unit_actor(rows: Arc<AtomicUsize>) -> (TestEngine, FlowActor) {
	unit_actor_with("ring", unit_operators(rows), |engine| idle(engine, "unit-tick-supervisor"))
}

fn unit_actor_with(
	timed: &str,
	operators: CustomOperators,
	supervisor: impl FnOnce(&StandardEngine) -> ActorRef<FlowSupervisorMessage>,
) -> (TestEngine, FlowActor) {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();

	te.admin("CREATE NAMESPACE app");
	te.admin("CREATE TABLE app::t { id: int32 }");
	te.admin("CREATE DEFERRED VIEW app::v { id: int32 } AS { FROM app::t MAP { id } }");
	te.admin("CREATE DEFERRED VIEW app::w { id: int32 } AS { FROM app::v MAP { id } }");
	te.admin("CREATE DEFERRED VIEW app::x { id: int32 } AS { FROM app::w MAP { id } }");
	let v = view_named(&engine, "v");
	let w = view_named(&engine, "w");

	let substrate = FlowSubstrate::with_dictionary(
		engine.dictionary_allocators(),
		engine.operator_state(),
		WriteTracker::detached(),
	);
	arm_due_timer(&engine, &substrate);

	let mut head = FlowDag::builder(FLOW);
	head.add_node(FlowNode::new(
		SOURCE,
		OperatorDef::SourceView {
			view: v,
		},
	));
	head.add_node(apply_node(TIMED, timed));
	head.add_node(FlowNode::new(
		SINK,
		OperatorDef::SinkTableView {
			view: w,
		},
	));
	head.add_edge(FlowEdge::new(1, head.id(), SOURCE, TIMED)).expect("edge");
	head.add_edge(FlowEdge::new(2, head.id(), TIMED, SINK)).expect("edge");
	let head = head.build();

	let mut member = FlowDag::builder(flow_named(&engine, "x"));
	member.add_node(FlowNode::new(
		MEMBER_SOURCE,
		OperatorDef::SourceView {
			view: w,
		},
	));
	member.add_node(apply_node(MEMBER_SEEN, "seen"));
	member.add_edge(FlowEdge::new(3, member.id(), MEMBER_SOURCE, MEMBER_SEEN)).expect("edge");
	let member = member.build();

	let committer = idle(&engine, "unit-tick-committer");
	let actor = FlowActor::new(FlowActorParams {
		engine: engine.clone(),
		supervisor: supervisor(&engine),
		committer: committer.clone(),
		terminal_committer: committer,
		queue: CommitQueue::new(
			ByteSize::from_mib(8),
			false,
			CommitVersion(0),
			LOOKUP_TRACKER_ENTRIES_TESTING as usize,
			engine.clock().clone(),
		),
		loader: idle(&engine, "unit-tick-loader"),
		scanner: idle(&engine, "unit-tick-scanner"),
		control: PullLimit::new(),
		custom_operators: operators,
		substrate,
		operator_metrics: OperatorMetricsRegistry::new(),
		clock: engine.clock().clone(),
		health: FlowHealthRegistry::new(),
		flow_tracker: FlowPositionTracker::new(),
		flow: head,
		members: vec![(member, w)],
		source_objects: Arc::new(BTreeSet::new()),
		completeness_objects: None,
		cursor: CommitVersion(0),
		cursor_lsn: Lsn::new(0),
		pull_batch_bytes: ByteSize::from_mib(8),
		load_batch_bytes: ByteSize::from_mib(8),
		checkpoint_lag: 10_000,
		checkpoint_max_age: Duration::from_milliseconds(5_000).unwrap(),
		retry_limit: RETRY_LIMIT,
		retry_backoff: Duration::from_milliseconds(50).unwrap(),
		wake_coalesce: Duration::from_nanoseconds_const(FLOW_WAKE_COALESCE_NANOS),
		batch_size: 8,
	});

	(te, actor)
}

struct PendingRecorder {
	ticks: mpsc::Sender<Pending>,
}

impl Actor for PendingRecorder {
	type State = ();
	type Message = CommitterMessage;

	fn init(&self, _ctx: &Context<Self::Message>) {}

	fn handle(&self, _state: &mut (), msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		if let CommitterMessage::Tick {
			pending,
			..
		} = msg
		{
			self.ticks.send(pending).expect("the test still listens for expire commits");
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

fn expire_actor() -> (TestEngine, FlowActor, ViewId, mpsc::Receiver<Pending>) {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();

	te.admin("CREATE NAMESPACE app");
	te.admin("CREATE TABLE app::t { id: int32 }");
	te.admin("CREATE DEFERRED VIEW app::v { id: int32 } AS { FROM app::t MAP { id } }");
	te.admin("CREATE DEFERRED VIEW app::w { id: int32 } AS { FROM app::v MAP { id } }");
	let v = view_named(&engine, "v");
	let w = view_named(&engine, "w");

	let substrate = FlowSubstrate::with_dictionary(
		engine.dictionary_allocators(),
		engine.operator_state(),
		WriteTracker::detached(),
	);

	let mut builder = FlowDag::builder(FLOW);
	builder.add_node(FlowNode::new(
		SOURCE,
		OperatorDef::SourceView {
			view: v,
		},
	));
	builder.add_node(apply_node(TIMED, "boom"));
	builder.add_node(FlowNode::new(
		SINK,
		OperatorDef::SinkTableView {
			view: w,
		},
	));
	builder.add_edge(FlowEdge::new(1, builder.id(), SOURCE, TIMED)).expect("edge");
	builder.add_edge(FlowEdge::new(2, builder.id(), TIMED, SINK)).expect("edge");
	let flow = builder.build();

	let (ticks, received) = mpsc::channel();
	let committer = engine
		.spawner()
		.spawn_ephemeral(
			"expire-committer",
			PendingRecorder {
				ticks,
			},
		)
		.actor_ref()
		.clone();
	let actor = FlowActor::new(FlowActorParams {
		engine: engine.clone(),
		supervisor: idle(&engine, "expire-supervisor"),
		committer: committer.clone(),
		terminal_committer: committer,
		queue: CommitQueue::new(
			ByteSize::from_mib(8),
			false,
			CommitVersion(0),
			LOOKUP_TRACKER_ENTRIES_TESTING as usize,
			engine.clock().clone(),
		),
		loader: idle(&engine, "expire-loader"),
		scanner: idle(&engine, "expire-scanner"),
		control: PullLimit::new(),
		custom_operators: timer_operators(),
		substrate,
		operator_metrics: OperatorMetricsRegistry::new(),
		clock: engine.clock().clone(),
		health: FlowHealthRegistry::new(),
		flow_tracker: FlowPositionTracker::new(),
		flow,
		members: Vec::new(),
		source_objects: Arc::new(BTreeSet::new()),
		completeness_objects: None,
		cursor: CommitVersion(0),
		cursor_lsn: Lsn::new(0),
		pull_batch_bytes: ByteSize::from_mib(8),
		load_batch_bytes: ByteSize::from_mib(8),
		checkpoint_lag: 10_000,
		checkpoint_max_age: Duration::from_milliseconds(5_000).unwrap(),
		retry_limit: RETRY_LIMIT,
		retry_backoff: Duration::from_milliseconds(50).unwrap(),
		wake_coalesce: Duration::from_nanoseconds_const(FLOW_WAKE_COALESCE_NANOS),
		batch_size: 8,
	});

	(te, actor, w, received)
}

fn hand_off(harness: &mut TestHarness<FlowActor>, keys: Vec<EncodedKey>) {
	harness.send(FlowActorMessage::RemoveExpired {
		keys,
		visibility: RemoveVisibility::Announced,
	});
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the hand-off must be handled");
}

fn next_expire_commit(te: &TestEngine, ticks: &mpsc::Receiver<Pending>) -> Pending {
	te.actor_system().await_message(ticks, "the expire commit must go out")
}

fn no_expire_commit(te: &TestEngine, ticks: &mpsc::Receiver<Pending>) -> bool {
	te.actor_system().no_message(ticks)
}

fn announced_remove(pending: &Pending, key: &EncodedKey) -> bool {
	matches!(
		pending.write_at(key),
		Some(PendingWrite::Remove {
			announce: RemoveVisibility::Announced
		})
	)
}

fn source_view(engine: &StandardEngine) -> ViewId {
	let mut query = engine.begin_query(IdentityId::system()).expect("query");
	let mut txn = Transaction::Query(&mut query);
	let namespace = engine
		.catalog()
		.find_namespace_by_name(&mut txn, "app")
		.expect("namespace")
		.expect("the test declares namespace app");
	engine.catalog()
		.find_view_by_name(&mut txn, namespace.id(), "v")
		.expect("view lookup")
		.expect("the test declares view v")
		.id()
}

fn arm_due_timer(engine: &StandardEngine, substrate: &FlowSubstrate) {
	let (version, lease) = engine.acquire_current_snapshot_lease().expect("lease");
	let query =
		engine.multi().begin_query_at_version(engine.multi().generate_transaction_id(), &lease).expect("query");
	let state_query = engine
		.multi()
		.begin_query_at_version(engine.multi().generate_transaction_id(), &lease)
		.expect("state query");
	let mut txn = DeferredTransaction::new(DeferredParams {
		ctx: system_ctx(),
		version,
		pending: Pending::new(),
		query: Some(query),
		state_query: Some(state_query),
		catalog: engine.catalog(),
		interceptors: engine.create_interceptors(),
		clock: engine.clock().clone(),
		substrate: substrate.clone(),
		lookup: None,
	});
	SourceWatermarks::advance(SOURCE, &mut txn, at_millis(FLOW_WATERMARK_MS)).expect("advance source watermark");
	TimerWheel::arm(
		TIMED,
		&mut txn,
		&Timer {
			due: at_millis(DUE_MS),
			kind: TimerKind::Seal,
			key: EncodedKey::new(b"bucket"),
		},
	)
	.expect("arm timer");
	let pending = txn.take_pending();
	persist(&engine.operator_state(), &pending);
}

fn ticking_actor() -> (TestEngine, FlowHealthRegistry, FlowActor) {
	actor_with_due_timer(true)
}

fn quiet_actor() -> (TestEngine, FlowHealthRegistry, FlowActor) {
	actor_with_due_timer(false)
}

fn actor_with_due_timer(armed: bool) -> (TestEngine, FlowHealthRegistry, FlowActor) {
	actor_with(armed, "boom", |engine| idle(engine, "tick-failures-committer"))
}

fn actor_with(
	armed: bool,
	operator: &str,
	committer: impl FnOnce(&StandardEngine) -> ActorRef<CommitterMessage>,
) -> (TestEngine, FlowHealthRegistry, FlowActor) {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();

	te.admin("CREATE NAMESPACE app");
	te.admin("CREATE TABLE app::t { id: int32 }");
	te.admin("CREATE DEFERRED VIEW app::v { id: int32 } AS { FROM app::t MAP { id } }");

	let substrate = FlowSubstrate::with_dictionary(
		engine.dictionary_allocators(),
		engine.operator_state(),
		WriteTracker::detached(),
	);
	if armed {
		arm_due_timer(&engine, &substrate);
	}

	let mut builder = FlowDag::builder(FLOW);
	builder.add_node(FlowNode::new(
		SOURCE,
		OperatorDef::SourceView {
			view: source_view(&engine),
		},
	));
	builder.add_node(FlowNode::new(
		TIMED,
		OperatorDef::Apply {
			operator: operator.to_string(),
			params: Vec::new(),
			with: ApplyWith::default(),
		},
	));
	builder.add_edge(FlowEdge::new(1, builder.id(), SOURCE, TIMED)).expect("edge");
	let flow = builder.build();
	assert!(flow.ticks(), "precondition: the flow must tick, otherwise on_tick returns without working");

	let health = FlowHealthRegistry::new();
	let committer_ref = committer(&engine);
	let actor = FlowActor::new(FlowActorParams {
		engine: engine.clone(),
		supervisor: idle(&engine, "tick-failures-supervisor"),
		committer: committer_ref.clone(),
		terminal_committer: committer_ref,
		queue: CommitQueue::new(
			ByteSize::from_mib(8),
			false,
			CommitVersion(0),
			LOOKUP_TRACKER_ENTRIES_TESTING as usize,
			engine.clock().clone(),
		),
		loader: idle(&engine, "tick-failures-loader"),
		scanner: idle(&engine, "tick-failures-scanner"),
		control: PullLimit::new(),
		custom_operators: timer_operators(),
		substrate,
		operator_metrics: OperatorMetricsRegistry::new(),
		clock: engine.clock().clone(),
		health: health.clone(),
		flow_tracker: FlowPositionTracker::new(),
		flow,
		members: Vec::new(),
		source_objects: Arc::new(BTreeSet::new()),
		completeness_objects: None,
		cursor: CommitVersion(0),
		cursor_lsn: Lsn::new(0),
		pull_batch_bytes: ByteSize::from_mib(8),
		load_batch_bytes: ByteSize::from_mib(8),
		checkpoint_lag: 10_000,
		checkpoint_max_age: Duration::from_milliseconds(5_000).unwrap(),
		retry_limit: RETRY_LIMIT,
		retry_backoff: Duration::from_milliseconds(50).unwrap(),
		wake_coalesce: Duration::from_nanoseconds_const(FLOW_WAKE_COALESCE_NANOS),
		batch_size: 8,
	});

	(te, health, actor)
}

fn tick(harness: &mut TestHarness<FlowActor>) {
	harness.send(FlowActorMessage::Tick);
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the tick must be handled");
}

fn holds_old_versions_for_a_lookup_with(with: &str) -> bool {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	te.admin("CREATE NAMESPACE app");
	te.admin("CREATE TABLE app::l { id: int32, k: int32 }");
	te.admin("CREATE TABLE app::r { k: int32, v: int32 } WITH { partition: { by: { k } } }");
	te.admin(&format!("CREATE DEFERRED VIEW app::j {{ id: int32, v: Option(int32) }} AS {{ FROM app::l \
		 | left lookup {{ from app::r }} as r using (k, r.k) with {{ {with} }} | map {{ id: id, v: r_v }} }}"));
	let mut query = engine.begin_query(IdentityId::system()).expect("query");
	let flow = engine
		.catalog()
		.get_flow_dag(&mut Transaction::Query(&mut query), flow_named(&engine, "j"))
		.expect("load flow");
	drop(query);
	let committer = idle(&engine, "lookup-lease-committer");
	let actor = FlowActor::new(FlowActorParams {
		engine: engine.clone(),
		supervisor: idle(&engine, "lookup-lease-supervisor"),
		committer: committer.clone(),
		terminal_committer: committer,
		queue: CommitQueue::new(
			ByteSize::from_mib(8),
			false,
			CommitVersion(0),
			LOOKUP_TRACKER_ENTRIES_TESTING as usize,
			engine.clock().clone(),
		),
		loader: idle(&engine, "lookup-lease-loader"),
		scanner: idle(&engine, "lookup-lease-scanner"),
		control: PullLimit::new(),
		custom_operators: timer_operators(),
		substrate: FlowSubstrate::with_dictionary(
			engine.dictionary_allocators(),
			engine.operator_state(),
			WriteTracker::detached(),
		),
		operator_metrics: OperatorMetricsRegistry::new(),
		clock: engine.clock().clone(),
		health: FlowHealthRegistry::new(),
		flow_tracker: FlowPositionTracker::new(),
		flow,
		members: Vec::new(),
		source_objects: Arc::new(BTreeSet::new()),
		completeness_objects: None,
		cursor: engine.current_version().expect("current version"),
		cursor_lsn: Lsn::new(0),
		pull_batch_bytes: ByteSize::from_mib(8),
		load_batch_bytes: ByteSize::from_mib(8),
		checkpoint_lag: 10_000,
		checkpoint_max_age: Duration::from_milliseconds(5_000).unwrap(),
		retry_limit: RETRY_LIMIT,
		retry_backoff: Duration::from_milliseconds(50).unwrap(),
		wake_coalesce: Duration::from_nanoseconds_const(FLOW_WAKE_COALESCE_NANOS),
		batch_size: 8,
	});
	let harness = TestHarness::new(actor);
	assert!(!harness.state().poisoned, "precondition: registration must succeed");
	harness.state().lookup_lease.is_some()
}

#[test]
fn a_lookup_that_reads_at_its_own_position_holds_that_version_against_collection() {
	// Without the hold the version a lagging lookup reads at may be collected, and the read returns another row.
	assert!(holds_old_versions_for_a_lookup_with("emit: true"));
	assert!(holds_old_versions_for_a_lookup_with("emit: 1s"));
	assert!(holds_old_versions_for_a_lookup_with("emit: false"));
	assert!(
		!holds_old_versions_for_a_lookup_with("emit: false, exact: false"),
		"a lookup that reads the newest row must not keep old versions alive"
	);
}

#[test]
fn a_failed_tick_counts_a_retry_instead_of_being_logged_away() {
	let (_te, _health, actor) = ticking_actor();
	let mut harness = TestHarness::new(actor);
	assert!(!harness.state().poisoned, "precondition: registration must succeed");

	tick(&mut harness);

	assert_eq!(harness.state().retry_count, 1);
	assert!(!harness.state().poisoned, "one failure is under the limit");
}

#[test]
fn ticks_that_keep_failing_poison_the_flow_once_past_the_retry_limit() {
	let (_te, _health, actor) = ticking_actor();
	let mut harness = TestHarness::new(actor);
	assert!(!harness.state().poisoned, "precondition: registration must succeed");

	for attempt in 1..=RETRY_LIMIT {
		tick(&mut harness);
		assert_eq!(harness.state().retry_count, attempt);
		assert!(!harness.state().poisoned, "attempt {attempt} is still within the limit");
	}

	tick(&mut harness);

	assert!(harness.state().poisoned);
}

#[test]
fn a_unit_past_the_retry_limit_reports_every_member_and_the_reason_to_the_supervisor() {
	let (poisoned, reports) = mpsc::channel();
	let (te, actor) = unit_actor_with("boom", failing_unit_operators(), |engine| {
		engine.spawner()
			.spawn_ephemeral(
				"unit-poison-recorder",
				PoisonRecorder {
					poisoned,
				},
			)
			.actor_ref()
			.clone()
	});
	let mut harness = TestHarness::new(actor);
	assert!(!harness.state().poisoned, "precondition: registration must succeed");

	for _ in 0..=RETRY_LIMIT {
		tick(&mut harness);
	}
	assert!(harness.state().poisoned, "precondition: the unit must poison past the retry limit");

	let (flows, reason) =
		te.actor_system().await_message(&reports, "a poisoned unit must report to the supervisor");
	assert_eq!(
		flows,
		vec![FLOW, flow_named(te.inner(), "x")],
		"the head and every member must be reported in one message"
	);
	assert!(!reason.is_empty(), "the report must carry the poison reason");
	assert!(reports.try_recv().is_err(), "one poison must be reported once");
}

#[test]
fn a_unit_failing_after_a_member_drop_waits_for_the_stop_instead_of_poisoning() {
	let (poisoned, reports) = mpsc::channel();
	let (te, actor) = unit_actor_with("boom", failing_unit_operators(), |engine| {
		engine.spawner()
			.spawn_ephemeral(
				"unit-drop-poison-recorder",
				PoisonRecorder {
					poisoned,
				},
			)
			.actor_ref()
			.clone()
	});
	let mut harness = TestHarness::new(actor);
	assert!(!harness.state().poisoned, "precondition: registration must succeed");
	te.admin("DROP VIEW app::x");

	for _ in 0..=RETRY_LIMIT {
		tick(&mut harness);
	}
	assert!(!harness.state().poisoned, "a unit whose member is gone must not poison past the retry limit");
	assert!(
		te.actor_system().no_message(&reports),
		"a unit whose member is gone must report no poison to the supervisor"
	);

	let replied = Arc::new(AtomicBool::new(false));
	let flag = replied.clone();
	harness.send(FlowActorMessage::Stop {
		delete_checkpoint: false,
		reply: Box::new(move || flag.store(true, Ordering::SeqCst)),
	});
	assert_eq!(harness.process_one(), Some(Directive::Stop), "the supervisor's stop must still land");
	assert!(replied.load(Ordering::SeqCst), "the supervisor reforms the unit only after this reply");
}

#[test]
fn a_single_version_over_the_record_limit_after_a_member_drop_waits_for_the_stop_instead_of_poisoning() {
	let (poisoned, reports) = mpsc::channel();
	let (te, actor) = unit_actor_with("ring", unit_operators(Arc::new(AtomicUsize::new(0))), |engine| {
		engine.spawner()
			.spawn_ephemeral(
				"unit-span-poison-recorder",
				PoisonRecorder {
					poisoned,
				},
			)
			.actor_ref()
			.clone()
	});
	let mut harness = TestHarness::new(actor);
	assert!(!harness.state().poisoned, "precondition: registration must succeed");
	harness.state_mut().backfilling = false;
	harness.state_mut().committing = true;
	te.admin("DROP VIEW app::x");

	harness.send(FlowActorMessage::SliceCommitted {
		advance_to: CommitVersion(1),
		more: false,
		result: Err(TransactionError::CommitTooLarge {
			bytes: 70_000,
			limit: 65_536,
		}
		.into()),
		committed: None,
	});
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the refused commit must be handled");
	assert!(!harness.state().poisoned, "one version over the limit must not poison a unit whose member is gone");
	assert!(
		te.actor_system().no_message(&reports),
		"a unit whose member is gone must report no poison to the supervisor"
	);

	let replied = Arc::new(AtomicBool::new(false));
	let flag = replied.clone();
	harness.send(FlowActorMessage::Stop {
		delete_checkpoint: false,
		reply: Box::new(move || flag.store(true, Ordering::SeqCst)),
	});
	assert_eq!(harness.process_one(), Some(Directive::Stop), "the supervisor's stop must still land");
	assert!(replied.load(Ordering::SeqCst), "the supervisor reforms the unit only after this reply");
}

#[test]
fn an_idle_drain_does_not_clear_a_strike() {
	let (_te, _health, actor) = ticking_actor();
	let mut harness = TestHarness::new(actor);

	tick(&mut harness);
	assert_eq!(harness.state().retry_count, 1, "precondition: the failed tick must count a strike");

	harness.send(FlowActorMessage::Drain);
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the drain must be handled");

	assert_eq!(
		harness.state().retry_count,
		1,
		"an idle drain advanced no cursor and committed nothing, so it is no evidence the flow recovered"
	);
}

#[test]
fn a_failed_tick_commit_counts_a_retry_instead_of_being_cleared() {
	let (_te, _health, actor) = quiet_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().committing = true;

	harness.send(FlowActorMessage::TickCommitted {
		result: Err(internal_error!("commit rejected")),
	});
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the reply must be handled");

	assert!(!harness.state().committing, "the latch must clear, otherwise the flow never drains again");
	assert_eq!(
		harness.state().retry_count,
		1,
		"a discarded tick commit must count a strike, or repeated ones never rebuild and never poison"
	);
}

#[test]
fn a_tick_commit_that_lands_clears_the_strike() {
	let (_te, _health, actor) = quiet_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().committing = true;
	harness.state_mut().retry_count = RETRY_LIMIT;

	harness.send(FlowActorMessage::TickCommitted {
		result: Ok(()),
	});
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the reply must be handled");

	assert_eq!(harness.state().retry_count, 0, "a landed commit is progress");
	assert!(!harness.state().poisoned, "a flow that just committed must not be one strike from poison");
}

#[test]
fn a_flow_that_ticks_is_listed_before_its_first_tick() {
	// A tick wait takes its targets from this list, so a flow missing from it is never waited for.
	let (_te, _health, actor) = quiet_actor();
	let tracker = actor.flow_tracker.clone();
	let _harness = TestHarness::new(actor);

	assert_eq!(tracker.ticks(), vec![(FLOW, 0)], "a started flow must be listed with no completed tick");
}

#[test]
fn a_flow_that_never_ticks_is_not_listed() {
	// Its count never moves, so a listed one would make every tick wait time out.
	let (_te, _health, mut actor) = quiet_actor();
	actor.ticks_enabled = false;
	let tracker = actor.flow_tracker.clone();
	let _harness = TestHarness::new(actor);

	assert_eq!(tracker.ticks(), vec![], "a flow without ticking operators must stay off the list");
}

#[test]
fn a_flow_poisoned_at_start_is_not_listed_for_ticks() {
	// A poisoned flow never ticks, so a listed one would make every tick wait time out.
	let (_te, _health, actor) =
		actor_with(false, "no_such_operator", |engine| idle(engine, "tick-failures-committer"));
	let tracker = actor.flow_tracker.clone();
	let harness = TestHarness::new(actor);

	assert!(harness.state().poisoned, "precondition: an unknown operator must poison the flow at start");
	assert_eq!(tracker.ticks(), vec![], "a flow poisoned at start must stay off the list");
}

#[test]
fn a_flow_that_starts_again_keeps_its_completed_ticks() {
	// A wait compares against the count it saw, so a reset to zero would stall it.
	let (_te, _health, actor) = quiet_actor();
	let tracker = actor.flow_tracker.clone();
	tracker.record_tick(FLOW);
	let _harness = TestHarness::new(actor);

	assert_eq!(tracker.ticks(), vec![(FLOW, 1)], "a start must not reset the completed ticks");
}

#[test]
fn a_tick_commit_that_lands_counts_a_completed_tick() {
	let (_te, _health, actor) = quiet_actor();
	let tracker = actor.flow_tracker.clone();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().committing = true;

	harness.send(FlowActorMessage::TickCommitted {
		result: Ok(()),
	});
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the reply must be handled");

	assert_eq!(tracker.ticks(), vec![(FLOW, 1)], "a landed tick commit must count as one completed tick");
}

#[test]
fn a_checkpoint_request_saves_a_fresh_cursor_and_replies_once_it_lands() {
	let (_te, _health, actor) = quiet_actor();
	let now = actor.clock.now();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().backfilling = false;
	harness.state_mut().cursor = CommitVersion(7);
	harness.state_mut().durable_cursor = CommitVersion(3);
	harness.state_mut().last_checkpoint_at = now;
	let replied = Arc::new(AtomicBool::new(false));
	let flag = replied.clone();

	harness.send(FlowActorMessage::CheckpointNow {
		reply: Box::new(move || flag.store(true, Ordering::SeqCst)),
	});
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the request must be handled");
	assert!(harness.state().committing, "a cursor ahead of its checkpoint must save now, not after the age");
	assert!(
		!replied.load(Ordering::SeqCst),
		"the reply must wait for the commit, otherwise the join reads a stale checkpoint"
	);

	harness.send(FlowActorMessage::SliceCommitted {
		advance_to: CommitVersion(7),
		more: false,
		result: Ok(()),
		committed: Some(CommitVersion(8)),
	});
	harness.process_one();
	assert_eq!(harness.state().durable_cursor, CommitVersion(7), "the landed save must be the requested cursor");
	assert!(
		replied.load(Ordering::SeqCst),
		"a landed save must reply, otherwise the join waits for the stall tick"
	);
}

struct SliceRecorder {
	saved: mpsc::Sender<Vec<(FlowId, FlowCheckpoint)>>,
}

impl Actor for SliceRecorder {
	type State = ();
	type Message = CommitterMessage;

	fn init(&self, _ctx: &Context<Self::Message>) {}

	fn handle(&self, _state: &mut (), msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		if let CommitterMessage::Slice {
			slice,
			..
		} = msg
		{
			self.saved.send(slice.checkpoints).expect("the test still listens for saved positions");
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

fn slice_recorder(
	engine: &StandardEngine,
	saved: mpsc::Sender<Vec<(FlowId, FlowCheckpoint)>>,
) -> ActorRef<CommitterMessage> {
	engine.spawner()
		.spawn_ephemeral(
			"time-save-committer",
			SliceRecorder {
				saved,
			},
		)
		.actor_ref()
		.clone()
}

fn time_save(actor: FlowActor, cursor: u64) -> TestHarness<FlowActor> {
	let mut actor = actor;
	actor.checkpoint_max_age = Duration::from_milliseconds(0).unwrap();
	let mut harness = TestHarness::new(actor);
	assert!(!harness.state().poisoned, "precondition: the unit must register");
	harness.state_mut().backfilling = false;
	harness.state_mut().cursor = CommitVersion(cursor);
	harness.state_mut().cursor_lsn = Lsn::new(cursor);
	harness.state_mut().durable_cursor = CommitVersion(3);
	harness.send(FlowActorMessage::Drain);
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the drain must be handled");
	assert!(harness.state().committing, "precondition: a quiet drain past the age must save its cursor");
	harness
}

fn saved_at(version: u64) -> FlowCheckpoint {
	FlowCheckpoint {
		version: CommitVersion(version),
		lsn: Lsn::new(version),
		head: None,
	}
}

#[test]
fn a_time_save_of_a_quiet_unit_writes_its_member_at_the_head_position() {
	let (te, mut actor) = unit_actor(Arc::new(AtomicUsize::new(0)));
	let member = flow_named(te.inner(), "x");
	let (saved, received) = mpsc::channel();
	let recorder = slice_recorder(te.inner(), saved);
	actor.committer = recorder.clone();
	actor.terminal_committer = recorder;

	let _harness = time_save(actor, 7);

	let saved = te.actor_system().await_message(&received, "the time save must reach the committer");
	assert_eq!(
		saved,
		vec![
			(FLOW, saved_at(7)),
			(
				member,
				FlowCheckpoint {
					head: Some(FLOW),
					..saved_at(7)
				}
			)
		],
		"the time save must write the head and its member at the same position"
	);
}

#[test]
fn a_time_save_keeps_a_member_that_is_already_above_its_head() {
	let (te, mut actor) = unit_actor(Arc::new(AtomicUsize::new(0)));
	let member = flow_named(te.inner(), "x");
	te.inner().operator_state().checkpoint_set(member, saved_at(9)).expect("store the member position");
	let (saved, received) = mpsc::channel();
	let recorder = slice_recorder(te.inner(), saved);
	actor.committer = recorder.clone();
	actor.terminal_committer = recorder;

	let _harness = time_save(actor, 7);

	let saved = te.actor_system().await_message(&received, "the time save must reach the committer");
	assert_eq!(
		saved,
		vec![
			(FLOW, saved_at(7)),
			(
				member,
				FlowCheckpoint {
					head: Some(FLOW),
					..saved_at(9)
				}
			)
		],
		"a member above its head must keep its own position, never the head's lower one"
	);
}

#[test]
fn a_time_save_of_a_flow_without_members_writes_exactly_its_own_position() {
	let (saved, received) = mpsc::channel();
	let (te, _health, actor) = actor_with(false, "boom", move |engine| slice_recorder(engine, saved));

	let _harness = time_save(actor, 7);

	let saved = te.actor_system().await_message(&received, "the time save must reach the committer");
	assert_eq!(saved, vec![(FLOW, saved_at(7))], "a flow with no members must save one row, its own");
}

#[test]
fn a_timer_fired_on_a_tick_reaches_the_fused_member() {
	let rows = Arc::new(AtomicUsize::new(0));
	let (_te, actor) = unit_actor(rows.clone());
	let mut harness = TestHarness::new(actor);
	assert!(!harness.state().poisoned, "precondition: both members must register");

	tick(&mut harness);

	assert!(!harness.state().poisoned, "the unit tick must not fail");
	assert_eq!(rows.load(Ordering::SeqCst), 1, "the member must see exactly the one row the head's timer emitted");
}

#[test]
fn a_commit_conflict_from_a_concurrent_view_drop_neither_panics_nor_wedges_the_flow() {
	let (te, _health, actor) = quiet_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().backfilling = false;
	harness.state_mut().committing = true;
	te.admin("DROP VIEW app::v");

	harness.send(FlowActorMessage::SliceCommitted {
		advance_to: CommitVersion(7),
		more: false,
		result: Err(internal_error!("the drop won the conflict")),
		committed: None,
	});
	assert_eq!(harness.process_one(), Some(Directive::Continue), "a lost commit must not stop the actor alone");
	assert!(harness.state().poisoned, "a flow whose view is gone cannot rebuild, so it must stop working");
	assert!(!harness.state().committing, "a lost commit must release the stop it could be holding");

	let replied = Arc::new(AtomicBool::new(false));
	let flag = replied.clone();
	harness.send(FlowActorMessage::Stop {
		delete_checkpoint: false,
		reply: Box::new(move || flag.store(true, Ordering::SeqCst)),
	});
	assert_eq!(harness.process_one(), Some(Directive::Stop), "the supervisor's stop must still land");
	assert!(replied.load(Ordering::SeqCst), "the supervisor waits on this reply");
}

#[test]
fn a_unit_starting_after_a_member_drop_waits_for_the_stop_instead_of_reporting_poison() {
	// A drop that lands before the unit registers must not poison it, otherwise the healthy head never runs again.
	let (poisoned, reports) = mpsc::channel();
	let (te, mut actor) = unit_actor_with("boom", failing_unit_operators(), |engine| {
		engine.spawner()
			.spawn_ephemeral(
				"unit-start-poison-recorder",
				PoisonRecorder {
					poisoned,
				},
			)
			.actor_ref()
			.clone()
	});
	let w = view_named(te.inner(), "w");
	let mut member = FlowDag::builder(flow_named(te.inner(), "x"));
	member.add_node(FlowNode::new(
		MEMBER_SOURCE,
		OperatorDef::SourceView {
			view: w,
		},
	));
	member.add_node(FlowNode::new(
		MEMBER_SINK,
		OperatorDef::SinkTableView {
			view: view_named(te.inner(), "x"),
		},
	));
	member.add_edge(FlowEdge::new(3, member.id(), MEMBER_SOURCE, MEMBER_SINK)).expect("edge");
	actor.members = vec![(member.build(), w)];
	te.admin("DROP VIEW app::x");

	let mut harness = TestHarness::new(actor);
	assert!(
		te.actor_system().no_message(&reports),
		"a unit whose member is gone must report no poison to the supervisor"
	);
	harness.send(FlowActorMessage::Drain);
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the unit must stay idle until its stop");

	let replied = Arc::new(AtomicBool::new(false));
	let flag = replied.clone();
	harness.send(FlowActorMessage::Stop {
		delete_checkpoint: false,
		reply: Box::new(move || flag.store(true, Ordering::SeqCst)),
	});
	assert_eq!(harness.process_one(), Some(Directive::Stop), "the supervisor's stop must still land");
	assert!(replied.load(Ordering::SeqCst), "the supervisor reforms the unit only after this reply");
}

#[test]
fn a_flow_failing_after_its_own_drop_waits_for_the_stop_instead_of_poisoning() {
	// Without the wait a plain drop is reported as a poisoned flow, because its view can no longer be registered.
	let (te, actor, _w, _received) = expire_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().backfilling = false;
	harness.state_mut().committing = true;
	te.admin("DROP VIEW app::w");

	harness.send(FlowActorMessage::SliceCommitted {
		advance_to: CommitVersion(7),
		more: false,
		result: Err(internal_error!("the drop won the conflict")),
		committed: None,
	});
	assert_eq!(harness.process_one(), Some(Directive::Continue), "a lost commit must not stop the actor alone");
	assert!(!harness.state().poisoned, "a dropped flow must wait for its stop, not report itself failed");

	let replied = Arc::new(AtomicBool::new(false));
	let flag = replied.clone();
	harness.send(FlowActorMessage::Stop {
		delete_checkpoint: true,
		reply: Box::new(move || flag.store(true, Ordering::SeqCst)),
	});
	assert_eq!(harness.process_one(), Some(Directive::Stop), "the supervisor's stop must still land");
	assert!(replied.load(Ordering::SeqCst), "the supervisor waits on this reply");
}

#[test]
fn a_stop_during_a_commit_waits_for_the_commit_to_land() {
	let (_te, _health, actor) = quiet_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().committing = true;
	let replied = Arc::new(AtomicBool::new(false));
	let flag = replied.clone();

	harness.send(FlowActorMessage::Stop {
		delete_checkpoint: false,
		reply: Box::new(move || flag.store(true, Ordering::SeqCst)),
	});
	assert_eq!(harness.process_one(), Some(Directive::Continue), "a stop mid-commit must be held");
	assert!(!replied.load(Ordering::SeqCst), "the reply must not fire before the in-flight commit lands");

	harness.send(FlowActorMessage::TickCommitted {
		result: Ok(()),
	});
	assert_eq!(harness.process_one(), Some(Directive::Stop), "the held stop must run once the commit lands");
	assert!(replied.load(Ordering::SeqCst), "the supervisor waits on this reply and never respawns without it");
}

fn closed_committer(engine: &StandardEngine) -> ActorRef<CommitterMessage> {
	let scope = engine.spawner().scope();
	let handle = scope.spawn_ephemeral(
		"tick-closed-committer",
		Idle::<CommitterMessage> {
			_marker: PhantomData,
		},
	);
	let committer = handle.actor_ref().clone();
	scope.shutdown();
	handle.join().expect("the closed committer must stop");
	committer
}

#[test]
fn a_closed_committer_in_shutdown_stops_the_flow_without_poison() {
	let (_te, _health, actor) = actor_with(true, "silent", closed_committer);
	let mut harness = TestHarness::new(actor);
	assert!(!harness.state().poisoned, "precondition: registration must succeed");
	harness.cancel();

	tick(&mut harness);

	assert!(!harness.state().poisoned, "a shutdown must leave the flow active for the next boot");
	assert!(!harness.state().committing, "the dropped tick commit must not leave the flow waiting on it");
}

#[test]
fn a_closed_committer_outside_shutdown_panics_naming_the_worker() {
	let (_te, _health, actor) = actor_with(true, "silent", closed_committer);
	let mut harness = TestHarness::new(actor);
	assert!(!harness.state().poisoned, "precondition: registration must succeed");

	let outcome = catch_unwind(AssertUnwindSafe(|| tick(&mut harness)));

	let payload = outcome.expect_err("a closed committer outside shutdown must panic");
	let message = payload
		.downcast_ref::<String>()
		.cloned()
		.or_else(|| payload.downcast_ref::<&str>().map(|text| text.to_string()))
		.unwrap_or_default();
	assert!(message.contains("committer stopped outside shutdown"), "the panic must name the worker: {message}");
}

#[test]
fn a_tick_that_completes_clears_the_strike() {
	let (_te, _health, actor) = quiet_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().retry_count = RETRY_LIMIT;

	tick(&mut harness);

	assert_eq!(harness.state().retry_count, 0, "a tick that dispatched its timers is evidence of recovery");
	assert!(!harness.state().poisoned, "a recovered flow must not be one strike from poison");
}

#[test]
fn a_clean_tick_never_buys_a_flow_with_failing_slice_commits_more_retries() {
	let (_te, _health, actor) = quiet_actor();
	let mut harness = TestHarness::new(actor);
	let fail_slice_commit = |harness: &mut TestHarness<FlowActor>| {
		harness.state_mut().committing = true;
		harness.send(FlowActorMessage::SliceCommitted {
			advance_to: CommitVersion(7),
			more: false,
			result: Err(internal_error!("commit rejected")),
			committed: None,
		});
		assert_eq!(harness.process_one(), Some(Directive::Continue), "the reply must be handled");
	};

	for attempt in 1..=RETRY_LIMIT {
		fail_slice_commit(&mut harness);
		assert_eq!(harness.state().step_retry_count, attempt, "precondition: each failed commit is a strike");
	}
	assert!(!harness.state().poisoned, "precondition: the flow is at the limit, not past it");

	tick(&mut harness);
	fail_slice_commit(&mut harness);

	assert!(
		harness.state().poisoned,
		"the slice commit failed {} times in a row with only a clean tick between, so the flow must be \
		 poisoned; it holds {} strikes and will retry forever while ticks keep landing",
		RETRY_LIMIT + 1,
		harness.state().step_retry_count
	);
}

#[test]
fn a_landed_slice_commit_never_buys_a_flow_with_failing_ticks_more_retries() {
	let (_te, _health, actor) = ticking_actor();
	let mut harness = TestHarness::new(actor);

	for attempt in 1..=RETRY_LIMIT {
		tick(&mut harness);
		assert_eq!(harness.state().retry_count, attempt, "precondition: each failed tick is a strike");
	}
	assert!(!harness.state().poisoned, "precondition: the flow is at the limit, not past it");

	harness.state_mut().committing = true;
	harness.send(FlowActorMessage::SliceCommitted {
		advance_to: CommitVersion(7),
		more: false,
		result: Ok(()),
		committed: Some(CommitVersion(8)),
	});
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the reply must be handled");
	tick(&mut harness);

	assert!(
		harness.state().poisoned,
		"the tick failed {} times in a row with only a landed slice commit between, so the flow must be \
		 poisoned; it holds {} strikes and will retry forever while commits keep landing",
		RETRY_LIMIT + 1,
		harness.state().retry_count
	);
}

#[test]
fn a_clean_tick_clears_tick_strikes_and_leaves_step_strikes_alone() {
	let (_te, _health, actor) = quiet_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().retry_count = RETRY_LIMIT;
	harness.state_mut().step_retry_count = RETRY_LIMIT - 1;

	tick(&mut harness);

	assert_eq!(harness.state().retry_count, 0, "a clean tick is evidence the tick path recovered");
	assert_eq!(
		harness.state().step_retry_count,
		RETRY_LIMIT - 1,
		"a clean tick ran no step and landed no slice commit, so it is no evidence for the step path"
	);
}

#[test]
fn a_tick_commit_is_stamped_one_past_the_cursor_it_ticked_from() {
	let (sent, sources) = mpsc::channel();
	let (te, _health, actor) = actor_with(true, "silent", |engine| recorder(engine, sent));
	let mut harness = TestHarness::new(actor);
	assert!(!harness.state().poisoned, "precondition: registration must succeed");
	harness.state_mut().cursor = CommitVersion(7);

	tick(&mut harness);

	assert_eq!(
		harness.state().retry_count,
		0,
		"precondition: the timer must fire cleanly, otherwise no tick commit is sent"
	);
	assert_eq!(
		te.actor_system().await_message(&sources, "a fired timer must send a tick commit"),
		SourceVersion(8),
		"a reader level with this flow skips view rows at or below cursor 7, so a tick stamped at the cursor \
		 is never read"
	);
}

#[test]
fn a_tick_that_dispatches_a_commit_drops_the_cached_hold_check() {
	let (sent, sources) = mpsc::channel();
	let (te, _health, actor) = actor_with(true, "silent", |engine| recorder(engine, sent));
	let mut harness = TestHarness::new(actor);
	assert!(!harness.state().poisoned, "precondition: registration must succeed");
	harness.state_mut().hold_cache = Some(HoldCache {
		published_watermarks: Vec::new(),
		holds: OutputWatermarkHolds::new(),
	});

	tick(&mut harness);

	te.actor_system().await_message(&sources, "precondition: a fired timer must send a tick commit");
	assert!(harness.state().hold_cache.is_none(), "a tick commit left a stale hold check cached");
}

#[test]
fn a_tick_while_a_commit_is_in_flight_computes_nothing() {
	let (_te, _health, actor) = ticking_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().committing = true;

	tick(&mut harness);

	assert_eq!(
		harness.state().retry_count,
		0,
		"the latch must keep the tick from computing; a strike proves a compute ran beside an \
		 in-flight commit"
	);

	harness.state_mut().committing = false;
	tick(&mut harness);

	assert_eq!(
		harness.state().retry_count,
		1,
		"the same tick must compute once the latch clears, or the assertion above passed only \
		 because there was nothing to compute"
	);
}

#[test]
fn a_wake_while_a_commit_is_in_flight_defers_the_drain_instead_of_starting_one() {
	let (_te, _health, actor) = quiet_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().committing = true;

	harness.send(FlowActorMessage::Wake);
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the wake must be handled");

	assert!(
		harness.state().drain_after_commit,
		"a wake during a commit must be deferred, not dropped, or the flow stalls until the next \
		 timer"
	);

	harness.state_mut().committing = false;
	harness.state_mut().drain_after_commit = false;
	harness.send(FlowActorMessage::Wake);
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the wake must be handled");

	assert!(
		!harness.state().drain_after_commit,
		"an unfenced wake drains at once and has nothing to defer, or the assertion above says \
		 nothing about the latch"
	);
}

struct WakeRecorder {
	received: mpsc::Sender<&'static str>,
}

impl Actor for WakeRecorder {
	type State = ();
	type Message = FlowActorMessage;

	fn init(&self, _ctx: &Context<Self::Message>) {}

	fn handle(&self, _state: &mut (), msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		let kind = match msg {
			FlowActorMessage::Wake => "wake",
			FlowActorMessage::Sample => "sample",
			FlowActorMessage::Tick => "tick",
			_ => "other",
		};
		self.received.send(kind).expect("the test still listens for flow messages");
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

fn wake_recorder(engine: &StandardEngine, received: mpsc::Sender<&'static str>) -> ActorRef<FlowActorMessage> {
	engine.spawner()
		.spawn_ephemeral(
			"wake-recorder",
			WakeRecorder {
				received,
			},
		)
		.actor_ref()
		.clone()
}

#[test]
fn unregistering_a_flow_drops_every_view_it_wrote_and_no_other() {
	let (te, _health, _actor) = quiet_actor();
	let (sender, _received) = mpsc::channel();
	let first = wake_recorder(te.inner(), sender.clone());
	let second = wake_recorder(te.inner(), sender);
	let (a, b) = (FlowId(1), FlowId(2));
	te.inner().flow_writers().register(ViewId(1), a, first.clone());
	te.inner().flow_writers().register(ViewId(2), a, first);
	te.inner().flow_writers().register(ViewId(3), b, second);

	let reader = te.inner().clone();
	for view in [ViewId(1), ViewId(2), ViewId(3)] {
		assert!(reader.flow_writers().find(view).is_some(), "view {view:?} must be found once registered");
	}

	te.inner().flow_writers().unregister_flow(a);

	assert!(reader.flow_writers().find(ViewId(1)).is_none(), "an unregistered flow must leave view 1");
	assert!(reader.flow_writers().find(ViewId(2)).is_none(), "an unregistered flow must leave view 2");
	assert!(reader.flow_writers().find(ViewId(3)).is_some(), "another flow's view must stay registered");
}

fn next_message(te: &TestEngine, received: &mpsc::Receiver<&'static str>) -> &'static str {
	te.actor_system().await_message(received, "the recorder must receive the next message")
}

#[test]
fn wakes_sent_before_the_flow_drains_merge_into_one_message() {
	let (te, _health, actor) = quiet_actor();
	let (sender, received) = mpsc::channel();
	let recorder = wake_recorder(te.inner(), sender);
	let clock = Clock::Mock(MockClock::from_millis(0));
	let waker = FlowWaker::new(recorder.clone(), actor.wake_pending(), clock.clone());

	waker.wake();
	waker.wake();
	assert!(recorder.send(FlowActorMessage::Sample).is_ok(), "send marker");
	assert_eq!(next_message(&te, &received), "wake", "the first wake must be delivered");
	assert_eq!(
		next_message(&te, &received),
		"sample",
		"a second wake before the drain must be merged into the first"
	);

	let mut harness = TestHarness::new(actor);
	harness.send(FlowActorMessage::Drain);
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the drain must be handled");

	clock.as_mock().expect("the harness drives a mock clock").advance_millis(21);
	waker.wake();
	assert!(recorder.send(FlowActorMessage::Tick).is_ok(), "send marker");
	assert_eq!(
		next_message(&te, &received),
		"wake",
		"a wake after the drain started must be delivered, or the flow misses data that landed after it read"
	);
	assert_eq!(next_message(&te, &received), "tick", "exactly one wake must follow the drain");
}

#[test]
fn a_wake_merged_while_a_commit_is_in_flight_drains_after_the_commit() {
	let (_te, _health, actor) = quiet_actor();
	let pending = actor.wake_pending();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().committing = true;

	harness.send(FlowActorMessage::Drain);
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the drain must be handled");
	assert!(
		!harness.state().drain_after_commit,
		"a busy drain with no pending wake has nothing to defer, or the assertion below says nothing"
	);

	pending.store(true, Ordering::SeqCst);
	harness.send(FlowActorMessage::Drain);
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the drain must be handled");
	assert!(
		harness.state().drain_after_commit,
		"a pending wake consumed during a commit must drain after it, or the flow stalls until the next wake"
	);
	assert!(
		!pending.load(Ordering::SeqCst),
		"the drain must clear the pending wake, or every later wake is merged away and the flow never wakes"
	);
}

#[test]
fn a_tick_with_nothing_due_dispatches_no_commit() {
	let (_te, _health, actor) = actor_with(false, "silent", |engine| idle(engine, "idle-tick-committer"));
	let mut harness = TestHarness::new(actor);
	assert!(!harness.state().poisoned, "precondition: registration must succeed");

	tick(&mut harness);

	assert_eq!(harness.state().retry_count, 0, "precondition: the tick must compute cleanly");
	assert!(!harness.state().committing, "a tick that fired nothing and wrote nothing dispatched a commit");
}

#[test]
fn a_handed_batch_goes_out_as_one_remove_only_commit() {
	let (te, actor, sink, ticks) = expire_actor();
	let mut harness = TestHarness::new(actor);
	let keys = vec![RowKey::encoded(sink, RowNumber(1)), RowKey::encoded(sink, RowNumber(2))];

	hand_off(&mut harness, keys.clone());

	let pending = next_expire_commit(&te, &ticks);
	assert!(no_expire_commit(&te, &ticks), "one hand-off must go out as exactly one commit");
	assert_eq!(pending.len(), 2, "the commit must hold only the handed keys");
	for key in &keys {
		assert!(announced_remove(&pending, key), "each handed key must be an announced remove");
	}
	assert!(harness.state().committing, "the expire commit must hold the one-commit latch");
	assert!(harness.state().expired.is_none(), "a dispatched set must leave the parked slot");
}

#[test]
fn a_batch_handed_during_a_commit_waits_and_goes_out_when_it_lands() {
	let (te, actor, sink, ticks) = expire_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().committing = true;
	let shared = RowKey::encoded(sink, RowNumber(1));

	hand_off(&mut harness, vec![shared.clone()]);
	hand_off(&mut harness, vec![shared.clone(), RowKey::encoded(sink, RowNumber(2))]);
	assert!(no_expire_commit(&te, &ticks), "a hand-off during a commit must wait for it to land");

	harness.send(FlowActorMessage::TickCommitted {
		result: Ok(()),
	});
	harness.process_one();

	let pending = next_expire_commit(&te, &ticks);
	assert!(no_expire_commit(&te, &ticks), "the parked set must go out as one commit");
	assert_eq!(pending.len(), 2, "a key handed twice must land once");
	assert!(announced_remove(&pending, &shared), "the shared key must be removed");
}

#[test]
fn a_batch_handed_during_a_slice_commit_goes_out_when_it_lands() {
	let (te, actor, sink, ticks) = expire_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().committing = true;

	hand_off(&mut harness, vec![RowKey::encoded(sink, RowNumber(1))]);
	assert!(no_expire_commit(&te, &ticks), "a hand-off during a commit must wait for it to land");

	harness.send(FlowActorMessage::SliceCommitted {
		advance_to: CommitVersion(0),
		more: false,
		result: Ok(()),
		committed: None,
	});
	harness.process_one();

	next_expire_commit(&te, &ticks);
	assert!(no_expire_commit(&te, &ticks), "the parked set must go out as one commit");
}

#[test]
fn a_batch_parked_during_an_expire_commit_goes_out_when_it_lands() {
	let (te, actor, sink, ticks) = expire_actor();
	let mut harness = TestHarness::new(actor);
	let (first, second) = (RowKey::encoded(sink, RowNumber(1)), RowKey::encoded(sink, RowNumber(2)));

	hand_off(&mut harness, vec![first.clone()]);
	next_expire_commit(&te, &ticks);
	hand_off(&mut harness, vec![second.clone()]);
	assert!(no_expire_commit(&te, &ticks), "a hand-off during an expire commit must wait for it");

	harness.send(FlowActorMessage::ExpireCommitted {
		result: Ok(()),
	});
	harness.process_one();

	let pending = next_expire_commit(&te, &ticks);
	assert!(no_expire_commit(&te, &ticks), "two hand-offs make exactly two commits");
	assert_eq!(pending.len(), 1, "the second commit must hold only the second batch");
	assert!(announced_remove(&pending, &second), "the second commit must remove the second key");
	assert!(!announced_remove(&pending, &first), "the first batch must not be committed twice");
}

#[test]
fn a_poisoned_flow_drops_a_handed_batch() {
	let (te, actor, sink, ticks) = expire_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().poisoned = true;

	hand_off(&mut harness, vec![RowKey::encoded(sink, RowNumber(1))]);

	assert!(no_expire_commit(&te, &ticks), "a poisoned flow must not commit a hand-off");
	assert!(harness.state().expired.is_none(), "a poisoned flow must not park a hand-off");
}

#[test]
fn a_flow_that_turns_poisoned_drops_its_parked_batch() {
	let (te, actor, sink, ticks) = expire_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().backfilling = true;
	hand_off(&mut harness, vec![RowKey::encoded(sink, RowNumber(1))]);
	assert!(harness.state().expired.is_some(), "precondition: the hand-off must park during backfill");
	harness.state_mut().step_retry_count = RETRY_LIMIT;

	harness.send(FlowActorMessage::Loaded {
		outcome: Err(internal_error!("load failed")),
	});
	harness.process_one();

	assert!(harness.state().poisoned, "precondition: the failed load must poison past the retry limit");
	assert!(harness.state().expired.is_none(), "the poison must drop the parked set");
	assert!(no_expire_commit(&te, &ticks), "a poisoned flow must not commit its parked set");
}

#[test]
fn a_batch_handed_during_backfill_waits_and_goes_out_when_the_backfill_commit_lands() {
	let (te, actor, sink, ticks) = expire_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().backfilling = true;
	harness.state_mut().committing = false;
	let key = RowKey::encoded(sink, RowNumber(1));

	hand_off(&mut harness, vec![key.clone()]);
	assert!(no_expire_commit(&te, &ticks), "a hand-off during backfill must wait for its end");
	assert!(harness.state().expired.is_some(), "a hand-off during backfill must stay parked");

	let mut progress = BackfillProgress::new(Vec::new(), 1);
	progress.inflight = Some(Piece {
		consumed: Vec::new(),
		removed: false,
		cleared: true,
		last: true,
	});
	harness.state_mut().backfill_progress = Some(progress);
	harness.state_mut().committing = true;
	harness.send(FlowActorMessage::SliceCommitted {
		advance_to: CommitVersion(0),
		more: false,
		result: Ok(()),
		committed: None,
	});
	harness.process_one();

	let pending = next_expire_commit(&te, &ticks);
	assert!(no_expire_commit(&te, &ticks), "the parked set must go out as one commit");
	assert!(announced_remove(&pending, &key), "the parked key must be committed once the backfill ends");
}

#[test]
fn a_failed_backfill_commit_keeps_the_batch_parked() {
	let (te, actor, sink, ticks) = expire_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().backfilling = true;
	harness.state_mut().committing = false;
	hand_off(&mut harness, vec![RowKey::encoded(sink, RowNumber(1))]);

	harness.state_mut().committing = true;
	harness.send(FlowActorMessage::SliceCommitted {
		advance_to: CommitVersion(0),
		more: false,
		result: Err(internal_error!("commit rejected")),
		committed: None,
	});
	harness.process_one();

	assert!(no_expire_commit(&te, &ticks), "a failed backfill commit must not release the parked set");
	assert!(harness.state().expired.is_some(), "the set must stay parked after a failed backfill commit");
	assert!(harness.state().backfilling, "precondition: a failed backfill commit must keep the backfill");
}

#[test]
fn a_stopping_flow_drops_a_parked_batch_and_refuses_new_ones() {
	let (te, actor, sink, ticks) = expire_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().committing = true;
	hand_off(&mut harness, vec![RowKey::encoded(sink, RowNumber(1))]);
	let replied = Arc::new(AtomicBool::new(false));
	let flag = replied.clone();

	harness.send(FlowActorMessage::Stop {
		delete_checkpoint: false,
		reply: Box::new(move || flag.store(true, Ordering::SeqCst)),
	});
	harness.process_one();
	assert!(harness.state().expired.is_none(), "the stop must drop the parked set");

	hand_off(&mut harness, vec![RowKey::encoded(sink, RowNumber(2))]);
	assert!(harness.state().expired.is_none(), "a stopping flow must refuse a new hand-off");

	harness.send(FlowActorMessage::TickCommitted {
		result: Ok(()),
	});
	assert_eq!(harness.process_one(), Some(Directive::Stop), "the held stop must run once the commit lands");
	assert!(no_expire_commit(&te, &ticks), "a stopping flow must commit no hand-off");
	assert!(replied.load(Ordering::SeqCst), "the stop reply must run");
}

#[test]
fn a_batch_handed_during_a_load_goes_out_at_once() {
	let (te, actor, sink, ticks) = expire_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().awaiting_load = true;

	hand_off(&mut harness, vec![RowKey::encoded(sink, RowNumber(1))]);

	next_expire_commit(&te, &ticks);
	assert!(no_expire_commit(&te, &ticks), "one hand-off must go out as exactly one commit");
}

#[test]
fn a_failed_expire_commit_counts_a_retry() {
	let (te, actor, sink, ticks) = expire_actor();
	let mut harness = TestHarness::new(actor);
	hand_off(&mut harness, vec![RowKey::encoded(sink, RowNumber(1))]);
	next_expire_commit(&te, &ticks);

	harness.send(FlowActorMessage::ExpireCommitted {
		result: Err(internal_error!("commit rejected")),
	});
	harness.process_one();

	assert_eq!(harness.state().step_retry_count, 1, "a failed expire commit must count a strike");
	assert!(!harness.state().committing, "the latch must clear, otherwise the flow never drains again");
}

#[test]
fn a_landed_expire_commit_drains_again_and_is_not_a_tick() {
	let (te, actor, sink, ticks) = expire_actor();
	let mut harness = TestHarness::new(actor);
	harness.state_mut().retry_count = 1;
	let backlog = harness.state().backlog;
	let cursor = harness.state().cursor;
	hand_off(&mut harness, vec![RowKey::encoded(sink, RowNumber(1))]);
	next_expire_commit(&te, &ticks);
	assert!(harness.state().drain_after_commit, "precondition: the expire commit must ask for a drain");

	harness.send(FlowActorMessage::ExpireCommitted {
		result: Ok(()),
	});
	harness.process_one();

	assert!(!harness.state().drain_after_commit, "a landed expire commit must queue the drain it held");
	assert!(!harness.state().committing, "a landed expire commit must clear the latch");
	assert_eq!(harness.state().backlog, backlog, "an expire commit must not touch the backlog");
	assert_eq!(harness.state().cursor, cursor, "an expire commit must not move the cursor");
	assert_eq!(harness.state().retry_count, 1, "a landed expire commit must not reset the strike");
}

#[cfg(reifydb_assertions)]
#[test]
#[should_panic(expected = "an expire hand-off carried a key this flow does not own")]
fn a_handed_key_of_another_flow_trips_the_ownership_assertion() {
	let (te, actor, _sink, _ticks) = expire_actor();
	let mut harness = TestHarness::new(actor);

	hand_off(&mut harness, vec![RowKey::encoded(source_view(te.inner()), RowNumber(1))]);
}

#[derive(Clone, Default)]
struct ClosedSpans {
	closed: Arc<StdMutex<Vec<(&'static str, Option<String>)>>>,
}

impl ClosedSpans {
	fn waits(&self) -> Vec<(&'static str, Option<String>)> {
		self.closed
			.lock()
			.unwrap()
			.iter()
			.filter(|(name, _)| name.starts_with("flow::actor::wait::"))
			.cloned()
			.collect()
	}
}

struct KindField(Option<String>);

impl Visit for KindField {
	fn record_str(&mut self, field: &Field, value: &str) {
		if field.name() == "kind" {
			self.0 = Some(value.to_string());
		}
	}

	fn record_debug(&mut self, _field: &Field, _value: &dyn Debug) {}
}

impl<S> Layer<S> for ClosedSpans
where
	S: Subscriber + for<'a> LookupSpan<'a>,
{
	fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: LayerContext<'_, S>) {
		let mut kind = KindField(None);
		attrs.record(&mut kind);
		ctx.span(id).expect("a new span must be in the registry").extensions_mut().insert(kind);
	}

	fn on_close(&self, id: Id, ctx: LayerContext<'_, S>) {
		let span = ctx.span(&id).expect("a closing span must be in the registry");
		let kind = span.extensions().get::<KindField>().and_then(|kind| kind.0.clone());
		self.closed.lock().unwrap().push((span.name(), kind));
	}
}

fn recording<R>(run: impl FnOnce(&ClosedSpans) -> R) -> R {
	let spans = ClosedSpans::default();
	with_default(Registry::default().with(spans.clone()), || run(&spans))
}

fn wait(name: &'static str, kind: Option<&str>) -> (&'static str, Option<String>) {
	(name, kind.map(str::to_string))
}

#[test]
fn an_expire_commit_in_flight_is_one_commit_wait_that_closes_when_it_lands() {
	recording(|spans| {
		let (te, actor, sink, ticks) = expire_actor();
		let mut harness = TestHarness::new(actor);

		hand_off(&mut harness, vec![RowKey::encoded(sink, RowNumber(1))]);
		next_expire_commit(&te, &ticks);
		assert!(spans.waits().is_empty(), "a commit still in flight must not be reported as finished");
		assert_eq!(
			harness.state().waits.commit.as_ref().map(|(kind, _)| *kind),
			Some(CommitWait::Expire),
			"the open wait must name the expire commit it is waiting on"
		);

		harness.send(FlowActorMessage::ExpireCommitted {
			result: Ok(()),
		});
		harness.process_one();

		assert_eq!(spans.waits(), vec![wait("flow::actor::wait::commit", Some("expire"))]);
		assert!(harness.state().waits.commit.is_none(), "a landed commit must leave no wait open");
	});
}

#[test]
fn a_tick_commit_in_flight_is_a_commit_wait_of_kind_tick() {
	recording(|spans| {
		let (_te, actor) = unit_actor(Arc::new(AtomicUsize::new(0)));
		let mut harness = TestHarness::new(actor);

		tick(&mut harness);
		assert!(harness.state().committing, "precondition: the fired timer must send a tick commit");
		assert_eq!(harness.state().waits.commit.as_ref().map(|(kind, _)| *kind), Some(CommitWait::Tick));
		assert!(spans.waits().is_empty(), "a tick commit still in flight must not be reported as finished");

		harness.send(FlowActorMessage::TickCommitted {
			result: Ok(()),
		});
		harness.process_one();

		assert_eq!(spans.waits(), vec![wait("flow::actor::wait::commit", Some("tick"))]);
	});
}

#[test]
fn a_failed_commit_closes_its_wait() {
	recording(|spans| {
		let (te, actor, sink, ticks) = expire_actor();
		let mut harness = TestHarness::new(actor);
		hand_off(&mut harness, vec![RowKey::encoded(sink, RowNumber(1))]);
		next_expire_commit(&te, &ticks);

		harness.send(FlowActorMessage::ExpireCommitted {
			result: Err(internal_error!("commit rejected")),
		});
		harness.process_one();

		assert_eq!(spans.waits(), vec![wait("flow::actor::wait::commit", Some("expire"))]);
		assert!(harness.state().waits.commit.is_none());
	});
}

#[test]
fn a_load_that_returns_closes_the_load_wait() {
	recording(|spans| {
		let (_te, _health, actor) = quiet_actor();
		let mut harness = TestHarness::new(actor);
		harness.state_mut().committing = true;
		harness.state_mut().awaiting_load = true;
		harness.state_mut().waits.begin_load();

		harness.send(FlowActorMessage::Loaded {
			outcome: Err(internal_error!("load failed")),
		});
		harness.process_one();

		assert_eq!(spans.waits(), vec![wait("flow::actor::wait::load", None)]);
		assert!(harness.state().waits.load.is_none());
	});
}

#[test]
fn a_poisoned_flow_leaves_no_wait_open() {
	recording(|spans| {
		let (_te, _health, actor) = ticking_actor();
		let mut harness = TestHarness::new(actor);
		harness.state_mut().waits.begin_upstream();
		harness.state_mut().waits.begin_bound();
		harness.state_mut().waits.begin_load();

		for _ in 0..=RETRY_LIMIT {
			tick(&mut harness);
		}
		assert!(harness.state().poisoned, "precondition: the flow must poison past the retry limit");

		let waits = &harness.state().waits;
		assert!(waits.upstream.is_none() && waits.bound.is_none() && waits.load.is_none());
		let mut closed = spans.waits();
		closed.sort();
		assert_eq!(
			closed,
			vec![
				wait("flow::actor::wait::bound", None),
				wait("flow::actor::wait::load", None),
				wait("flow::actor::wait::upstream", None),
			]
		);
	});
}

#[test]
fn a_stopped_flow_leaves_no_wait_open() {
	recording(|spans| {
		let (_te, _health, actor) = quiet_actor();
		let mut harness = TestHarness::new(actor);
		harness.state_mut().waits.begin_upstream();

		harness.send(FlowActorMessage::Stop {
			delete_checkpoint: false,
			reply: Box::new(|| {}),
		});
		assert_eq!(harness.process_one(), Some(Directive::Stop), "precondition: the stop must land");

		assert!(harness.state().waits.upstream.is_none());
		assert_eq!(spans.waits(), vec![wait("flow::actor::wait::upstream", None)]);
	});
}

#[test]
fn a_wait_seen_on_several_drains_is_one_span_from_the_first_sighting() {
	recording(|spans| {
		let mut waits = WaitSpans::default();
		waits.begin_upstream();
		waits.begin_upstream();
		waits.begin_bound();
		waits.begin_bound();
		assert!(spans.waits().is_empty(), "an open wait must not be reported before it ends");

		waits.end_upstream();
		waits.end_upstream();
		waits.end_bound();

		assert_eq!(
			spans.waits(),
			vec![wait("flow::actor::wait::upstream", None), wait("flow::actor::wait::bound", None)]
		);
	});
}

#[test]
fn a_handled_message_is_one_handle_span_named_after_its_kind() {
	recording(|spans| {
		let (te, actor, sink, ticks) = expire_actor();
		let mut harness = TestHarness::new(actor);

		hand_off(&mut harness, vec![RowKey::encoded(sink, RowNumber(1))]);
		next_expire_commit(&te, &ticks);

		let closed = spans.closed.lock().unwrap().clone();
		let handled: Vec<_> = closed.iter().filter(|(name, _)| *name == "flow::actor::handle").collect();
		assert_eq!(handled, vec![&("flow::actor::handle", Some("remove_expired".to_string()))]);
		assert!(
			closed.iter().any(|(name, _)| *name == "flow::actor::on_remove_expired"),
			"the hand-off must report its own span or its cost hides inside the handle span"
		);
	});
}

#[test]
fn a_completion_wait_is_one_span_until_the_upstream_is_readable() {
	recording(|spans| {
		let mut waits = WaitSpans::default();
		waits.begin_completion();
		waits.begin_completion();
		assert!(spans.waits().is_empty(), "an open wait must not be reported before it ends");

		waits.end_completion();
		waits.end_completion();
		assert_eq!(spans.waits(), vec![wait("flow::actor::wait::completion", None)]);

		waits.begin_completion();
		waits.clear();
		assert_eq!(spans.waits().len(), 2, "a cleared holder must close the wait or it is never reported");
	});
}

#[test]
fn each_commit_kind_labels_its_own_wait() {
	recording(|spans| {
		let mut waits = WaitSpans::default();
		for kind in [CommitWait::Slice, CommitWait::Tick, CommitWait::Expire] {
			waits.begin_commit(kind);
			waits.end_commit();
		}

		assert_eq!(
			spans.waits(),
			vec![
				wait("flow::actor::wait::commit", Some("slice")),
				wait("flow::actor::wait::commit", Some("tick")),
				wait("flow::actor::wait::commit", Some("expire")),
			]
		);
	});
}

#[test]
fn a_handed_row_of_an_owned_queue_passes_the_ownership_assertion() {
	let (te, actor, _sink, ticks) = expire_actor();
	let actor = actor.with_owned_queues(Arc::new(BTreeSet::from([QueueId(1)])));
	let mut harness = TestHarness::new(actor);
	let key = RowKey::encoded(QueueId(1), RowNumber(1));

	harness.send(FlowActorMessage::RemoveExpired {
		keys: vec![key.clone()],
		visibility: RemoveVisibility::Announced,
	});
	assert_eq!(harness.process_one(), Some(Directive::Continue));

	let pending = te.actor_system().await_message(&ticks, "the expire commit must go out");
	assert_eq!(pending.len(), 1);
	assert!(matches!(
		pending.write_at(&key),
		Some(PendingWrite::Remove {
			announce: RemoveVisibility::Announced
		})
	));
}

#[cfg(reifydb_assertions)]
#[test]
#[should_panic(expected = "an expire hand-off carried a key this flow does not own")]
fn a_handed_row_of_a_queue_the_flow_does_not_own_trips_the_ownership_assertion() {
	let (_te, actor, _sink, _ticks) = expire_actor();
	let actor = actor.with_owned_queues(Arc::new(BTreeSet::from([QueueId(1)])));
	let mut harness = TestHarness::new(actor);

	harness.send(FlowActorMessage::RemoveExpired {
		keys: vec![RowKey::encoded(QueueId(2), RowNumber(1))],
		visibility: RemoveVisibility::Announced,
	});
	harness.process_one();
}

struct ScanRecorder {
	others: ActorRef<Scan>,
	asked: mpsc::Sender<(OperatorId, Vec<GroupId>)>,
}

impl Actor for ScanRecorder {
	type State = ();
	type Message = Scan;

	fn init(&self, _ctx: &Context<Self::Message>) {}

	fn handle(&self, _state: &mut (), msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		match msg {
			Scan::Forget(scan) => {
				self.asked.send((scan.operator, scan.groups)).expect("the test outlives the scanner")
			}
			other => assert!(self.others.send(other).is_ok(), "the real scanner is gone"),
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

struct Swallow {
	id: OperatorId,
}

impl HostOperator for Swallow {
	fn id(&self) -> OperatorId {
		self.id
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		// Without a state write the step has nothing to commit, and a scan is only asked for after a commit.
		let key = OperatorStateKey::inner_encoded(GroupId::ROOT, KeyspaceId::CUSTOM_UNMANAGED, []);
		host.state_set(vec![(key, EncodedPodRow::new(&[1]))])?;
		Ok(OperatorOutput::all(Diffs::new(), change.changed_at))
	}
}

fn swallow_operators() -> CustomOperators {
	let mut operators = CustomOperators::default();
	operators.register(test_entry(
		"swallow",
		Arc::new(|id| {
			Box::new(Swallow {
				id,
			}) as BoxedHostOperator
		}),
	));
	operators
}

fn expired_group() -> GroupId {
	GroupId::hashed(Hash128(7))
}

fn managed_harness() -> Harness {
	let mut h = harness_with(
		"CREATE TABLE app::t { id: int32 } with { time: processing }",
		"CREATE DEFERRED VIEW app::v { id: int32 } AS { FROM app::t MAP { id } }",
	);
	let table = h
		.source_objects
		.iter()
		.find_map(|object| match object {
			ObjectId::Table(table) => Some(*table),
			_ => None,
		})
		.expect("the view reads the table");
	let mut flow = FlowDag::builder(h.flow_id);
	flow.add_node(FlowNode::new(
		SOURCE,
		OperatorDef::SourceTable {
			table,
			time_domain: TimeDomain::Processing,
		},
	));
	flow.add_node(FlowNode::new(
		TIMED,
		OperatorDef::Apply {
			operator: "swallow".to_string(),
			params: Vec::new(),
			with: ApplyWith {
				forget: Some(seconds(2)),
				..ApplyWith::default()
			},
		},
	));
	flow.add_node(FlowNode::new(
		SINK,
		OperatorDef::SinkTableView {
			view: view_named(&h.engine, "v"),
		},
	));
	flow.add_edge(FlowEdge::new(1, flow.id(), SOURCE, TIMED)).expect("edge");
	flow.add_edge(FlowEdge::new(2, flow.id(), TIMED, SINK)).expect("edge");
	h.flow = flow.build();
	h.custom_operators = swallow_operators();
	expire_group(&h);
	h
}

fn expire_group(h: &Harness) {
	// Mirrors a fired pass: the group sits in the durable forget queue and its row is still stored.
	let mut txn = deferred_txn(&h.engine, &h.substrate);
	let key = managed_key_in(expired_group(), b"k").expect("a fixture id fits the keyspace").into();
	let mut host = TxnHostContext::with_forget(&mut txn, TIMED, Some(seconds(2)));
	host.state_set(vec![(key, EncodedPodRow::new(&[1]))]).expect("write the managed row");
	enqueue(&mut host, &[expired_group()]).expect("queue the group");
	let pending = txn.take_pending();
	persist(&h.substrate.operators.clone().expect("the harness substrate carries an operator store"), &pending);
}

fn group_rows(h: &Harness) -> usize {
	let store = h.substrate.operators.clone().expect("the harness substrate carries an operator store");
	store.group_pages(TIMED, &[expired_group()], RowLimit::new(NonZeroU64::new(16).unwrap()), KeyspaceMask::all())
		.unwrap()
		.items
		.len()
}

fn insert_and_wake(h: &Harness, actor: &FlowActorHandle, id: usize) {
	h.te.command(&format!("INSERT app::t [{{ id: {id} }}]"));
	let target = h.engine.current_version().expect("current version");
	h.await_readable_through(target);
	h.wake(actor);
	assert!(h.await_position_at_least(target, seconds(5)).is_some(), "commit {id} must not wait for a scan");
}

#[test]
fn a_scanner_that_never_answers_delays_no_commit_and_gets_one_request() {
	// Waiting on the scan would put its reads back in front of the data; asking again would pile up work.
	let (asked, requests) = mpsc::channel();
	let mut h = managed_harness();
	h.scanner =
		h.engine.spawner()
			.spawn_maintenance(
				"silent-scanner",
				ScanRecorder {
					others: h.scanner.clone(),
					asked,
				},
			)
			.actor_ref()
			.clone();
	let actor = h.spawn_actor(h.engine.current_version().expect("current version"));

	for id in 1..=5 {
		insert_and_wake(&h, &actor, id);
	}

	let first = h.poll_until(|| requests.try_recv().ok(), seconds(5));
	assert_eq!(first, Some((TIMED, vec![expired_group()])));
	assert!(requests.try_recv().is_err(), "a second request went out while the first had no answer");
	assert_eq!(group_rows(&h), 1, "nothing may be deleted before the scan answers");
	drop(actor);
}

#[test]
fn an_answer_that_finds_the_flow_idle_is_deleted_without_waiting_for_new_data() {
	// The harness tick is an hour long, so without its own commit an idle flow keeps the group stored.
	let h = managed_harness();
	let actor = h.spawn_actor(h.engine.current_version().expect("current version"));

	insert_and_wake(&h, &actor, 1);

	assert!(
		h.poll_until(|| (group_rows(&h) == 0).then_some(()), seconds(5)).is_some(),
		"the expired group is still stored although its scan had nothing to wait for"
	);
	drop(actor);
}

struct ScanHolder {
	others: ActorRef<Scan>,
	held: mpsc::Sender<ForgetScan>,
}

impl Actor for ScanHolder {
	type State = ();
	type Message = Scan;

	fn init(&self, _ctx: &Context<Self::Message>) {}

	fn handle(&self, _state: &mut (), msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		match msg {
			Scan::Forget(scan) => self.held.send(scan).expect("the test outlives the scanner"),
			other => assert!(self.others.send(other).is_ok(), "the real scanner is gone"),
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

fn managed_row(name: &[u8]) -> (GroupStateKey, EncodedPodRow) {
	let key = managed_key_in(expired_group(), name).expect("a fixture id fits the keyspace").into();
	(key, EncodedPodRow::new(&[1]))
}

#[test]
fn an_answer_to_a_scan_from_before_a_rebuild_does_not_finish_the_scan_asked_after_it() {
	// The old answer never saw the late row, so finishing the group on it would leave that row stored for good.
	let (held, scans) = mpsc::channel();
	let mut h = managed_harness();
	let mut txn = deferred_txn(&h.engine, &h.substrate);
	TxnHostContext::with_forget(&mut txn, TIMED, Some(seconds(2)))
		.state_set(vec![managed_row(b"late")])
		.expect("write the late row");
	enqueue(&mut TxnHostContext::new(&mut txn, TIMED), &[expired_group()]).expect("queue the group");
	persist(&h.engine.operator_state(), &txn.take_pending());
	h.scanner =
		h.engine.spawner()
			.spawn_maintenance(
				"holding-scanner",
				ScanHolder {
					others: h.scanner.clone(),
					held,
				},
			)
			.actor_ref()
			.clone();
	let actor = h.spawn_actor(h.engine.current_version().expect("current version"));
	let next_scan = || h.poll_until(|| scans.try_recv().ok(), seconds(5)).expect("a commit must ask for a scan");
	let answer = |rows| {
		Ok(ForgetScanned {
			operator: TIMED,
			whole: vec![expired_group()],
			rows,
		})
	};

	insert_and_wake(&h, &actor, 1);
	let before = next_scan();
	let rejected = FlowActorMessage::TickCommitted {
		result: Err(internal_error!("commit rejected")),
	};
	assert!(actor.actor_ref().send(rejected).is_ok(), "send the failed commit that rebuilds the engine");
	insert_and_wake(&h, &actor, 2);
	let after = next_scan();

	(before.reply)(answer(vec![managed_row(b"k")]));
	insert_and_wake(&h, &actor, 3);
	(after.reply)(answer(vec![managed_row(b"k"), managed_row(b"late")]));

	assert!(
		h.poll_until(|| (group_rows(&h) == 0).then_some(()), seconds(5)).is_some(),
		"a row the first scan never saw is still stored after the second scan named it"
	);
	drop(actor);
}

struct RowScanHolder {
	others: ActorRef<Scan>,
	held: mpsc::Sender<RowScan>,
}

impl Actor for RowScanHolder {
	type State = ();
	type Message = Scan;

	fn init(&self, _ctx: &Context<Self::Message>) {}

	fn handle(&self, _state: &mut (), msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		match msg {
			Scan::Row(scan) => self.held.send(scan).expect("the test outlives the scanner"),
			other => assert!(self.others.send(other).is_ok(), "the real scanner is gone"),
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

fn expiring_harness(body: &str) -> (Harness, mpsc::Receiver<RowScan>) {
	let (held, scans) = mpsc::channel();
	let mut h = harness_with(
		"CREATE TABLE app::t { id: int32, v: int32, ts: datetime } with { time: event(ts) }",
		&format!("CREATE DEFERRED VIEW app::v {{ id: int32, v: int32 }} \
			 WITH {{ row: {{ ttl: 1s }} }} AS {{ FROM app::t {body} }}"),
	);
	h.scanner =
		h.engine.spawner()
			.spawn_maintenance(
				"holding-row-scanner",
				RowScanHolder {
					others: h.scanner.clone(),
					held,
				},
			)
			.actor_ref()
			.clone();
	(h, scans)
}

fn write_and_wake(h: &Harness, actor: &FlowActorHandle, rql: &str) {
	h.te.command(rql);
	let target = h.engine.current_version().expect("current version");
	h.await_readable_through(target);
	h.wake(actor);
	assert!(h.await_position_at_least(target, seconds(20)).is_some(), "the write must not wait for a scan");
}

fn answer_from_store(h: &Harness, scan: RowScan) {
	let rows = scan_rows(&h.engine, scan.keys).expect("read the scanned rows");
	(scan.reply)(Ok(rows));
}

#[test]
fn a_row_refreshed_while_its_scan_runs_is_not_deleted() {
	// The answer still holds the old time, so trusting it would delete a row that is alive again.
	let (h, scans) = expiring_harness(REFRESHED);
	let substrate = h.substrate.clone();
	h.control.store(CommitVersion(u64::MAX));
	let actor = h.spawn_actor_with_substrate(h.engine.current_version().unwrap(), substrate);
	write_and_wake(&h, &actor, r#"INSERT app::t [{ id: 1, v: 10, ts: "1970-01-01T00:01:00Z" }]"#);
	write_and_wake(&h, &actor, r#"INSERT app::t [{ id: 2, v: 20, ts: "1970-01-01T00:02:00Z" }]"#);
	let scan = h.poll_until(|| scans.try_recv().ok(), seconds(5)).expect("the expired row must be asked for");
	assert_eq!(scan.keys.len(), 1);
	let stale = scan_rows(&h.engine, scan.keys.clone()).unwrap();

	write_and_wake(&h, &actor, r#"INSERT app::t [{ id: 1, v: 11, ts: "1970-01-01T00:02:00Z" }]"#);
	let before = h.engine.current_version().unwrap();
	(scan.reply)(Ok(stale));

	assert!(h.await_version_beyond(before, seconds(5)).is_some(), "the answer must lead to a commit");
	assert_eq!(h.view_rows(), 2, "the refreshed row was deleted on its old time");
	drop(actor);
}

#[test]
fn a_row_removed_by_the_evictor_while_its_scan_runs_is_removed_once() {
	// The answer still holds the row, so trusting it would announce the same removal a second time.
	let (h, scans) = expiring_harness("map { id, v }");
	let substrate = h.substrate.clone();
	h.control.store(CommitVersion(u64::MAX));
	let actor = h.spawn_actor_with_substrate(h.engine.current_version().unwrap(), substrate);
	write_and_wake(&h, &actor, r#"INSERT app::t [{ id: 1, v: 10, ts: "1970-01-01T00:01:00Z" }]"#);
	write_and_wake(&h, &actor, r#"INSERT app::t [{ id: 2, v: 20, ts: "1970-01-01T00:02:00Z" }]"#);
	let scan = h.poll_until(|| scans.try_recv().ok(), seconds(5)).expect("the expired row must be asked for");
	let stale = scan_rows(&h.engine, scan.keys.clone()).unwrap();
	let expired = FlowActorMessage::RemoveExpired {
		keys: scan.keys.clone(),
		visibility: RemoveVisibility::Announced,
	};
	assert!(actor.actor_ref().send(expired).is_ok(), "send the evictor's removal");
	assert!(h.poll_until(|| (h.view_rows() == 1).then_some(()), seconds(5)).is_some(), "the evictor's removal");

	let before = h.engine.current_version().unwrap();
	(scan.reply)(Ok(stale));
	assert!(h.await_version_beyond(before, seconds(5)).is_some(), "the answer must lead to a commit");

	let removed = h
		.logged_entries()
		.into_iter()
		.flat_map(|entry| entry.deltas.clone())
		.filter(|delta| matches!(delta, Delta::Remove { key, .. } if key.kind() == KeyTag::Row))
		.count();
	assert_eq!(removed, 1, "the row was removed twice");
	drop(actor);
}

fn counted_rows(h: &Harness) -> usize {
	// Returning every row would run into the memory limit of one query.
	let result_sets = h.te.query("FROM app::v | aggregate { n: math::count(id) }");
	let count = result_sets
		.first()
		.and_then(|result_set| result_set.rows().next())
		.and_then(|row| row.get::<i64>("n").unwrap());
	count.unwrap_or(0) as usize
}

#[test]
fn a_large_expiry_is_spread_over_commits_and_finishes_without_new_data() {
	// Without the row limit one commit deletes everything; without the follow-up the rest stays stored.
	let (h, scans) = expiring_harness("map { id, v }");
	let substrate = h.substrate.clone();
	h.control.store(CommitVersion(u64::MAX));
	let actor = h.spawn_actor_with_substrate(h.engine.current_version().unwrap(), substrate);
	let rows: Vec<String> =
		(0..9_216).map(|id| format!(r#"{{ id: {id}, v: 1, ts: "1970-01-01T00:01:00Z" }}"#)).collect();
	for chunk in rows.chunks(1_024) {
		write_and_wake(&h, &actor, &format!("INSERT app::t [{}]", chunk.join(",")));
	}
	write_and_wake(&h, &actor, r#"INSERT app::t [{ id: 9216, v: 1, ts: "1970-01-01T00:02:00Z" }]"#);

	let first = h.poll_until(|| scans.try_recv().ok(), seconds(5)).expect("a first scan");
	assert_eq!(counted_rows(&h), 9_217, "nothing may be deleted before the answer");
	answer_from_store(&h, first);
	let second = h.poll_until(|| scans.try_recv().ok(), seconds(10)).expect("a scan for the rest");
	assert_eq!(counted_rows(&h), 1_025, "one answer must delete exactly its 8192 rows");
	answer_from_store(&h, second);

	assert!(
		h.poll_until(|| (counted_rows(&h) == 1).then_some(()), seconds(10)).is_some(),
		"the rest of the expired rows are still stored"
	);
	drop(actor);
}

#[test]
fn an_answer_from_before_a_rebuild_is_ignored() {
	// The rebuilt engine no longer tracks writes since that scan, so its rows may be stale.
	let (h, scans) = expiring_harness(REFRESHED);
	let substrate = h.substrate.clone();
	h.control.store(CommitVersion(u64::MAX));
	let actor = h.spawn_actor_with_substrate(h.engine.current_version().unwrap(), substrate);
	write_and_wake(&h, &actor, r#"INSERT app::t [{ id: 1, v: 10, ts: "1970-01-01T00:01:00Z" }]"#);
	write_and_wake(&h, &actor, r#"INSERT app::t [{ id: 2, v: 20, ts: "1970-01-01T00:02:00Z" }]"#);
	let before = h.poll_until(|| scans.try_recv().ok(), seconds(5)).expect("a first scan");
	let stale = scan_rows(&h.engine, before.keys.clone()).unwrap();
	let rejected = FlowActorMessage::TickCommitted {
		result: Err(internal_error!("commit rejected")),
	};
	assert!(actor.actor_ref().send(rejected).is_ok(), "send the failed commit that rebuilds the engine");
	write_and_wake(&h, &actor, r#"INSERT app::t [{ id: 1, v: 11, ts: "1970-01-01T00:02:00Z" }]"#);
	let after = h.poll_until(|| scans.try_recv().ok(), seconds(5)).expect("a scan after the rebuild");

	let at = h.engine.current_version().unwrap();
	(before.reply)(Ok(stale));
	assert!(
		h.await_version_beyond(at, Duration::from_milliseconds(500).unwrap()).is_none(),
		"an old answer must do nothing"
	);
	answer_from_store(&h, after);
	assert!(h.await_version_beyond(at, seconds(5)).is_some(), "the new answer must lead to a commit");
	assert_eq!(h.view_rows(), 2, "the refreshed row was deleted on its old time");
	drop(actor);
}

fn deferred_txn(engine: &StandardEngine, substrate: &FlowSubstrate) -> DeferredTransaction {
	let (version, lease) = engine.acquire_current_snapshot_lease().expect("lease");
	let query =
		engine.multi().begin_query_at_version(engine.multi().generate_transaction_id(), &lease).expect("query");
	let state_query = engine
		.multi()
		.begin_query_at_version(engine.multi().generate_transaction_id(), &lease)
		.expect("state query");
	DeferredTransaction::new(DeferredParams {
		ctx: system_ctx(),
		version,
		pending: Pending::new(),
		query: Some(query),
		state_query: Some(state_query),
		catalog: engine.catalog(),
		interceptors: engine.create_interceptors(),
		clock: engine.clock().clone(),
		substrate: substrate.clone(),
		lookup: None,
	})
}

fn unit_actor_with_closed_scanner() -> (Harness, FlowActor) {
	let mut h = managed_harness();
	let scope = h.engine.spawner().scope();
	let closed = scope.spawn_ephemeral(
		"closed-scanner",
		Idle::<Scan> {
			_marker: PhantomData,
		},
	);
	h.scanner = closed.actor_ref().clone();
	scope.shutdown();
	closed.join().expect("the closed scanner must stop");
	let actor = h.unit_actor();
	(h, actor)
}

fn land_a_tick_commit(harness: &mut TestHarness<FlowActor>) {
	// A landed commit is what makes a flow ask for its next scan.
	harness.state_mut().committing = true;
	harness.send(FlowActorMessage::TickCommitted {
		result: Ok(()),
	});
	assert_eq!(harness.process_one(), Some(Directive::Continue), "the landed commit must be handled");
}

#[test]
fn a_closed_scanner_in_shutdown_stops_the_flow_without_poison() {
	// Fails when shutdown is not told apart from a dead scanner: every clean stop would panic its flows.
	let (_h, actor) = unit_actor_with_closed_scanner();
	let mut harness = TestHarness::new(actor);
	harness.cancel();

	land_a_tick_commit(&mut harness);

	assert_eq!(harness.state().forget_scan, 1, "precondition: the flow must have asked for a scan");
	assert!(!harness.state().poisoned, "a shutdown must leave the flow active for the next boot");
}

#[test]
fn a_closed_scanner_outside_shutdown_panics_naming_the_worker() {
	// Fails when a dead scanner is ignored: the queue would never shrink again and nothing would say so.
	let (_h, actor) = unit_actor_with_closed_scanner();
	let mut harness = TestHarness::new(actor);

	let outcome = catch_unwind(AssertUnwindSafe(|| land_a_tick_commit(&mut harness)));

	let payload = outcome.expect_err("a closed scanner outside shutdown must panic");
	let message = payload
		.downcast_ref::<String>()
		.cloned()
		.or_else(|| payload.downcast_ref::<&str>().map(|text| text.to_string()))
		.unwrap_or_default();
	assert!(message.contains("scanner stopped outside shutdown"), "the panic must name the worker: {message}");
}
