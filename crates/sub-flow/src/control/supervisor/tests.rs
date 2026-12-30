// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::RefCell,
	collections::{BTreeMap, BTreeSet},
	marker::PhantomData,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
		mpsc,
	},
};

use reifydb_core::{
	actors::flow::FlowActorMessage,
	commit::{
		loader::{CommitLoader, CommitLoaderMessage, CommitLoaderMetrics},
		queue::{CommitQueue, FlowQueuePosition},
	},
	interface::{
		commit::{CommitFloor, CommitLog, FlowWal, Loaded},
		operator::FlowCheckpoint,
	},
	wal::{lsn::Lsn, sync::WalMode},
};
use reifydb_engine_api::engine::StandardEngine;
use reifydb_flow_async::{operator::metrics::OperatorMetricsRegistry, transaction::substrate::FlowSubstrate};
use reifydb_model::{
	commit::position::ReaderPosition,
	common::{CommitVersion, SourceVersion},
	default::flow::LOOKUP_TRACKER_ENTRIES_TESTING,
	flow::{
		dag::FlowDag,
		operator::{FlowNode, OperatorDef},
	},
	interface::catalog::{
		flow::{FlowId, OperatorId},
		id::{
			buffer::QueueId,
			object::{TableId, ViewId},
		},
		object::ObjectId,
		view::View,
	},
};
use reifydb_runtime::{
	actor::{
		context::{CancellationToken, Context},
		mailbox::{ActorRef, SendError},
		system::{ActorConfig, ActorSpawner, ActorSystem},
		testing::TestHarness,
		traits::{Actor, Directive},
	},
	context::clock::Clock,
	shutdown::Shutdown,
};
use reifydb_store_api::operator::store::OperatorStore;
use reifydb_store_operator::{config::MemoryOnlyConfig, store::memory_only_operator_store};
use reifydb_testing::{engine::TestEngine, prelude::*};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	byte_size::ByteSize,
	error::ValueError,
	value::{duration::Duration, identity::IdentityId},
};
use rustc_hash::{FxHashMap, FxHashSet};

use super::{
	FlowSupervisor, FlowSupervisorHandle, FlowSupervisorMessage, FlowSupervisorParams, SupervisorState,
	expect_sent_unless_stopping, flow_log_floor, owned_queues_of, queues_at_spawn, retire_flow, stored_checkpoint,
	wake_sets, wake_targets,
};
use crate::{
	commit::{
		committer::{Committer, CommitterActor, CommitterMessage},
		quiescence::FlowMaterialization,
		tests::sqlite_store,
	},
	control::{
		evictor::{EvictorMessage, FlowQueueEvictor},
		health::FlowHealthRegistry,
		scanner::Scanner,
		supervisor::{
			join::{hold_joins_until_read, joined_checkpoints, joiner_has_read_head},
			orphan::remove_orphan_checkpoints,
		},
	},
	operator::registry::CustomOperators,
	progress::{
		pull_limit::PullLimit,
		tracker::{FlowPositionTracker, ObjectVersionTracker},
	},
};

const HEAD: FlowId = FlowId(1);
const JOINER: FlowId = FlowId(2);

fn checkpointed(head: Option<u64>, joiner: Option<u64>) -> OperatorStore {
	let store = memory_only_operator_store(MemoryOnlyConfig {});
	for (flow, version) in [(HEAD, head), (JOINER, joiner)] {
		if let Some(version) = version {
			store.checkpoint_set(flow, checkpoint_at(version)).unwrap();
		}
	}
	store
}

#[test]
fn a_flow_that_has_not_read_the_last_tick_commit_of_its_head_never_joins_it() {
	// Once joined it no longer reads its head's commits, so the rows that tick deleted stay in its result for good.
	let tracker = FlowPositionTracker::new();
	tracker.record_tick_output(HEAD, SourceVersion(37));

	assert!(!joiner_has_read_head(&checkpointed(Some(34), Some(34)), &tracker, HEAD, JOINER));
	assert!(!joiner_has_read_head(&checkpointed(Some(34), Some(36)), &tracker, HEAD, JOINER));
	assert!(joiner_has_read_head(&checkpointed(Some(34), Some(37)), &tracker, HEAD, JOINER));
}

#[test]
fn a_flow_behind_the_checkpoint_of_its_head_never_joins_it() {
	// The head resumes at its own checkpoint, so everything between the two would never reach the joiner.
	let tracker = FlowPositionTracker::new();

	assert!(!joiner_has_read_head(&checkpointed(Some(34), Some(33)), &tracker, HEAD, JOINER));
	assert!(!joiner_has_read_head(&checkpointed(Some(34), None), &tracker, HEAD, JOINER));
	assert!(!joiner_has_read_head(&checkpointed(None, Some(34)), &tracker, HEAD, JOINER));
	assert!(joiner_has_read_head(&checkpointed(Some(34), Some(34)), &tracker, HEAD, JOINER));
}

#[test]
fn a_tick_commit_of_another_flow_never_holds_a_join_back() {
	// Mixed up flows would keep two idle views apart forever.
	let tracker = FlowPositionTracker::new();
	tracker.record_tick_output(FlowId(3), SourceVersion(99));

	assert!(joiner_has_read_head(&checkpointed(Some(34), Some(34)), &tracker, HEAD, JOINER));
}

#[test]
fn a_join_records_the_head_on_every_joiner_and_moves_no_checkpoint() {
	// A tick right after the join writes no checkpoint, so a join left unrecorded is lost by a crash.
	let store = checkpointed(Some(34), Some(37));

	let recorded = joined_checkpoints(&store, HEAD, &[(JOINER, ViewId(5))]);

	assert_eq!(
		recorded,
		vec![(
			JOINER,
			FlowCheckpoint {
				head: Some(HEAD),
				..checkpoint_at(37)
			}
		)]
	);
}

#[test]
fn a_flow_that_started_apart_joins_only_after_it_read_everything_before_the_start() {
	// The tick commits before a restart are in no memory, so a join at the old checkpoint loses their deletes.
	let tracker = FlowPositionTracker::new();
	hold_joins_until_read(&tracker, &[(HEAD, checkpoint_at(34)), (JOINER, checkpoint_at(34))], CommitVersion(40));

	assert!(!joiner_has_read_head(&checkpointed(Some(34), Some(34)), &tracker, HEAD, JOINER));
	assert!(!joiner_has_read_head(&checkpointed(Some(34), Some(39)), &tracker, HEAD, JOINER));
	assert!(joiner_has_read_head(&checkpointed(Some(34), Some(40)), &tracker, HEAD, JOINER));
}

fn checkpoint_at(version: u64) -> FlowCheckpoint {
	FlowCheckpoint {
		version: CommitVersion(version),
		lsn: Lsn::new(version + 1_000),
		head: None,
	}
}

struct StopRecorder {
	deleted: Arc<AtomicBool>,
	stopped: mpsc::Sender<()>,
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
			self.stopped.send(()).expect("the test waits for the stop message");
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

#[test]
fn a_flow_stopped_for_a_reform_keeps_its_start_lsn_in_the_log_floor_until_it_checkpoints() {
	let store = memory_only_operator_store(MemoryOnlyConfig {});
	let flow = FlowId(7);
	let start_lsns = BTreeMap::from([(flow, Lsn::new(100))]);

	let (log_floor, waiting) = flow_log_floor(&store, Lsn::new(500), start_lsns);

	assert_eq!(log_floor, Lsn::new(100), "the log floor must stay at the start lsn of a flow with no checkpoint");
	assert_eq!(waiting.get(&flow), Some(&Lsn::new(100)), "the start lsn must be kept for the next round");
}

#[test]
fn a_first_checkpoint_landing_between_the_log_floor_reads_never_lets_the_log_floor_pass_it() {
	let store = memory_only_operator_store(MemoryOnlyConfig {});
	let flow = FlowId(7);
	let landing = store.clone();
	LOG_FLOOR_INTERLOCK.with(|slot| {
		*slot.borrow_mut() = Some(Box::new(move || {
			landing.checkpoint_set(
				flow,
				FlowCheckpoint {
					version: CommitVersion(7),
					lsn: Lsn::new(150),
					head: None,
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
	let store = memory_only_operator_store(MemoryOnlyConfig {});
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
	let store = memory_only_operator_store(MemoryOnlyConfig {});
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
	let system = ActorSystem::testing(Clock::testing());
	let (store, _guard) = sqlite_store(&system.spawner());
	store.shutdown().unwrap();

	stored_checkpoint(&store, FlowId(1));
}

#[test]
fn an_unreadable_checkpoint_list_fails_the_removal_instead_of_removing_nothing() {
	let system = ActorSystem::testing(Clock::testing());
	let (store, _guard) = sqlite_store(&system.spawner());
	store.checkpoint_set(FlowId(2), checkpoint_at(20)).unwrap();
	store.shutdown().unwrap();

	assert!(
		remove_orphan_checkpoints(&store, &BTreeSet::from([FlowId(1)])).is_err(),
		"a closed store must surface as an error, never as an empty checkpoint table"
	);
}

#[test]
fn bootstrap_removes_a_checkpoint_whose_flow_the_catalog_no_longer_lists() {
	let store = memory_only_operator_store(MemoryOnlyConfig {});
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
	let store = memory_only_operator_store(MemoryOnlyConfig {});
	store.checkpoint_set(FlowId(1), checkpoint_at(10)).unwrap();

	let actor_system = ActorSystem::testing(Clock::testing());
	let deleted = Arc::new(AtomicBool::new(false));
	let (sender, stops) = mpsc::channel();
	let handle = actor_system.spawner().spawn_flow(
		"retire-test",
		StopRecorder {
			deleted: Arc::clone(&deleted),
			stopped: sender,
		},
	);

	let mut flows = BTreeMap::new();
	flows.insert(FlowId(1), handle);

	let stopped = retire_flow(&store, &FlowPositionTracker::new(), &mut flows, FlowId(1), Box::new(|| {})).unwrap();

	assert!(stopped, "a live handle must be stopped");
	assert_eq!(
		store.checkpoint_get(FlowId(1)).unwrap(),
		Some(checkpoint_at(10)),
		"the supervisor must not delete out of band; only the stop slice may, because it is ordered \
		 behind every slice the flow already has in flight"
	);
	actor_system.await_message(&stops, "the stop message must arrive");
	assert!(deleted.load(Ordering::Acquire), "the stop must carry the delete, or nothing ever removes the row");
}

#[test]
fn a_dropped_flow_loses_its_checkpoint_even_when_this_process_holds_no_actor_for_it() {
	let store = memory_only_operator_store(MemoryOnlyConfig {});
	store.checkpoint_set(FlowId(1), checkpoint_at(10)).unwrap();
	let mut flows = BTreeMap::new();

	let stopped = retire_flow(&store, &FlowPositionTracker::new(), &mut flows, FlowId(1), Box::new(|| {})).unwrap();

	assert!(!stopped, "there is no live handle to stop, which is the case the stop path cannot cover");
	assert!(
		store.checkpoint_get(FlowId(1)).unwrap().is_none(),
		"the delete must not be conditional on the handle; leaving the row behind turns every such \
		 drop into a permanent pin on commit log gc"
	);
}

#[test]
fn a_dropped_flow_without_an_actor_leaves_no_position_behind() {
	// Without the removal the dead flow stays the slowest one, and every caught-up wait hangs.
	let store = memory_only_operator_store(MemoryOnlyConfig {});
	let tracker = FlowPositionTracker::new();
	tracker.update(FlowId(1), CommitVersion(10));
	let mut flows = BTreeMap::new();

	retire_flow(&store, &tracker, &mut flows, FlowId(1), Box::new(|| {})).unwrap();

	assert!(tracker.all().is_empty(), "a dropped flow must not hold back the caught-up position");
}

#[test]
fn a_changed_input_wakes_its_readers_and_every_flow_upstream_of_them_and_no_other_flow() {
	let tracker = FlowPositionTracker::new();
	let (a, b, c, d) = (FlowId(1), FlowId(2), FlowId(3), FlowId(4));
	let (table_a, table_b, table_c, table_d) = (
		ObjectId::Table(TableId::persistent(11)),
		ObjectId::Table(TableId::persistent(12)),
		ObjectId::Table(TableId::persistent(13)),
		ObjectId::Table(TableId::persistent(14)),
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
		wake_targets(&sets, &BTreeSet::from([ObjectId::Table(TableId::persistent(99))])).is_empty(),
		"an input no flow reads must wake nobody, or every round wakes flows with nothing to do"
	);
}

fn queue_view_engine() -> (TestEngine, ViewId, QueueId) {
	let te = TestEngine::new();
	te.admin("CREATE NAMESPACE test");
	te.admin("CREATE TABLE test::src { id: int32 } WITH { time: processing }");
	te.admin("CREATE DEFERRED QUEUE VIEW test::q { id: int32 } WITH { fifo: {} } AS { from test::src }");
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

	assert_eq!(*owned, BTreeSet::from([queue]), "the flow owns the queue its view had at the pinned version");
}

#[test]
fn a_flow_with_no_queue_view_owns_no_queue() {
	let (te, _view, _queue) = queue_view_engine();
	te.admin("CREATE DEFERRED VIEW test::v { id: int32 } AS { from test::src }");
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
	let owned = BTreeMap::from([
		(FlowId(1), Arc::new(BTreeSet::from([QueueId(7)]))),
		(FlowId(2), Arc::new(BTreeSet::from([QueueId(8)]))),
		(FlowId(3), Arc::new(BTreeSet::from([QueueId(9)]))),
	]);

	let queues = queues_at_spawn(&owned, FlowId(1), &[FlowId(2)]);

	assert_eq!(*queues, BTreeSet::from([QueueId(7), QueueId(8)]), "exactly the head's and the member's queues");
}

#[test]
#[should_panic(expected = "flow 2 has no resolved queue set at spawn")]
fn a_flow_with_no_kept_queue_set_stops_the_spawn() {
	let owned = BTreeMap::from([(FlowId(1), Arc::new(BTreeSet::from([QueueId(7)])))]);

	queues_at_spawn(&owned, FlowId(1), &[FlowId(2)]);
}

struct HoldsTheJoin {
	committer: ActorRef<CommitterMessage>,
	held: mpsc::Sender<CommitterMessage>,
}

impl Actor for HoldsTheJoin {
	type State = ();
	type Message = CommitterMessage;

	fn init(&self, _ctx: &Context<Self::Message>) {}

	fn handle(&self, _state: &mut (), msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		let is_join = match &msg {
			CommitterMessage::Slice {
				slice,
				..
			} => !slice.checkpoints.is_empty() && slice.checkpoints.iter().all(|(_, at)| at.head.is_some()),
			_ => false,
		};
		if is_join {
			self.held.send(msg).expect("the test outlives the committer");
		} else {
			assert!(self.committer.send(msg).is_ok(), "the real committer is running");
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

fn supervisor_params(
	engine: &StandardEngine,
	spawner: &ActorSpawner,
	tracker: &FlowPositionTracker,
	committers: Vec<ActorRef<CommitterMessage>>,
	terminal_committers: Vec<ActorRef<CommitterMessage>>,
) -> FlowSupervisorParams {
	let FlowQueuePosition(queue_position) = engine.ioc().resolve::<FlowQueuePosition>().unwrap();
	let wal = engine.ioc().resolve::<FlowWal>().unwrap();
	let loader = CommitLoader::new(wal.log.clone(), CommitLoaderMetrics::default());
	let evictor = FlowQueueEvictor::new(engine.operator_state(), queue_position.clone());
	FlowSupervisorParams {
		engine: engine.clone(),
		committers,
		terminal_committers,
		queue: engine.ioc().resolve::<CommitQueue>().unwrap(),
		queue_position,
		evictor: spawner.spawn_maintenance("evictor", evictor).actor_ref().clone(),
		loader: spawner.spawn_flow("loader", loader).actor_ref().clone(),
		scanner: spawner.spawn_maintenance("scanner", Scanner::new(engine.clone())).actor_ref().clone(),
		log: wal.log.clone(),
		log_floor: wal.floor.clone(),
		control: PullLimit::new(),
		polled_through: ReaderPosition::default(),
		view_lineage: engine.view_lineage(),
		tracker: ObjectVersionTracker::new(),
		flow_tracker: tracker.clone(),
		health: FlowHealthRegistry::new(),
		custom_operators: CustomOperators::default(),
		substrate: FlowSubstrate::with_dictionary(
			engine.dictionary_allocators(),
			engine.operator_state(),
			engine.write_tracker(),
		),
		operator_metrics: OperatorMetricsRegistry::new(),
		clock: engine.clock().clone(),
		spawner: spawner.clone(),
		pull_batch_bytes: ByteSize::from_mib(8),
		load_batch_bytes: ByteSize::from_mib(8),
		checkpoint_lag: 10_000,
		checkpoint_max_age: Duration::from_seconds_const(5),
		output_watermark_persist: Duration::from_seconds_const(5),
		markers: None,
	}
}

struct JoiningSupervisor {
	te: TestEngine,
	tracker: FlowPositionTracker,
	supervisor: FlowSupervisorHandle,
	committer: ActorRef<CommitterMessage>,
	held: mpsc::Receiver<CommitterMessage>,
	head: FlowId,
	joiner: FlowId,
}

fn supervisor_with_two_flows_apart() -> JoiningSupervisor {
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	let engine = te.inner().clone();
	te.admin("CREATE NAMESPACE app");
	te.admin("CREATE TABLE app::t { id: int32 }");
	te.admin("CREATE DEFERRED VIEW app::a { id: int32 } AS { FROM app::t | filter { id > 0 } }");
	te.admin("CREATE DEFERRED VIEW app::b { id: int32 } AS { FROM app::a | filter { id > 0 } }");
	let mut query = engine.begin_query(IdentityId::system()).unwrap();
	let flows = engine.catalog().list_flows_all(&mut Transaction::Query(&mut query)).unwrap();
	let id = |name: &str| flows.iter().find(|flow| flow.name == name).expect("both views have a flow").id;
	let (head, joiner) = (id("a"), id("b"));
	drop(query);

	te.await_released();
	let queue = engine.ioc().resolve::<CommitQueue>().unwrap();
	let (version, lsn) = queue.released();
	for flow in [head, joiner] {
		let apart = FlowCheckpoint {
			version,
			lsn,
			head: None,
		};
		engine.operator_state().checkpoint_set(flow, apart).unwrap();
	}

	let tracker = FlowPositionTracker::new();
	let real = Committer::new(
		engine.clone(),
		tracker.clone(),
		FlowMaterialization::new(ReaderPosition::default(), tracker.clone()),
		engine.operator_state(),
	);
	let spawner = engine.spawner();
	let committer = spawner.spawn_flow("real-committer", CommitterActor::new(real)).actor_ref().clone();
	let (sender, held) = mpsc::channel();
	let holding = HoldsTheJoin {
		committer: committer.clone(),
		held: sender,
	};
	let holding = spawner.spawn_flow("holding-committer", holding).actor_ref().clone();
	let params = supervisor_params(&engine, &spawner, &tracker, vec![holding], vec![committer.clone()]);
	let supervisor = spawner.spawn_signal("joining-supervisor", FlowSupervisor::new(params));
	let (scan_from, scan_lease) = engine.acquire_current_snapshot_lease().unwrap();
	let bootstrap = FlowSupervisorMessage::Bootstrap {
		scan_from,
		scan_lease,
	};
	assert!(supervisor.actor_ref().send(bootstrap).is_ok(), "bootstrap the supervisor");
	JoiningSupervisor {
		te,
		tracker,
		supervisor,
		committer,
		held,
		head,
		joiner,
	}
}

#[test]
fn a_unit_starts_only_after_its_join_is_saved() {
	// Started early, the unit saves a newer position first and the late join then moves it backwards.
	let s = supervisor_with_two_flows_apart();
	let system = s.te.actor_system();
	system.idle_for(Duration::from_milliseconds(100).unwrap());
	assert!(s.tracker.units().is_empty(), "precondition: the two flows must start apart");

	assert!(s.supervisor.actor_ref().send(FlowSupervisorMessage::CheckStalls).is_ok(), "ask for a join");
	let join = system.await_message(&s.held, "the join must reach the committer");
	system.idle_for(Duration::from_milliseconds(200).unwrap());
	assert_eq!(s.tracker.units(), vec![], "the unit started while its join was not saved yet");

	assert!(s.committer.send(join).is_ok(), "let the join be saved");
	let want = BTreeSet::from([(s.head, s.head), (s.joiner, s.head)]);
	let units = || s.tracker.units().into_iter().collect::<BTreeSet<_>>();
	system.await_until("the saved join must start the unit", || (units() == want).then_some(()));
	let saved = stored_checkpoint(&s.te.inner().operator_state(), s.joiner).expect("the joiner has a checkpoint");
	assert_eq!(saved.head, Some(s.head), "the join must be stored before the unit runs");
}

#[test]
fn a_flow_poisoned_while_its_join_is_saved_leaves_nothing_behind() {
	// Without the wait the late save puts the dead flow back, and it holds back cleanup for good.
	let s = supervisor_with_two_flows_apart();
	let system = s.te.actor_system();
	system.idle_for(Duration::from_milliseconds(100).unwrap());
	assert!(s.tracker.units().is_empty(), "precondition: the two flows must start apart");

	assert!(s.supervisor.actor_ref().send(FlowSupervisorMessage::CheckStalls).is_ok(), "ask for a join");
	let join = system.await_message(&s.held, "the join must reach the committer");
	let poison = FlowSupervisorMessage::Poisoned {
		flows: vec![s.joiner],
		reason: "test".to_string(),
	};
	assert!(s.supervisor.actor_ref().send(poison).is_ok(), "poison the joiner");
	system.idle_for(Duration::from_milliseconds(200).unwrap());

	assert!(s.committer.send(join).is_ok(), "let the join be saved");
	system.idle_for(Duration::from_milliseconds(500).unwrap());
	let operators = s.te.inner().operator_state();
	assert!(!s.tracker.all().contains_key(&s.joiner), "the poisoned flow still has a position");
	assert!(operators.checkpoint_get(s.joiner).unwrap().is_none(), "the poisoned flow still has a checkpoint");
}

struct Ignores;

impl Actor for Ignores {
	type State = ();
	type Message = FlowSupervisorMessage;

	fn init(&self, _ctx: &Context<Self::Message>) {}

	fn handle(&self, _state: &mut (), _msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

fn asks_stopped_actors(
	cancelled: bool,
	ask: fn(&FlowSupervisor, &mut SupervisorState, &Context<FlowSupervisorMessage>),
) {
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	let engine = te.inner().clone();
	let scope = engine.spawner().scope();
	let params = supervisor_params(&engine, &scope, &FlowPositionTracker::new(), Vec::new(), Vec::new());
	let (evictor, loader) = (params.evictor.clone(), params.loader.clone());
	let supervisor = FlowSupervisor::new(params);
	let cancel = CancellationToken::new();
	let self_ref = engine.spawner().spawn_signal("ignores", Ignores).actor_ref().clone();
	let ctx = Context::new(self_ref, te.actor_system(), cancel.clone());
	let mut state = supervisor.init(&ctx);
	scope.shutdown();
	let evict = || EvictorMessage::Evict {
		scan_cursor: CommitVersion(0),
	};
	let fetch = || CommitLoaderMessage::Fetch {
		after: (CommitVersion(0), Lsn::new(0)),
		up_to: CommitVersion(0),
		budget: ByteSize::from_mib(1),
		reply: Box::new(|_| {}),
	};
	te.actor_system().await_until("the evictor and the loader must stop", || {
		(evictor.send(evict()).is_err() && loader.send(fetch()).is_err()).then_some(())
	});
	if cancelled {
		cancel.cancel();
	}
	ask(&supervisor, &mut state, &ctx);
}

#[test]
fn a_supervisor_that_outlives_its_helpers_during_shutdown_does_not_panic() {
	// All flow actors are cancelled at once, a panic for the one that stops first kills the process on a clean
	// stop.
	asks_stopped_actors(true, |supervisor, state, ctx| supervisor.evict_queue(state, ctx));
	asks_stopped_actors(true, |supervisor, state, ctx| supervisor.request_load(state, ctx, CommitVersion(9)));
}

#[test]
#[should_panic(expected = "the evictor is stopped")]
fn a_stopped_evictor_outside_a_shutdown_still_panics() {
	// Without it nothing frees the commit queue any more and memory grows until the process dies.
	asks_stopped_actors(false, |supervisor, state, ctx| supervisor.evict_queue(state, ctx));
}

#[test]
#[should_panic(expected = "the commit loader is stopped")]
fn a_stopped_loader_outside_a_shutdown_still_panics() {
	// Without it the supervisor waits forever for commits that never arrive.
	asks_stopped_actors(false, |supervisor, state, ctx| supervisor.request_load(state, ctx, CommitVersion(9)));
}

thread_local! {
	static LOG_FLOOR_INTERLOCK: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

pub(crate) fn log_floor_interlock() {
	if let Some(interlock) = LOG_FLOOR_INTERLOCK.with(|slot| slot.borrow_mut().take()) {
		interlock();
	}
}

struct SupervisorMailbox;

impl Actor for SupervisorMailbox {
	type State = ();
	type Message = FlowSupervisorMessage;

	fn init(&self, _ctx: &Context<Self::Message>) {}

	fn handle(&self, _state: &mut (), _msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		Directive::Continue
	}
}

fn supervisor_context(cancel: CancellationToken) -> Context<FlowSupervisorMessage> {
	let system = ActorSystem::testing(Clock::testing());
	let mailbox: ActorRef<FlowSupervisorMessage> =
		system.spawner().spawn_flow("supervisor-mailbox", SupervisorMailbox).actor_ref().clone();
	let ctx = Context::new(mailbox, system.clone(), cancel);
	system.detach();
	ctx
}

#[test]
fn a_helper_that_closed_during_a_stop_does_not_stop_the_process() {
	// A stop closes the helpers while the last scan still runs, so a lost message must not abort a clean stop.
	let cancel = CancellationToken::new();
	let ctx = supervisor_context(cancel.clone());
	cancel.cancel();
	expect_sent_unless_stopping(&ctx, Err(SendError::Closed(())), || "the evictor is stopped".to_string());
}

#[test]
#[should_panic(expected = "the evictor is stopped")]
fn a_helper_that_closed_without_a_stop_still_stops_the_process() {
	// Without this panic the supervisor would run on while nobody frees the commit queue.
	let ctx = supervisor_context(CancellationToken::new());
	expect_sent_unless_stopping(&ctx, Err(SendError::Closed(())), || "the evictor is stopped".to_string());
}

#[test]
fn a_message_that_was_sent_never_stops_the_process() {
	// An inverted check would abort on every healthy send.
	let ctx = supervisor_context(CancellationToken::new());
	expect_sent_unless_stopping(&ctx, Ok::<(), SendError<()>>(()), || "the evictor is stopped".to_string());
}

struct Idle<M>(PhantomData<fn(M)>);

impl<M: Send + 'static> Actor for Idle<M> {
	type State = ();
	type Message = M;

	fn init(&self, _ctx: &Context<M>) {}

	fn handle(&self, _state: &mut (), _msg: M, _ctx: &Context<M>) -> Directive {
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

fn stopped_actor<M: Send + 'static>() -> ActorRef<M> {
	let system = ActorSystem::testing(Clock::Real);
	let handle = system.spawn_flow("stopped", Idle(PhantomData));
	let actor_ref = handle.actor_ref().clone();
	system.shutdown();
	handle.join().unwrap();
	actor_ref
}

struct NoCommitLog;

impl CommitLog for NoCommitLog {
	fn read(&self, _: (CommitVersion, Lsn), _: CommitVersion, _: ByteSize) -> Result<Loaded, ValueError> {
		unreachable!("the supervisor under test never starts a flow")
	}
}

impl CommitFloor for NoCommitLog {
	fn position(&self) -> Option<Lsn> {
		None
	}

	fn advance(&self, _: Lsn) {}
}

fn supervisor_with_stopped_helpers(t: &TestEngine) -> TestHarness<FlowSupervisor> {
	// The queue starts at the newest commit, so a supervisor at version 0 is behind it and must ask the loader.
	let engine = t.inner().clone();
	let queue = CommitQueue::new(
		ByteSize::from_bytes(u64::MAX),
		true,
		engine.done_until(),
		LOOKUP_TRACKER_ENTRIES_TESTING as usize,
		Clock::Real,
	);
	let queue_position = queue.position("flow");
	let substrate = FlowSubstrate::with_dictionary(
		engine.dictionary_allocators(),
		engine.operator_state(),
		engine.write_tracker(),
	);
	TestHarness::new(FlowSupervisor::new(FlowSupervisorParams {
		view_lineage: engine.view_lineage(),
		engine,
		committers: Vec::new(),
		terminal_committers: Vec::new(),
		queue,
		queue_position,
		evictor: stopped_actor(),
		loader: stopped_actor(),
		scanner: stopped_actor(),
		log: Arc::new(NoCommitLog),
		log_floor: Arc::new(NoCommitLog),
		control: PullLimit::new(),
		polled_through: ReaderPosition::default(),
		tracker: ObjectVersionTracker::new(),
		flow_tracker: FlowPositionTracker::new(),
		health: FlowHealthRegistry::new(),
		custom_operators: CustomOperators::default(),
		substrate,
		operator_metrics: OperatorMetricsRegistry::new(),
		clock: Clock::Real,
		spawner: t.actor_system().spawner(),
		pull_batch_bytes: ByteSize::from_bytes(u64::MAX),
		load_batch_bytes: ByteSize::from_bytes(u64::MAX),
		checkpoint_lag: 1,
		checkpoint_max_age: Duration::from_milliseconds(0).unwrap(),
		output_watermark_persist: Duration::from_seconds(3_600).unwrap(),
		markers: None,
	}))
}

fn engine_with_commits() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { id: int32 }");
	t
}

#[test]
fn a_shutdown_that_stops_the_evictor_first_never_crashes_the_supervisor() {
	// Shutdown stops every flow actor at once, so the supervisor may still finish a message after the evictor is
	// gone; a panic here aborts a process that was only shutting down.
	let t = engine_with_commits();
	let mut supervisor = supervisor_with_stopped_helpers(&t);
	supervisor.cancel();
	supervisor.send(FlowSupervisorMessage::CheckStalls);
	assert_eq!(supervisor.process_all(), [Directive::Continue]);
}

#[test]
fn a_shutdown_that_stops_the_loader_first_never_crashes_the_supervisor() {
	let t = engine_with_commits();
	let mut supervisor = supervisor_with_stopped_helpers(&t);
	supervisor.cancel();
	supervisor.send(FlowSupervisorMessage::Wake);
	assert_eq!(supervisor.process_all(), [Directive::Continue]);
	assert!(supervisor.state().loading, "the wake must have asked the loader, otherwise this proves nothing");
}

#[test]
#[should_panic(expected = "because the evictor is stopped")]
fn an_evictor_lost_while_running_stops_the_supervisor() {
	// Without its evictor a running database keeps every commit in memory, so this must never pass quietly.
	let t = engine_with_commits();
	let mut supervisor = supervisor_with_stopped_helpers(&t);
	supervisor.send(FlowSupervisorMessage::CheckStalls);
	supervisor.process_all();
}

#[test]
#[should_panic(expected = "but the commit loader is stopped")]
fn a_loader_lost_while_running_stops_the_supervisor() {
	// Without its loader a supervisor that is behind never catches up, so every flow would silently stand still.
	let t = engine_with_commits();
	let mut supervisor = supervisor_with_stopped_helpers(&t);
	supervisor.send(FlowSupervisorMessage::Wake);
	supervisor.process_all();
}
