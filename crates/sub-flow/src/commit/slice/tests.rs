// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::row::{
	shape::{RowFamily, RowShape, RowShapeField},
	view::Row,
};
use reifydb_model::{
	common::{ChangeVersion, SourceVersion},
	interface::{
		catalog::{
			flow::OperatorId,
			id::object::{TableId, ViewId},
		},
		change::Diff,
	},
};
use reifydb_testing::{
	flow::rows::{layout_of, rows_of},
	sdk::builders::{TestChangeBuilder, TestRowBuilder},
};
use reifydb_value::value::{Value, datetime::DateTime, value_type::ValueType};
use smallvec::smallvec;

use super::*;

const PRODUCER: ObjectId = ObjectId::View(ViewId(9));
const OWED_SEAL_SPAN_MS: i64 = 1_000;
const OWED_ROW_MS: i64 = 10_000;

fn change(origin: ChangeOrigin, version: u64) -> Change {
	Change {
		origin,
		version: ChangeVersion::from(CommitVersion(version)),
		diffs: smallvec![Diff::Insert {
			post: rows_of(&layout_of(&[]), Vec::new()).into(),
			origin: None,
		}],
		changed_at: DateTime::default(),
	}
}

#[test]
fn object_changes_match_source_objects() {
	let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId::persistent(1))].into_iter().collect();
	let lifted = vec![
		change(ChangeOrigin::Object(ObjectId::Table(TableId::persistent(1))), 5),
		change(ChangeOrigin::Object(ObjectId::Table(TableId::persistent(2))), 5),
		change(ChangeOrigin::Object(ObjectId::View(ViewId(9))), 5),
	];

	let out = retain_relevant(lifted, &sources, None);

	assert_eq!(out.len(), 1);
	assert_eq!(out[0].origin, ChangeOrigin::Object(ObjectId::Table(TableId::persistent(1))));
}

#[test]
fn flow_origin_changes_always_included() {
	let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId::persistent(1))].into_iter().collect();

	let out = retain_relevant(vec![change(ChangeOrigin::Flow(OperatorId(42)), 5)], &sources, None);

	assert_eq!(out.len(), 1);
	assert!(matches!(out[0].origin, ChangeOrigin::Flow(OperatorId(42))));
}

#[test]
fn unrelated_object_changes_excluded() {
	let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId::persistent(1))].into_iter().collect();
	let lifted = vec![
		change(ChangeOrigin::Object(ObjectId::Table(TableId::persistent(2))), 5),
		change(ChangeOrigin::Object(ObjectId::View(ViewId(3))), 6),
	];

	let out = retain_relevant(lifted, &sources, None);

	assert!(out.is_empty());
}

#[test]
fn completeness_changes_survive_a_source_set_that_excludes_them() {
	let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId::persistent(1))].into_iter().collect();
	assert!(
		!sources.contains(&COMPLETENESS_OBJECT),
		"the fixture must exclude the completeness table or nothing is proven"
	);
	let lifted = vec![
		change(ChangeOrigin::Object(COMPLETENESS_OBJECT), 5),
		change(ChangeOrigin::Object(ObjectId::Table(TableId::persistent(2))), 5),
	];

	let out = retain_relevant(lifted, &sources, None);

	assert!(
		out.iter().any(|c| matches!(c.origin, ChangeOrigin::Object(o) if o == COMPLETENESS_OBJECT)),
		"the completeness change must survive a source set that excludes it"
	);
	assert_eq!(out.len(), 1, "the unrelated table must still be filtered out");
}

#[test]
fn changes_gathered_across_multiple_commit_log_entries_in_order() {
	let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId::persistent(1))].into_iter().collect();
	let lifted = vec![
		change(ChangeOrigin::Object(ObjectId::Table(TableId::persistent(1))), 5),
		change(ChangeOrigin::Object(ObjectId::Table(TableId::persistent(1))), 7),
	];

	let out = retain_relevant(lifted, &sources, None);

	assert_eq!(out.len(), 2);
	assert_eq!(out[0].version, ChangeVersion::from(CommitVersion(5)));
	assert_eq!(out[1].version, ChangeVersion::from(CommitVersion(7)));
}

fn completeness_batch(objects: &[u64]) -> Arc<[Row]> {
	let shape = RowShape::new(
		RowFamily::Table,
		vec![
			RowShapeField::of("object_id", ValueType::Uint64),
			RowShapeField::of("complete_through", ValueType::DateTime),
		],
	);
	let change = objects
		.iter()
		.enumerate()
		.fold(TestChangeBuilder::new(), |builder, (index, o)| {
			builder.insert(TestRowBuilder::new(index as u64 + 1, DateTime::default())
				.with_shape(shape.clone())
				.with_values(vec![Value::Uint64(*o), Value::DateTime(DateTime::default())])
				.build())
		})
		.build();
	change.diffs[0].post().expect("the builder emits one insert").clone()
}

fn completeness_change(objects: &[u64]) -> Change {
	Change {
		origin: ChangeOrigin::Object(COMPLETENESS_OBJECT),
		version: ChangeVersion::from(CommitVersion(5)),
		diffs: smallvec![Diff::insert(completeness_batch(objects))],
		changed_at: DateTime::default(),
	}
}

#[test]
fn an_assertion_outside_the_upstream_closure_does_not_wake_the_flow() {
	let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId::persistent(1))].into_iter().collect();
	let admitted: BTreeSet<u64> = [1].into_iter().collect();

	let out = retain_relevant(vec![completeness_change(&[77])], &sources, Some(&admitted));

	assert!(out.is_empty(), "an assertion by an unrelated object must leave the slice empty");
}

#[test]
fn an_assertion_inside_the_upstream_closure_still_wakes_the_flow() {
	let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId::persistent(1))].into_iter().collect();
	let admitted: BTreeSet<u64> = [1].into_iter().collect();

	let out = retain_relevant(vec![completeness_change(&[1])], &sources, Some(&admitted));

	assert_eq!(out.len(), 1, "an ancestor's assertion must survive the filter");
}

#[test]
fn one_admitted_object_among_many_wakes_the_flow() {
	let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId::persistent(1))].into_iter().collect();
	let admitted: BTreeSet<u64> = [3].into_iter().collect();

	let out = retain_relevant(vec![completeness_change(&[77, 88, 3, 99])], &sources, Some(&admitted));

	assert_eq!(out.len(), 1, "a single ancestor among unrelated assertions must still wake the flow");
}

#[test]
fn an_absent_admission_set_keeps_the_unconditional_wake() {
	let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId::persistent(1))].into_iter().collect();

	let out = retain_relevant(vec![completeness_change(&[77])], &sources, None);

	assert_eq!(out.len(), 1, "no admission set must mean admit, not reject");
}

#[test]
fn a_retracted_assertion_carries_no_post_image_and_wakes_nothing() {
	let sources: BTreeSet<ObjectId> = [ObjectId::Table(TableId::persistent(1))].into_iter().collect();
	let admitted: BTreeSet<u64> = [1].into_iter().collect();
	let pre = completeness_batch(&[1]);
	let retraction = Change {
		origin: ChangeOrigin::Object(COMPLETENESS_OBJECT),
		version: ChangeVersion::from(CommitVersion(5)),
		diffs: smallvec![Diff::remove(pre)],
		changed_at: DateTime::default(),
	};

	let out = retain_relevant(vec![retraction], &sources, Some(&admitted));

	assert!(out.is_empty(), "a retraction asserts nothing and must not wake the flow");
}

use std::{
	collections::HashSet,
	fmt::Debug,
	slice::from_ref,
	sync::{
		Arc, Mutex, OnceLock,
		atomic::{AtomicUsize, Ordering},
		mpsc,
	},
	thread::{ThreadId, current, sleep},
};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	commit::{
		queue::{CommitPull, CommitQueue},
		tracker::WriteTracker,
	},
	interface::commit::FlowWal,
	marker::{LatencyReader, Marker, MarkerEntry, MarkerSink},
	util::ioc::IocContainer,
	wal::sync::WalMode,
};
use reifydb_engine_impl::engine::EngineInternals;
use reifydb_flow::txn::FlowGet;
use reifydb_flow_async::{
	engine::output_watermark_hold::OutputWatermarkHold,
	operator::{
		HostOperator, OperatorOutput, host::HostContext, metrics::OperatorMetricsRegistry,
		provider::EmptyOperatorProvider,
	},
	transaction::{
		read::{ReadFrom, read_from},
		source_watermark::SourceWatermarks,
		substrate::FlowSubstrate,
	},
};
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	actors::pending::PendingWrite,
	commit::position::ReaderPosition,
	common::TimeDomain,
	flow::{
		dag::FlowDag,
		operator::{FlowNode, OperatorDef},
	},
	interface::{
		catalog::{flow::FlowEdge, id::buffer::SeriesId},
		change::Change,
		flow::OperatorCapability,
	},
	key::{
		operator::state::{KeyspaceId, OperatorStateKey, group::GroupId},
		tag::KeyTag,
	},
	state::timer::TimerKind,
};
use reifydb_runtime::context::{RuntimeContext, clock::Instant, spawner::Spawner, transaction::TransactionContext};
use reifydb_testing::{engine::TestEngine, prelude::*};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	byte_size::ByteSize,
	error::ValueError,
	factory::time::at_millis,
	value::{duration::Duration, identity::IdentityId},
};
use tracing::{
	Event, Metadata, Subscriber,
	field::{Field, Visit},
	span::{Attributes, Id, Record},
	subscriber::set_global_default,
};

use crate::{
	commit::{
		committer::{Committer, CommitterActor, CommitterHandle, CommitterMessage, produced_output},
		quiescence::FlowMaterialization,
		tests::persist,
	},
	discovery::routing,
	marker::MarkerPlane,
	progress::tracker::FlowPositionTracker,
};

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn spawn_committer(engine: &StandardEngine) -> CommitterHandle {
	let committer = Committer::new(
		engine.clone(),
		FlowPositionTracker::new(),
		FlowMaterialization::new(ReaderPosition::new(), FlowPositionTracker::new()),
		engine.operator_state(),
	);
	engine.spawner().spawn_flow("slice-test-committer", CommitterActor::new(committer))
}

fn commit(te: &TestEngine, committer: &CommitterHandle, slice: FlowSlice) -> CommitVersion {
	let (sender, receiver) = mpsc::channel();
	let sent = committer
		.actor_ref()
		.send(CommitterMessage::Slice {
			slice,
			reply: Box::new(move |result| {
				let _ = sender.send(result);
			}),
		})
		.is_ok();
	assert!(sent, "the committer must accept the slice");
	te.actor_system().await_message(&receiver, "slice reply timed out").expect("commit slice")
}

fn commit_queue(engine: &StandardEngine) -> CommitQueue {
	engine.ioc().resolve::<CommitQueue>().expect("test harness must register the commit queue")
}

fn checkpoint_at(version: u64) -> FlowCheckpoint {
	FlowCheckpoint {
		version: CommitVersion(version),
		lsn: Lsn::new(version + 1_000),
		head: None,
	}
}

fn checkpoint_versions(slice: &FlowSlice) -> Vec<(FlowId, CommitVersion)> {
	slice.checkpoints.iter().map(|(flow, checkpoint)| (*flow, checkpoint.version)).collect()
}

fn view_row_count(te: &TestEngine, rql: &str) -> usize {
	te.query(rql).first().map(|f| f.row_count()).unwrap_or(0)
}

#[allow(clippy::too_many_arguments)]
fn pull_step(
	engine: &StandardEngine,
	computer: &SliceComputer,
	flow_engine: &mut FlowEngineInner,
	cursor: SliceCursor,
	config: &SliceConfig,
) -> Option<SliceStep> {
	let safe = commit_queue(engine).released_through().min(engine.done_until());
	if safe <= cursor.cursor {
		return None;
	}
	let CommitPull::Hit {
		entries: items,
		advance_to,
		more,
	} = (match commit_queue(engine).pull(cursor.cursor, safe, ByteSize::from_bytes(u64::MAX)) {
		CommitPull::Behind {
			..
		} => {
			let loaded = engine
				.ioc()
				.resolve::<FlowWal>()
				.expect("test harness must register the flow wal")
				.log
				.read((cursor.cursor, Lsn::new(0)), safe, ByteSize::from_bytes(u64::MAX))
				.expect("the commit log reads the range below the queue");
			CommitPull::Hit {
				entries: loaded.entries,
				advance_to: loaded.advance_to,
				more: loaded.more,
			}
		}
		hit => hit,
	})
	else {
		unreachable!("a behind pull is loaded from the commit log above");
	};
	Some(computer
		.compute_pulled(flow_engine, &items, cursor, advance_to, more, config, &mut None)
		.expect("compute_pulled"))
}

fn build_flow_engine(engine: &StandardEngine) -> FlowEngineInner {
	FlowEngineInner::new(
		engine.catalog(),
		engine.executor().routines.clone(),
		RuntimeContext::builder(Spawner::inline()).clock(engine.clock().clone()).build(),
		Arc::new(EmptyOperatorProvider),
		FlowSubstrate::with_dictionary(
			engine.dictionary_allocators(),
			engine.operator_state(),
			WriteTracker::detached(),
		),
		OperatorMetricsRegistry::new(),
	)
}

fn seeding_txn(engine: &StandardEngine, flow_engine: &FlowEngineInner, version: CommitVersion) -> DeferredTransaction {
	let (_current, lease) = engine.acquire_current_snapshot_lease().unwrap();
	let mut query =
		engine.multi().begin_query_at_version(engine.multi().generate_transaction_id(), &lease).unwrap();
	let state_query =
		engine.multi().begin_query_at_version(engine.multi().generate_transaction_id(), &lease).unwrap();
	query.read_as_of_version_inclusive(version);

	DeferredTransaction::new(DeferredParams {
		ctx: system_ctx(),
		version,
		pending: Pending::new(),
		query: Some(query),
		state_query: Some(state_query),
		catalog: engine.catalog(),
		interceptors: engine.create_interceptors(),
		clock: engine.clock().clone(),
		substrate: flow_engine.substrate().clone(),
		lookup: None,
	})
}

#[test]
fn a_quiet_flow_still_holds_a_output_watermark_from_state_restored_before_any_change_arrives() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let mut flow_engine = build_flow_engine(&engine);
	let flow = FlowId(1);
	let version = CommitVersion(5);

	let mut builder = FlowDag::builder(flow);
	builder.add_node(FlowNode::new(
		OperatorId(1),
		OperatorDef::SourceSeries {
			series: SeriesId::persistent(1),
			time_domain: TimeDomain::Event,
		},
	));
	builder.add_node(FlowNode::new(
		OperatorId(3),
		OperatorDef::SinkTableView {
			view: ViewId(3),
		},
	));
	builder.add_edge(FlowEdge::new(1, builder.id(), OperatorId(1), OperatorId(3))).unwrap();
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	flow_engine.register_flow_dag(&mut Transaction::Query(&mut registering), builder.build()).unwrap();
	flow_engine.add_sink(flow, OperatorId(3), ObjectId::View(ViewId(3)));

	let mut seed = seeding_txn(&engine, &flow_engine, version);
	SourceWatermarks::advance(OperatorId(1), &mut seed, at_millis(30_000)).unwrap();

	let seeded = seed.take_pending();
	persist(&engine.operator_state(), &seeded);

	let computer = SliceComputer::new(engine.clone());
	let (held, _) = computer.resolved_holds(&mut flow_engine, flow, version).unwrap();

	assert_eq!(
		held,
		vec![OutputWatermarkHold {
			object: ObjectId::View(ViewId(3)),
			output_watermark: at_millis(30_000)
		}],
		"resolved_holds must read the seeded output watermark through the shared substrate"
	);
}

#[test]
fn skip_or_checkpoint_persists_only_beyond_checkpoint_lag() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let mut flow_engine = build_flow_engine(&engine);
	let computer = SliceComputer::new(engine.clone());
	let config = SliceConfig {
		checkpoint_lag: 10,
	};

	match computer
		.skip_or_checkpoint(&mut flow_engine, FlowId(7), checkpoint_at(25), CommitVersion(15), false, &config)
		.unwrap()
	{
		SliceStep::Skip {
			advance_to,
			more,
			holds: _,
			..
		} => {
			assert_eq!(advance_to, CommitVersion(25));
			assert!(!more);
		}
		_ => panic!("an advance of exactly checkpoint_lag must stay in memory, not commit"),
	}

	match computer
		.skip_or_checkpoint(&mut flow_engine, FlowId(7), checkpoint_at(26), CommitVersion(15), true, &config)
		.unwrap()
	{
		SliceStep::Commit {
			slice,
			advance_to,
			more,
			holds: _,
			..
		} => {
			assert_eq!(advance_to, CommitVersion(26));
			assert!(more);
			assert_eq!(slice.checkpoints, vec![(FlowId(7), checkpoint_at(26))]);
			assert!(
				slice.combined.iter_sorted().next().is_none(),
				"a checkpoint-only slice must carry no data writes"
			);
		}
		_ => panic!("an advance beyond checkpoint_lag must persist a durable checkpoint - commit log \
			 compaction is gated on the minimum durable checkpoint across flows"),
	}
}

#[test]
fn deferred_view_materializes_through_slice_step() {
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	te.admin("CREATE NAMESPACE app");
	te.admin("CREATE TABLE app::t { id: int32, val: int32 }");
	te.admin("CREATE DEFERRED VIEW app::v { id: int32, val: int32 } AS { FROM app::t MAP { id, val } }");
	te.command("INSERT app::t [{id: 1, val: 10}, {id: 2, val: 20}, {id: 3, val: 30}]");

	let engine = te.inner().clone();
	let mut query = engine.begin_query(IdentityId::system()).expect("query");
	let flows = engine.catalog().list_flows_all(&mut Transaction::Query(&mut query)).expect("list flows");
	let flow_id = flows.first().expect("one flow").id;
	drop(query);

	let mut flow_engine = build_flow_engine(&engine);
	{
		let mut txn = engine.begin_command(IdentityId::system()).expect("command");
		let flow =
			engine.catalog().get_flow_dag(&mut Transaction::Command(&mut txn), flow_id).expect("load flow");
		flow_engine.register(&mut txn, flow).expect("register");
		txn.rollback().expect("rollback registration probe");
	}

	let source_objects = {
		let graph = flow_engine.get_dependency_graph();
		let registered = |f: FlowId| f == flow_id;
		let view_kind = |vid| engine.catalog().cache().find_view(vid).map(|v| v.kind());
		routing::flow_source_objects(&graph, flow_id, &registered, &view_kind)
	};

	let computer = SliceComputer::new(engine.clone());
	let committer = spawn_committer(&engine);
	let config = SliceConfig {
		checkpoint_lag: 10_000,
	};

	let mut cursor = CommitVersion(0);
	let mut durable = CommitVersion(0);
	let mut committed_any = false;

	for _ in 0..400 {
		match pull_step(
			&engine,
			&computer,
			&mut flow_engine,
			SliceCursor {
				flow_id,
				source_objects: &source_objects,
				completeness_objects: None,
				cursor,
				lsn: Lsn::new(0),
				released: (CommitVersion(0), Lsn::new(0)),
				durable_cursor: durable,
				fold_shape: FoldShape::PerSource,
			},
			&config,
		) {
			Some(SliceStep::Commit {
				slice,
				advance_to,
				..
			}) => {
				commit(&te, &committer, slice);
				cursor = advance_to;
				durable = advance_to;
				committed_any = true;
			}
			Some(SliceStep::Skip {
				advance_to,
				..
			}) => {
				cursor = advance_to;
			}
			None => {
				if view_row_count(&te, "FROM app::v") == 3 {
					break;
				}
				sleep(Duration::from_milliseconds_const(5).to_std());
			}
		}
	}

	assert!(committed_any, "expected at least one slice to commit view rows");
	let result_sets = te.query("FROM app::v");
	assert_eq!(
		result_sets.first().map(|f| f.row_count()).unwrap_or(0),
		3,
		"deferred view should materialize all three source rows"
	);
}

#[test]
fn pinned_slice_reads_prior_commit_from_the_store() {
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	te.admin("CREATE NAMESPACE app");
	te.admin("CREATE TABLE app::t { id: int32, val: int32 }");
	te.admin("CREATE DEFERRED VIEW app::v { id: int32, val: int32 } AS { FROM app::t MAP { id, val } }");
	te.command("INSERT app::t [{id: 1, val: 10}, {id: 2, val: 20}]");

	let engine = te.inner().clone();
	let mut query = engine.begin_query(IdentityId::system()).expect("query");
	let flows = engine.catalog().list_flows_all(&mut Transaction::Query(&mut query)).expect("list flows");
	let flow_id = flows.first().expect("one flow").id;
	drop(query);

	let mut flow_engine = build_flow_engine(&engine);
	{
		let mut txn = engine.begin_command(IdentityId::system()).expect("command");
		let flow =
			engine.catalog().get_flow_dag(&mut Transaction::Command(&mut txn), flow_id).expect("load flow");
		flow_engine.register(&mut txn, flow).expect("register");
		txn.rollback().expect("rollback registration probe");
	}

	let source_objects = {
		let graph = flow_engine.get_dependency_graph();
		let registered = |f: FlowId| f == flow_id;
		let view_kind = |vid| engine.catalog().cache().find_view(vid).map(|v| v.kind());
		routing::flow_source_objects(&graph, flow_id, &registered, &view_kind)
	};

	let computer = SliceComputer::new(engine.clone());
	let committer = spawn_committer(&engine);
	let config = SliceConfig {
		checkpoint_lag: 10_000,
	};

	let mut cursor = CommitVersion(0);

	for _ in 0..400 {
		match pull_step(
			&engine,
			&computer,
			&mut flow_engine,
			SliceCursor {
				flow_id,
				source_objects: &source_objects,
				completeness_objects: None,
				cursor,
				lsn: Lsn::new(0),
				released: (CommitVersion(0), Lsn::new(0)),
				durable_cursor: cursor,
				fold_shape: FoldShape::PerSource,
			},
			&config,
		) {
			Some(SliceStep::Commit {
				slice,
				advance_to,
				..
			}) => {
				te.command("INSERT app::t [{id: 3, val: 30}]");
				let row_keys: Vec<_> = slice
					.combined
					.iter_sorted()
					.filter(|(k, w)| {
						matches!(KeyTag::of(k), Some(KeyTag::Row))
							&& matches!(w, PendingWrite::Set(_))
					})
					.map(|(k, _)| k.clone())
					.collect();
				assert!(!row_keys.is_empty(), "the slice must have produced view rows");
				let commit_version = commit(&te, &committer, slice);
				assert!(
					commit_version.0 > advance_to.0 + 1,
					"the slice output must commit beyond the read window pinned at chunk_end"
				);

				let mut pinned = DeferredTransaction::new(DeferredParams {
					ctx: system_ctx(),
					version: advance_to,
					pending: Pending::new(),
					query: Some(engine
						.multi()
						.begin_query(engine.multi().generate_transaction_id())
						.unwrap()),
					state_query: Some(engine
						.multi()
						.begin_query(engine.multi().generate_transaction_id())
						.unwrap()),
					catalog: engine.catalog(),
					interceptors: engine.create_interceptors(),
					clock: engine.clock().clone(),
					substrate: flow_engine.substrate().clone(),
					lookup: None,
				});
				for key in &row_keys {
					assert!(
						pinned.get(from_ref(key)).unwrap().pop().flatten().is_some(),
						"a txn pinned below the flow's commit version must read the flow's own rows from the store"
					);
				}
				return;
			}
			Some(SliceStep::Skip {
				advance_to,
				..
			}) => {
				cursor = advance_to;
			}
			None => {
				sleep(Duration::from_milliseconds_const(5).to_std());
			}
		}
	}
	panic!("no slice committed within the budget");
}

#[test]
fn a_flow_never_commits_a_key_it_would_later_read_through_the_pinned_query() {
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	te.admin("CREATE NAMESPACE app");
	te.admin("CREATE TABLE app::t { id: int32, g: int32, ts: datetime } with { time: event(ts) }");
	te.admin("CREATE DEFERRED VIEW app::v { g: int32, total: int64 } \
		 AS { FROM app::t AGGREGATE { total: math::count(id) } BY { g } }");
	te.command(
		r#"INSERT app::t [{id: 1, g: 1, ts: "1970-01-01T00:00:00Z"},
		                   {id: 2, g: 1, ts: "1970-01-01T00:01:00Z"},
		                   {id: 3, g: 2, ts: "1970-01-01T00:02:00Z"}]"#,
	);

	let engine = te.inner().clone();
	let mut query = engine.begin_query(IdentityId::system()).expect("query");
	let flows = engine.catalog().list_flows_all(&mut Transaction::Query(&mut query)).expect("list flows");
	let flow_id = flows.first().expect("one flow").id;
	drop(query);

	let mut flow_engine = build_flow_engine(&engine);
	{
		let mut txn = engine.begin_command(IdentityId::system()).expect("command");
		let flow =
			engine.catalog().get_flow_dag(&mut Transaction::Command(&mut txn), flow_id).expect("load flow");
		flow_engine.register(&mut txn, flow).expect("register");
		txn.rollback().expect("rollback registration probe");
	}

	let source_objects = {
		let graph = flow_engine.get_dependency_graph();
		let registered = |f: FlowId| f == flow_id;
		let view_kind = |vid| engine.catalog().cache().find_view(vid).map(|v| v.kind());
		routing::flow_source_objects(&graph, flow_id, &registered, &view_kind)
	};

	let computer = SliceComputer::new(engine.clone());
	let committer = spawn_committer(&engine);
	let config = SliceConfig {
		checkpoint_lag: 10_000,
	};

	let mut cursor = CommitVersion(0);
	let mut durable = CommitVersion(0);
	let mut committed_kinds: HashSet<Option<KeyTag>> = HashSet::new();
	let mut stale_reads: HashSet<Option<KeyTag>> = HashSet::new();

	for _ in 0..400 {
		match pull_step(
			&engine,
			&computer,
			&mut flow_engine,
			SliceCursor {
				flow_id,
				source_objects: &source_objects,
				completeness_objects: None,
				cursor,
				lsn: Lsn::new(0),
				released: (CommitVersion(0), Lsn::new(0)),
				durable_cursor: durable,
				fold_shape: FoldShape::PerSource,
			},
			&config,
		) {
			Some(SliceStep::Commit {
				slice,
				advance_to,
				..
			}) => {
				let mut live_keys = Vec::new();
				for (key, write) in slice.combined.iter_sorted() {
					committed_kinds.insert(KeyTag::of(key));
					if read_from(key) == ReadFrom::Query {
						stale_reads.insert(KeyTag::of(key));
					}
					if matches!(write, PendingWrite::Set(_)) {
						live_keys.push(key.clone());
					}
				}
				commit(&te, &committer, slice);

				let mut pinned = DeferredTransaction::new(DeferredParams {
					ctx: system_ctx(),
					version: advance_to,
					pending: Pending::new(),
					query: Some(engine
						.multi()
						.begin_query(engine.multi().generate_transaction_id())
						.unwrap()),
					state_query: Some(engine
						.multi()
						.begin_query(engine.multi().generate_transaction_id())
						.unwrap()),
					catalog: engine.catalog(),
					interceptors: engine.create_interceptors(),
					clock: engine.clock().clone(),
					substrate: flow_engine.substrate().clone(),
					lookup: None,
				});
				for key in &live_keys {
					assert!(
						pinned.get(from_ref(key)).unwrap().pop().flatten().is_some(),
						"{:?} must resolve from the store with no pending writes",
						KeyTag::of(key)
					);
				}

				cursor = advance_to;
				durable = advance_to;
			}
			Some(SliceStep::Skip {
				advance_to,
				..
			}) => {
				cursor = advance_to;
			}
			None => {
				if view_row_count(&te, "FROM app::v") == 2 {
					break;
				}
				sleep(Duration::from_milliseconds_const(5).to_std());
			}
		}
	}

	assert_eq!(view_row_count(&te, "FROM app::v"), 2, "the aggregate never materialized its two groups");

	assert!(
		committed_kinds.contains(&Some(KeyTag::OperatorState)),
		"expected the aggregate to commit operator state, saw only {committed_kinds:?}"
	);
	assert!(
		committed_kinds.contains(&Some(KeyTag::Row)),
		"expected the aggregate to commit view rows, saw only {committed_kinds:?}"
	);

	assert!(
		stale_reads.is_empty(),
		"a flow committed keys that it would read back through the version-pinned query: {stale_reads:?}. \
		 Those reads cannot see the flow's own commit, so the flow reads stale state for them"
	);
}
#[test]
fn a_step_whose_operators_emit_nothing_skips_the_commit_until_the_checkpoint_is_due() {
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	te.admin("CREATE NAMESPACE app");
	te.admin("CREATE TABLE app::t { id: int32, val: int32 }");
	te.admin(
		"CREATE DEFERRED VIEW app::v { id: int32, val: int32 } AS { FROM app::t FILTER { val > 100 } MAP { id, val } }",
	);
	te.command("INSERT app::t [{id: 1, val: 10}, {id: 2, val: 20}]");
	let inserted = te.inner().done_until();

	let engine = te.inner().clone();
	let mut query = engine.begin_query(IdentityId::system()).expect("query");
	let flows = engine.catalog().list_flows_all(&mut Transaction::Query(&mut query)).expect("list flows");
	let flow_id = flows.first().expect("one flow").id;
	drop(query);

	let mut flow_engine = build_flow_engine(&engine);
	{
		let mut txn = engine.begin_command(IdentityId::system()).expect("command");
		let flow =
			engine.catalog().get_flow_dag(&mut Transaction::Command(&mut txn), flow_id).expect("load flow");
		flow_engine.register(&mut txn, flow).expect("register");
		txn.rollback().expect("rollback registration probe");
	}

	let source_objects = {
		let graph = flow_engine.get_dependency_graph();
		let registered = |f: FlowId| f == flow_id;
		let view_kind = |vid| engine.catalog().cache().find_view(vid).map(|v| v.kind());
		routing::flow_source_objects(&graph, flow_id, &registered, &view_kind)
	};

	let computer = SliceComputer::new(engine.clone());
	let far = SliceConfig {
		checkpoint_lag: 10_000,
	};

	let mut cursor = CommitVersion(0);
	for _ in 0..400 {
		if cursor >= inserted {
			break;
		}
		match pull_step(
			&engine,
			&computer,
			&mut flow_engine,
			SliceCursor {
				flow_id,
				source_objects: &source_objects,
				completeness_objects: None,
				cursor,
				lsn: Lsn::new(0),
				released: (CommitVersion(0), Lsn::new(0)),
				durable_cursor: CommitVersion(0),
				fold_shape: FoldShape::PerSource,
			},
			&far,
		) {
			Some(SliceStep::Commit {
				slice,
				..
			}) => panic!(
				"a step with no writes and no view changes committed {} writes with emitted {} \
				 while the checkpoint was not due",
				slice.combined.len(),
				slice.emitted
			),
			Some(SliceStep::Skip {
				advance_to,
				..
			}) => cursor = advance_to,
			None => sleep(Duration::from_milliseconds_const(5).to_std()),
		}
	}
	assert!(cursor >= inserted, "the flow never stepped past the filtered insert at {inserted:?}");

	let due = SliceConfig {
		checkpoint_lag: 0,
	};
	match pull_step(
		&engine,
		&computer,
		&mut flow_engine,
		SliceCursor {
			flow_id,
			source_objects: &source_objects,
			completeness_objects: None,
			cursor: CommitVersion(0),
			lsn: Lsn::new(0),
			released: (CommitVersion(0), Lsn::new(0)),
			durable_cursor: CommitVersion(0),
			fold_shape: FoldShape::PerSource,
		},
		&due,
	) {
		Some(SliceStep::Commit {
			slice,
			advance_to,
			..
		}) => {
			assert_eq!(checkpoint_versions(&slice), vec![(flow_id, advance_to)]);
			assert!(slice.combined.is_empty(), "the filtered step must carry only its checkpoint");
		}
		Some(SliceStep::Skip {
			advance_to,
			..
		}) => panic!(
			"a step past the checkpoint lag skipped to {advance_to:?} without persisting its checkpoint"
		),
		None => panic!("the insert was already visible, so the replay from zero must produce a step"),
	}
	assert_eq!(view_row_count(&te, "FROM app::v"), 0);
}

#[test]
fn a_watermark_advanced_in_a_skipped_step_is_committed_with_the_next_producing_step() {
	// A watermark-only step skips its commit, so the advance must ride along with the next commit or it is lost.
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	te.admin("CREATE NAMESPACE app");
	te.admin("CREATE TABLE app::t { id: int32, val: int32 }");
	te.admin(
		"CREATE DEFERRED VIEW app::v { id: int32, val: int32 } AS { FROM app::t FILTER { val > 100 } MAP { id, val } }",
	);
	te.command("INSERT app::t [{id: 1, val: 10}, {id: 2, val: 20}]");
	let filtered = te.inner().done_until();
	let (flow_id, mut flow_engine, source_objects) = one_view_flow(&te);
	let engine = te.inner().clone();
	let source = {
		let mut query = engine.begin_query(IdentityId::system()).expect("query");
		let dag =
			engine.catalog().get_flow_dag(&mut Transaction::Query(&mut query), flow_id).expect("load flow");
		*dag.topological_order().first().expect("the flow has a source")
	};
	let watermark = OperatorStateKey::encoded(source, GroupId::ROOT, KeyspaceId::SOURCE_WATERMARK, []);
	let computer = SliceComputer::new(engine.clone());
	let far = SliceConfig {
		checkpoint_lag: 10_000,
	};
	let cursor_at = |cursor| SliceCursor {
		flow_id,
		source_objects: &source_objects,
		completeness_objects: None,
		cursor,
		lsn: Lsn::new(0),
		released: (CommitVersion(0), Lsn::new(0)),
		durable_cursor: CommitVersion(0),
		fold_shape: FoldShape::PerSource,
	};

	let mut cursor = CommitVersion(0);
	let mut skipped = false;
	for _ in 0..400 {
		if cursor >= filtered {
			break;
		}
		match pull_step(&engine, &computer, &mut flow_engine, cursor_at(cursor), &far) {
			Some(SliceStep::Skip {
				advance_to,
				..
			}) => {
				flow_engine.accept_source_watermarks(false);
				skipped = true;
				cursor = advance_to;
			}
			Some(SliceStep::Commit {
				slice,
				..
			}) => panic!("a watermark-only step must skip, but committed {} writes", slice.combined.len()),
			None => sleep(Duration::from_milliseconds_const(5).to_std()),
		}
	}
	assert!(skipped, "the filtered insert must have been skipped, or the carry below proves nothing");

	te.command("INSERT app::t [{id: 3, val: 500}]");
	for _ in 0..400 {
		match pull_step(&engine, &computer, &mut flow_engine, cursor_at(cursor), &far) {
			Some(SliceStep::Commit {
				slice,
				..
			}) => {
				assert!(
					slice.combined.contains_key(&watermark),
					"the producing commit must carry the source watermark the skipped step advanced"
				);
				return;
			}
			Some(SliceStep::Skip {
				advance_to,
				..
			}) => cursor = advance_to,
			None => sleep(Duration::from_milliseconds_const(5).to_std()),
		}
	}
	panic!("the passing insert never produced a commit");
}

fn one_view_flow(te: &TestEngine) -> (FlowId, FlowEngineInner, BTreeSet<ObjectId>) {
	let engine = te.inner().clone();
	let mut query = engine.begin_query(IdentityId::system()).expect("query");
	let flows = engine.catalog().list_flows_all(&mut Transaction::Query(&mut query)).expect("list flows");
	let flow_id = flows.first().expect("one flow").id;
	drop(query);

	let mut flow_engine = build_flow_engine(&engine);
	{
		let mut txn = engine.begin_command(IdentityId::system()).expect("command");
		let flow =
			engine.catalog().get_flow_dag(&mut Transaction::Command(&mut txn), flow_id).expect("load flow");
		flow_engine.register(&mut txn, flow).expect("register");
		txn.rollback().expect("rollback registration probe");
	}

	let source_objects = {
		let graph = flow_engine.get_dependency_graph();
		let registered = |f: FlowId| f == flow_id;
		let view_kind = |vid| engine.catalog().cache().find_view(vid).map(|v| v.kind());
		routing::flow_source_objects(&graph, flow_id, &registered, &view_kind)
	};
	(flow_id, flow_engine, source_objects)
}

fn three_separate_inserts(te: &TestEngine) -> CommitVersion {
	te.admin("CREATE NAMESPACE app");
	te.admin("CREATE TABLE app::t { id: int32, val: int32 }");
	te.admin("CREATE DEFERRED VIEW app::v { id: int32, val: int32 } AS { FROM app::t MAP { id, val } }");
	te.command("INSERT app::t [{id: 1, val: 10}]");
	te.command("INSERT app::t [{id: 2, val: 20}]");
	te.command("INSERT app::t [{id: 3, val: 30}]");
	let inserted = te.inner().current_version().expect("current version");
	for _ in 0..400 {
		let safe = commit_queue(te.inner()).released_through().min(te.inner().done_until());
		if safe >= inserted {
			return inserted;
		}
		sleep(Duration::from_milliseconds_const(5).to_std());
	}
	panic!("the commit log producer never caught up to {inserted:?}");
}

#[test]
fn a_folding_flow_folds_every_pending_source_version_into_one_step() {
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	let inserted = three_separate_inserts(&te);
	let engine = te.inner().clone();
	let (flow_id, mut flow_engine, source_objects) = one_view_flow(&te);

	let computer = SliceComputer::new(engine.clone());
	let committer = spawn_committer(&engine);
	let config = SliceConfig {
		checkpoint_lag: 10_000,
	};

	let step = pull_step(
		&engine,
		&computer,
		&mut flow_engine,
		SliceCursor {
			flow_id,
			source_objects: &source_objects,
			completeness_objects: None,
			cursor: CommitVersion(0),
			lsn: Lsn::new(0),
			released: (CommitVersion(0), Lsn::new(0)),
			durable_cursor: CommitVersion(0),
			fold_shape: FoldShape::PerSource,
		},
		&config,
	)
	.expect("the inserts are visible, so the flow must step");

	match step {
		SliceStep::Commit {
			slice,
			advance_to,
			more,
			..
		} => {
			assert!(!more, "the fold consumed the whole batch, so nothing must be left over");
			assert!(
				advance_to >= inserted,
				"the folded step must advance past the last insert, got {advance_to:?} for {inserted:?}"
			);
			commit(&te, &committer, slice);
			assert_eq!(
				view_row_count(&te, "FROM app::v"),
				3,
				"all three source versions must materialize in the single folded step"
			);
		}
		SliceStep::Skip {
			advance_to,
			..
		} => panic!("the inserts must produce view rows, not a skip to {advance_to:?}"),
	}
}

#[test]
fn a_folding_flow_with_two_sources_folds_every_pending_source_version_into_one_step() {
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	three_separate_inserts(&te);
	let engine = te.inner().clone();
	let (flow_id, mut flow_engine, source_objects) = one_view_flow(&te);
	let mut merging = source_objects.clone();
	merging.insert(ObjectId::Table(TableId::persistent(u64::MAX)));
	assert_eq!(merging.len(), 2, "the second source must widen the set, otherwise this repeats the fold test");

	let computer = SliceComputer::new(engine.clone());
	let config = SliceConfig {
		checkpoint_lag: 10_000,
	};

	let step = pull_step(
		&engine,
		&computer,
		&mut flow_engine,
		SliceCursor {
			flow_id,
			source_objects: &merging,
			completeness_objects: None,
			cursor: CommitVersion(0),
			lsn: Lsn::new(0),
			released: (CommitVersion(0), Lsn::new(0)),
			durable_cursor: CommitVersion(0),
			fold_shape: FoldShape::PerSource,
		},
		&config,
	)
	.expect("the inserts are visible, so the flow must step");

	match step {
		SliceStep::Commit {
			more,
			..
		} => assert!(!more, "a folding flow must take the whole batch even with two sources"),
		SliceStep::Skip {
			advance_to,
			..
		} => panic!("the first insert must produce view rows, not a skip to {advance_to:?}"),
	}
}

struct LookupSteps {
	te: TestEngine,
	computer: SliceComputer,
	committer: CommitterHandle,
	flow: FlowId,
	flow_engine: FlowEngineInner,
	sources: BTreeSet<ObjectId>,
	cursor: CommitVersion,
}

impl LookupSteps {
	fn new(emit: &str) -> Self {
		let te = TestEngine::builder().with_commit_queue().build();
		te.admin("CREATE NAMESPACE app");
		te.admin("CREATE TABLE app::l { id: int32, k: int32 }");
		te.admin("CREATE TABLE app::r { k: int32, v: int32 } WITH { partition: { by: { k } } }");
		te.admin(&format!("CREATE DEFERRED VIEW app::j {{ id: int32, v: Option(int32) }} AS {{ FROM app::l \
			 | left lookup {{ from app::r }} as r using (k, r.k) with {{ emit: {emit} }} | map {{ id: id, v: r_v }} }}"));
		let engine = te.inner().clone();
		let (flow, flow_engine, sources) = one_view_flow(&te);
		Self {
			computer: SliceComputer::new(engine.clone()),
			committer: spawn_committer(&engine),
			cursor: engine.current_version().expect("current version"),
			te,
			flow,
			flow_engine,
			sources,
		}
	}

	fn write(&self, rql: &str) -> CommitVersion {
		self.te.command(rql);
		self.te.inner().current_version().expect("current version")
	}

	fn step_through(&mut self, through: CommitVersion) {
		let queue = commit_queue(self.te.inner());
		let mut released = false;
		for _ in 0..400 {
			if queue.released_through().min(self.te.inner().done_until()) >= through {
				released = true;
				break;
			}
			sleep(Duration::from_milliseconds_const(5).to_std());
		}
		assert!(released, "the commit log producer never caught up to {through:?}");
		let CommitPull::Hit {
			entries,
			advance_to,
			more,
		} = queue.pull(self.cursor, through, ByteSize::from_bytes(u64::MAX))
		else {
			panic!("the queue must still hold the commits after {:?}", self.cursor);
		};
		let cursor = SliceCursor {
			flow_id: self.flow,
			source_objects: &self.sources,
			completeness_objects: None,
			cursor: self.cursor,
			lsn: Lsn::new(0),
			released: (CommitVersion(0), Lsn::new(0)),
			durable_cursor: self.cursor,
			fold_shape: FoldShape::Collapsed,
		};
		let config = SliceConfig {
			checkpoint_lag: 10_000,
		};
		let step = self
			.computer
			.compute_pulled(&mut self.flow_engine, &entries, cursor, advance_to, more, &config, &mut None)
			.expect("compute_pulled");
		if let SliceStep::Commit {
			slice,
			..
		} = step
		{
			commit(&self.te, &self.committer, slice);
		}
		self.cursor = advance_to;
	}

	fn tick(&mut self) {
		let (pending, emitted, _) =
			self.computer.tick(&mut self.flow_engine, self.flow, self.cursor).expect("the tick runs");
		if !produced_output(&pending, emitted) {
			return;
		}
		let (sender, receiver) = mpsc::channel();
		let sent = self
			.committer
			.actor_ref()
			.send(CommitterMessage::Tick {
				flow_id: self.flow,
				members: Vec::new(),
				source: SourceVersion(self.cursor.0 + 1),
				pending,
				owned_queues: Arc::default(),
				reply: Box::new(move |result| {
					let _ = sender.send(result);
				}),
			})
			.is_ok();
		assert!(sent, "the committer must accept the tick");
		self.te.actor_system().await_message(&receiver, "tick reply timed out").expect("commit tick");
	}

	fn right_value(&self) -> Option<i32> {
		let result_sets = self.te.query("FROM app::j");
		let row = result_sets[0].rows().next().expect("the left row is published");
		row.get::<i32>("v").expect("the v column reads")
	}
}

#[test]
fn a_lookup_view_drops_a_right_row_that_came_and_went_within_one_folded_step() {
	// A right row read before its own step folds away with its delete, otherwise the view keeps a deleted row.
	let mut lookup = LookupSteps::new("true");
	let left = lookup.write("INSERT app::l [{ id: 1, k: 1 }]");
	lookup.write("INSERT app::r [{ k: 1, v: 10 }]");
	lookup.step_through(left);
	let deleted = lookup.write("DELETE app::r FILTER { k == 1 }");
	lookup.step_through(deleted);
	assert_eq!(lookup.right_value(), None, "the right table holds no row for the key");
}

#[test]
fn a_tick_of_a_delayed_lookup_never_sends_a_right_row_the_flow_has_not_reached() {
	// A tick that reads past the cursor publishes a right row whose delete can fold away and never retract it.
	let mut lookup = LookupSteps::new("1s");
	let left = lookup.write("INSERT app::l [{ id: 1, k: 1 }]");
	lookup.step_through(left);
	let reached = lookup.write("INSERT app::r [{ k: 1, v: 10 }]");
	lookup.step_through(reached);
	lookup.write("UPDATE app::r { v: 20 } FILTER { k == 1 }");
	lookup.te.mock_clock().advance_secs(2);
	lookup.tick();
	assert_eq!(lookup.right_value(), Some(10), "the tick must send the right row as of the flow's cursor");
}

fn spawn_observed_committer(engine: &StandardEngine) -> (CommitterHandle, FlowMaterialization) {
	let materialization = FlowMaterialization::new(ReaderPosition::new(), FlowPositionTracker::new());
	let committer = Committer::new(
		engine.clone(),
		FlowPositionTracker::new(),
		materialization.clone(),
		engine.operator_state(),
	);
	let handle = engine.spawner().spawn_flow("slice-test-observed-committer", CommitterActor::new(committer));
	(handle, materialization)
}

fn settled_step(te: &TestEngine) -> SliceStep {
	let engine = te.inner().clone();
	let written = engine.current_version().expect("current version");
	let mut caught_up = false;
	for _ in 0..400 {
		if commit_queue(&engine).released_through().min(engine.done_until()) >= written {
			caught_up = true;
			break;
		}
		sleep(Duration::from_milliseconds_const(5).to_std());
	}
	assert!(caught_up, "the commit log producer never caught up to {written:?}");
	let (flow_id, mut flow_engine, source_objects) = one_view_flow(te);
	let computer = SliceComputer::new(engine.clone());
	pull_step(
		&engine,
		&computer,
		&mut flow_engine,
		SliceCursor {
			flow_id,
			source_objects: &source_objects,
			completeness_objects: None,
			cursor: CommitVersion(0),
			lsn: Lsn::new(0),
			released: (CommitVersion(0), Lsn::new(0)),
			durable_cursor: CommitVersion(0),
			fold_shape: FoldShape::PerSource,
		},
		&SliceConfig {
			checkpoint_lag: 10_000,
		},
	)
	.expect("the write is visible, so the flow must step")
}

#[test]
fn a_step_that_writes_view_rows_commits_and_advances_the_materialized_through() {
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	te.admin("CREATE NAMESPACE app");
	te.admin("CREATE TABLE app::t { id: int32, val: int32 }");
	te.admin("CREATE DEFERRED VIEW app::v { id: int32, val: int32 } AS { FROM app::t MAP { id, val } }");
	te.command("INSERT app::t [{id: 1, val: 10}, {id: 2, val: 20}]");
	let (committer, materialization) = spawn_observed_committer(te.inner());

	let SliceStep::Commit {
		slice,
		..
	} = settled_step(&te)
	else {
		panic!("a step that writes view rows must commit them")
	};
	assert!(slice.combined.rows_ordered().next().is_some(), "the step must carry the view rows it wrote");
	let version = commit(&te, &committer, slice);

	assert_eq!(materialization.materialized_through(), version);
	assert_eq!(view_row_count(&te, "FROM app::v"), 2);
}

#[test]
fn a_step_that_writes_only_operator_state_still_commits() {
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	te.admin("CREATE NAMESPACE app");
	te.admin("CREATE TABLE app::t { id: int32, g: int32 }");
	te.admin(
		"CREATE DEFERRED VIEW app::v { g: int32, n: int64 } AS { FROM app::t | aggregate { n: math::count(id) } by { g } | filter { n > 1000 } }",
	);
	te.command("INSERT app::t [{id: 1, g: 1}, {id: 2, g: 1}]");

	let SliceStep::Commit {
		slice,
		..
	} = settled_step(&te)
	else {
		panic!("a step that wrote operator state skipped its commit")
	};
	assert!(
		slice.combined.rows_ordered().next().is_none(),
		"the filter drops every aggregate row, so the step must carry no view row"
	);
	assert!(!slice.combined.is_empty(), "the aggregate's state must ride on the commit");
}

#[test]
fn a_ringbuffer_step_whose_capacity_skips_rows_commits_only_the_rows_that_fit() {
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	te.admin("CREATE NAMESPACE app");
	te.admin("CREATE TABLE app::t { id: int32, val: int32 }");
	te.admin(
		"CREATE DEFERRED RINGBUFFER VIEW app::v { id: int32, val: int32 } WITH { capacity: 2 } AS { FROM app::t MAP { id, val } }",
	);
	te.command(
		"INSERT app::t [{id: 1, val: 10}, {id: 2, val: 20}, {id: 3, val: 30}, {id: 4, val: 40}, {id: 5, val: 50}]",
	);
	let (committer, materialization) = spawn_observed_committer(te.inner());

	let SliceStep::Commit {
		slice,
		..
	} = settled_step(&te)
	else {
		panic!("a step that stored the rows that fit skipped its commit")
	};
	let version = commit(&te, &committer, slice);

	assert_eq!(materialization.materialized_through(), version);
	assert_eq!(view_row_count(&te, "FROM app::v"), 2);
	assert_eq!(view_row_count(&te, "FROM app::v FILTER { id > 3 }"), 2, "only the two newest rows fit");
}

#[test]
fn two_flows_reading_one_backlog_entry_share_its_decoded_columns() {
	let te = TestEngine::builder().with_commit_queue().build();
	te.admin("CREATE NAMESPACE app");
	te.admin("CREATE TABLE app::t { id: int32, val: int32 }");
	te.admin("CREATE TABLE app::u { id: int32, label: utf8 }");
	let before = te.inner().current_version().expect("current version");
	te.command("INSERT app::t [{id: 1, val: 10}]; INSERT app::u [{id: 2, label: 'b'}]");
	let inserted = te.inner().current_version().expect("current version");
	for _ in 0..400 {
		if commit_queue(te.inner()).released_through().min(te.inner().done_until()) >= inserted {
			break;
		}
		sleep(Duration::from_milliseconds_const(5).to_std());
	}
	let engine = te.inner().clone();
	let CommitPull::Hit {
		entries,
		..
	} = commit_queue(&engine).pull(before, inserted, ByteSize::from_bytes(u64::MAX))
	else {
		panic!("the commit queue must still hold the commits after {before:?}");
	};
	let commit = entries
		.into_iter()
		.find(|entry| entry_changed_objects(entry).len() == 2)
		.expect("one commit writes both tables");
	let objects: Vec<ObjectId> = entry_changed_objects(&commit).iter().copied().collect();
	let (t, u) = (objects[0], objects[1]);

	let first = collect_flow_changes(&engine, &[&*commit], &BTreeSet::from([t]), None).expect("first flow lift");
	let second =
		collect_flow_changes(&engine, &[&*commit], &BTreeSet::from([t, u]), None).expect("second flow lift");

	let columns_of = |changes: &[Change]| {
		let change = changes
			.iter()
			.find(|change| change.origin == ChangeOrigin::Object(t))
			.expect("the lift holds the change of t");
		change.diffs
			.iter()
			.flat_map(|diff| match diff {
				Diff::Insert {
					post,
					..
				} => vec![post.clone()],
				other => panic!("only inserts were committed, got {other:?}"),
			})
			.collect::<Vec<_>>()
	};
	let (a, b) = (columns_of(&first), columns_of(&second));
	assert!(!a.is_empty(), "precondition: t's change carries rows");
	assert_eq!(a.len(), b.len());
	assert!(a.iter().zip(b.iter()).all(|(a, b)| Arc::ptr_eq(a, b)), "the second flow decoded t again");
}

fn producer_fed_flow(engine: &StandardEngine) -> (FlowId, FlowEngineInner) {
	let mut flow_engine = build_flow_engine(engine);
	let flow = FlowId(1);
	let mut builder = FlowDag::builder(flow);
	builder.add_node(FlowNode::new(
		OperatorId(1),
		OperatorDef::SourceTable {
			table: TableId::persistent(9),
			time_domain: TimeDomain::Event,
		},
	));
	builder.add_node(FlowNode::new(
		OperatorId(3),
		OperatorDef::SinkTableView {
			view: ViewId(3),
		},
	));
	builder.add_edge(FlowEdge::new(1, builder.id(), OperatorId(1), OperatorId(3))).unwrap();
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	flow_engine.register_flow_dag(&mut Transaction::Query(&mut registering), builder.build()).unwrap();
	flow_engine.add_source(flow, OperatorId(1), PRODUCER);
	flow_engine.add_sink(flow, OperatorId(3), ObjectId::View(ViewId(3)));
	(flow, flow_engine)
}

fn empty_pull(
	computer: &SliceComputer,
	flow_engine: &mut FlowEngineInner,
	flow: FlowId,
	from: CommitVersion,
	advance_to: CommitVersion,
	config: &SliceConfig,
	hold_cache: &mut Option<HoldCache>,
) -> SliceStep {
	let sources = BTreeSet::new();
	computer.compute_pulled(
		flow_engine,
		&[],
		SliceCursor {
			flow_id: flow,
			source_objects: &sources,
			completeness_objects: None,
			cursor: from,
			lsn: Lsn::new(0),
			released: (CommitVersion(0), Lsn::new(0)),
			durable_cursor: CommitVersion(4),
			fold_shape: FoldShape::PerSource,
		},
		advance_to,
		false,
		config,
		hold_cache,
	)
	.expect("empty pull")
}

type OwedSeal = (TestEngine, SliceComputer, FlowEngineInner, FlowId, Arc<std::sync::atomic::AtomicUsize>);

fn owed_seal_after_skip() -> (OwedSeal, OutputWatermarkHolds) {
	struct SealsLater {
		fired: Arc<AtomicUsize>,
	}

	impl HostOperator for SealsLater {
		fn id(&self) -> OperatorId {
			OperatorId(1)
		}

		fn capabilities(&self) -> &[OperatorCapability] {
			OperatorCapability::STANDARD
		}

		fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
			host.arm_timer(
				at_millis(OWED_ROW_MS + OWED_SEAL_SPAN_MS + 1),
				TimerKind::Seal,
				&EncodedKey::new([1u8]),
			)?;
			Ok(OperatorOutput::all(Vec::<Diff>::new(), change.changed_at))
		}

		fn on_timer(
			&mut self,
			_host: &mut dyn HostContext,
			_timer: Timer,
		) -> Result<Option<OperatorOutput>, ValueError> {
			self.fired.fetch_add(1, Ordering::SeqCst);
			Ok(None)
		}

		fn seal_span(&self) -> Option<Duration> {
			Some(Duration::from_milliseconds_const(OWED_SEAL_SPAN_MS))
		}
	}

	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let (flow, mut flow_engine) = producer_fed_flow(&engine);
	let fired = Arc::new(AtomicUsize::new(0));
	flow_engine.insert_operator(
		flow,
		OperatorId(1),
		Box::new(SealsLater {
			fired: Arc::clone(&fired),
		}),
	);

	let mut arming = seeding_txn(&engine, &flow_engine, CommitVersion(5));
	let input = Change::from_object(
		PRODUCER,
		ChangeVersion::from(CommitVersion(5)),
		vec![Diff::insert(rows_of(&layout_of(&[]), Vec::new()))],
		at_millis(0),
	);
	flow_engine.process(&mut arming, vec![input], flow).unwrap();
	persist(&engine.operator_state(), &arming.take_pending());

	let computer = SliceComputer::new(engine.clone());
	let config = SliceConfig {
		checkpoint_lag: 10_000,
	};
	let mut hold_cache = None;
	flow_engine.substrate().output_watermarks.publish(PRODUCER, at_millis(40_000), CommitVersion(6));
	let step = empty_pull(
		&computer,
		&mut flow_engine,
		flow,
		CommitVersion(6),
		CommitVersion(7),
		&config,
		&mut hold_cache,
	);
	let holds = match step {
		SliceStep::Skip {
			holds,
			..
		} => holds,
		SliceStep::Commit {
			holds,
			..
		} => holds,
	};
	((te, computer, flow_engine, flow, fired), holds)
}

#[test]
fn a_skip_step_never_publishes_a_hold_past_a_row_it_still_owes() {
	let ((_te, _computer, _flow_engine, _flow, fired), holds) = owed_seal_after_skip();
	assert_eq!(holds.len(), 1, "precondition: the flow has one sink, so the step must hold one watermark");

	let owed = fired.load(Ordering::SeqCst) == 0;
	assert!(
		!owed || holds[0].output_watermark <= at_millis(OWED_ROW_MS),
		"the step published complete through {} ms while the seal timer of the row at {OWED_ROW_MS} ms \
		 has not fired, so a reader may seal past a row this flow still owes",
		holds[0].output_watermark.to_millis()
	);
}

#[test]
fn a_tick_that_fires_the_owed_seal_timer_hands_back_the_lifted_hold() {
	let ((_te, computer, mut flow_engine, flow, fired), _) = owed_seal_after_skip();
	flow_engine.accept_source_watermarks(false);

	let (_, _, lifted) = computer.tick(&mut flow_engine, flow, CommitVersion(7)).unwrap();

	assert_eq!(fired.load(Ordering::SeqCst), 1, "precondition: the tick must fire the owed seal timer");
	assert_eq!(
		lifted,
		vec![OutputWatermarkHold {
			object: ObjectId::View(ViewId(3)),
			output_watermark: at_millis(40_000 - OWED_SEAL_SPAN_MS),
		}],
		"once the owed timer fired, the tick must hand back the full hold, otherwise it stays capped"
	);
}

#[test]
fn a_tick_fires_the_timer_a_skip_step_left_due() {
	struct ArmsThenCounts {
		fired: Arc<AtomicUsize>,
	}

	impl HostOperator for ArmsThenCounts {
		fn id(&self) -> OperatorId {
			OperatorId(1)
		}

		fn capabilities(&self) -> &[OperatorCapability] {
			OperatorCapability::STANDARD
		}

		fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
			host.arm_timer(at_millis(10_000), TimerKind::Seal, &EncodedKey::new([1u8]))?;
			Ok(OperatorOutput::all(Vec::<Diff>::new(), change.changed_at))
		}

		fn on_timer(
			&mut self,
			_host: &mut dyn HostContext,
			_timer: Timer,
		) -> Result<Option<OperatorOutput>, ValueError> {
			self.fired.fetch_add(1, Ordering::SeqCst);
			Ok(None)
		}
	}

	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let (flow, mut flow_engine) = producer_fed_flow(&engine);
	let fired = Arc::new(AtomicUsize::new(0));
	flow_engine.insert_operator(
		flow,
		OperatorId(1),
		Box::new(ArmsThenCounts {
			fired: Arc::clone(&fired),
		}),
	);

	let mut arming = seeding_txn(&engine, &flow_engine, CommitVersion(5));
	let input = Change::from_object(
		PRODUCER,
		ChangeVersion::from(CommitVersion(5)),
		vec![Diff::insert(rows_of(&layout_of(&[]), Vec::new()))],
		at_millis(0),
	);
	flow_engine.process(&mut arming, vec![input], flow).unwrap();
	persist(&engine.operator_state(), &arming.take_pending());
	assert_eq!(
		fired.load(Ordering::SeqCst),
		0,
		"precondition: the timer must stay armed while the flow watermark is below its due time"
	);

	let computer = SliceComputer::new(engine.clone());
	let config = SliceConfig {
		checkpoint_lag: 10_000,
	};
	let mut hold_cache = None;
	flow_engine.substrate().output_watermarks.publish(PRODUCER, at_millis(40_000), CommitVersion(6));
	let step = empty_pull(
		&computer,
		&mut flow_engine,
		flow,
		CommitVersion(6),
		CommitVersion(7),
		&config,
		&mut hold_cache,
	);
	match step {
		SliceStep::Skip {
			holds,
			..
		} => assert_eq!(
			holds,
			vec![OutputWatermarkHold {
				object: ObjectId::View(ViewId(3)),
				output_watermark: at_millis(9_999)
			}],
			"precondition: the skip step must fold the producer watermark past the timer's due time, and \
			 hold its output below that still unfired timer"
		),
		SliceStep::Commit {
			..
		} => panic!("precondition: an empty pull below the checkpoint lag must skip"),
	}

	assert_eq!(
		fired.load(Ordering::SeqCst),
		0,
		"precondition: the skip step itself must leave the due timer armed, so the firing is the tick's doing"
	);
	flow_engine.accept_source_watermarks(false);

	computer.tick(&mut flow_engine, flow, CommitVersion(7)).unwrap();

	assert_eq!(
		fired.load(Ordering::SeqCst),
		1,
		"a tick must fire the timer a skip step left due, otherwise it waits for the next input row"
	);
}

#[test]
fn a_output_watermark_that_turns_visible_only_because_the_pull_passed_it_still_reaches_the_fold() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let (flow, mut flow_engine) = producer_fed_flow(&engine);
	let computer = SliceComputer::new(engine.clone());
	let config = SliceConfig {
		checkpoint_lag: 10_000,
	};
	let mut hold_cache = None;
	flow_engine.substrate().output_watermarks.publish(PRODUCER, at_millis(40_000), CommitVersion(6));

	let first = empty_pull(
		&computer,
		&mut flow_engine,
		flow,
		CommitVersion(4),
		CommitVersion(6),
		&config,
		&mut hold_cache,
	);
	assert!(matches!(first, SliceStep::Skip { .. }), "precondition: a withheld output watermark folds nothing");
	assert!(hold_cache.is_some(), "precondition: the skipped hold check must be cached");

	let second = empty_pull(
		&computer,
		&mut flow_engine,
		flow,
		CommitVersion(6),
		CommitVersion(7),
		&config,
		&mut hold_cache,
	);
	assert!(
		matches!(second, SliceStep::Skip { .. }),
		"an output-watermark-only advance must not cost a commit of its own"
	);
	flow_engine.accept_source_watermarks(false);

	let third = empty_pull(
		&computer,
		&mut flow_engine,
		flow,
		CommitVersion(7),
		CommitVersion(4 + 10_001),
		&config,
		&mut hold_cache,
	);
	match third {
		SliceStep::Commit {
			slice,
			..
		} => assert!(
			slice.combined.iter_sorted().next().is_some(),
			"the output watermark the producer advanced must ride with the next checkpoint"
		),
		SliceStep::Skip {
			..
		} => panic!("a due checkpoint must commit"),
	}
}

#[test]
fn a_cached_hold_check_never_hides_a_due_checkpoint() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let (flow, mut flow_engine) = producer_fed_flow(&engine);
	let computer = SliceComputer::new(engine.clone());
	let config = SliceConfig {
		checkpoint_lag: 10,
	};
	let mut hold_cache = None;

	let first = empty_pull(
		&computer,
		&mut flow_engine,
		flow,
		CommitVersion(4),
		CommitVersion(6),
		&config,
		&mut hold_cache,
	);
	assert!(matches!(first, SliceStep::Skip { .. }), "precondition: within the lag nothing commits");
	assert!(hold_cache.is_some(), "precondition: the skipped hold check must be cached");

	match empty_pull(
		&computer,
		&mut flow_engine,
		flow,
		CommitVersion(6),
		CommitVersion(20),
		&config,
		&mut hold_cache,
	) {
		SliceStep::Commit {
			slice,
			..
		} => assert_eq!(checkpoint_versions(&slice), vec![(flow, CommitVersion(20))]),
		SliceStep::Skip {
			..
		} => panic!("the cached hold check skipped a checkpoint past the lag"),
	}
}

#[test]
fn an_empty_pull_with_unchanged_output_watermarks_reuses_the_cached_holds() {
	let te = TestEngine::builder().with_commit_queue().build();
	let engine = te.inner().clone();
	let (flow, mut flow_engine) = producer_fed_flow(&engine);
	let computer = SliceComputer::new(engine.clone());
	let config = SliceConfig {
		checkpoint_lag: 10_000,
	};
	let sentinel = OutputWatermarkHold {
		object: ObjectId::View(ViewId(3)),
		output_watermark: at_millis(12_345),
	};
	let mut hold_cache = Some(HoldCache {
		published_watermarks: flow_engine.published_watermarks(flow, CommitVersion(7)),
		holds: vec![sentinel],
	});

	match empty_pull(
		&computer,
		&mut flow_engine,
		flow,
		CommitVersion(6),
		CommitVersion(7),
		&config,
		&mut hold_cache,
	) {
		SliceStep::Skip {
			holds,
			..
		} => assert_eq!(holds, vec![sentinel], "unchanged output watermarks must reuse the cached holds"),
		SliceStep::Commit {
			..
		} => panic!("an empty pull with unchanged output watermarks and no checkpoint due must not commit"),
	}
}

#[derive(Default)]
struct InputAge {
	flow_id: Option<u64>,
	age_us: Option<u64>,
}

impl Visit for InputAge {
	fn record_u64(&mut self, field: &Field, value: u64) {
		match field.name() {
			"flow_id" => self.flow_id = Some(value),
			"age_us" => self.age_us = Some(value),
			_ => {}
		}
	}

	fn record_debug(&mut self, _field: &Field, _value: &dyn Debug) {}
}

type AgesByThread = Vec<(ThreadId, Option<u64>, Option<u64>)>;

#[derive(Default)]
struct MarkerSpan {
	flow_id: Option<u64>,
	view_id: Option<u64>,
	micros: Option<u64>,
}

impl Visit for MarkerSpan {
	fn record_u64(&mut self, field: &Field, value: u64) {
		match field.name() {
			"flow_id" => self.flow_id = Some(value),
			"view_id" => self.view_id = Some(value),
			"hop_us" | "elapsed_us" => self.micros = Some(value),
			_ => {}
		}
	}

	fn record_debug(&mut self, _field: &Field, _value: &dyn Debug) {}
}

type MarkerSpanSeen = (&'static str, Option<u64>, Option<u64>, Option<u64>);

type MarkerSpansByThread = Vec<(ThreadId, MarkerSpanSeen)>;

#[derive(Clone, Default)]
struct InputAges {
	seen: Arc<Mutex<AgesByThread>>,
	marker_spans: Arc<Mutex<MarkerSpansByThread>>,
}

impl InputAges {
	fn seen(&self) -> Vec<(Option<u64>, Option<u64>)> {
		let thread = current().id();
		self.seen
			.lock()
			.unwrap()
			.iter()
			.filter(|(by, ..)| *by == thread)
			.map(|(_, flow, age)| (*flow, *age))
			.collect()
	}

	fn marker_spans(&self) -> Vec<MarkerSpanSeen> {
		let thread = current().id();
		self.marker_spans
			.lock()
			.unwrap()
			.iter()
			.filter(|(by, _)| *by == thread)
			.map(|(_, seen)| *seen)
			.collect()
	}
}

impl Subscriber for InputAges {
	fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
		true
	}

	fn new_span(&self, attrs: &Attributes<'_>) -> Id {
		if attrs.metadata().name() == "flow::slice::input_age" {
			let mut age = InputAge::default();
			attrs.record(&mut age);
			self.seen.lock().unwrap().push((current().id(), age.flow_id, age.age_us));
		}
		let name = attrs.metadata().name();
		if name.starts_with("flow::marker::") {
			let mut span = MarkerSpan::default();
			attrs.record(&mut span);
			self.marker_spans
				.lock()
				.unwrap()
				.push((current().id(), (name, span.flow_id, span.view_id, span.micros)));
		}
		Id::from_u64(1)
	}

	fn record(&self, _span: &Id, _values: &Record<'_>) {}

	fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

	fn event(&self, _event: &Event<'_>) {}

	fn enter(&self, _span: &Id) {}

	fn exit(&self, _span: &Id) {}
}

fn input_ages() -> &'static InputAges {
	static RECORDER: OnceLock<InputAges> = OnceLock::new();
	RECORDER.get_or_init(|| {
		let ages = InputAges::default();
		set_global_default(ages.clone()).expect("no other recorder may be installed in this binary");
		ages
	})
}

fn marked_at(markers: &MarkerMap, version: CommitVersion, committed_at: Instant) {
	markers.insert(
		version,
		MarkerEntry {
			committed_at: committed_at.clone(),
			writer: Some(Marker {
				id: version,
				t0s: Arc::from([committed_at]),
			}),
			by_view: BTreeMap::new(),
		},
	);
}

fn step_with_markers(te: &TestEngine, markers: MarkerMap) -> FlowId {
	let engine = te.inner().clone();
	let (flow_id, mut flow_engine, source_objects) = one_view_flow(te);
	let computer = SliceComputer::new(engine.clone()).with_markers(Some(markers));
	pull_step(
		&engine,
		&computer,
		&mut flow_engine,
		SliceCursor {
			flow_id,
			source_objects: &source_objects,
			completeness_objects: None,
			cursor: CommitVersion(0),
			lsn: Lsn::new(0),
			released: (CommitVersion(0), Lsn::new(0)),
			durable_cursor: CommitVersion(0),
			fold_shape: FoldShape::PerSource,
		},
		&SliceConfig {
			checkpoint_lag: 10_000,
		},
	)
	.expect("the inserts are visible, so the flow must step");
	flow_id
}

#[test]
fn a_change_read_after_its_parent_commit_reports_its_age_under_the_reading_flow() {
	let ages = input_ages();
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	let inserted = three_separate_inserts(&te);
	let markers = MarkerMap::new();
	marked_at(&markers, inserted, te.inner().clock().instant());
	te.mock_clock().advance_millis(250);

	let flow_id = step_with_markers(&te, markers);

	assert_eq!(ages.seen(), vec![(Some(flow_id.0), Some(250_000))]);
}

#[test]
fn the_input_age_counts_from_the_newest_parent_commit_in_the_slice() {
	let ages = input_ages();
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	let inserted = three_separate_inserts(&te);
	let markers = MarkerMap::new();
	marked_at(&markers, CommitVersion(inserted.0 - 1), te.inner().clock().instant());
	te.mock_clock().advance_millis(100);
	marked_at(&markers, inserted, te.inner().clock().instant());
	te.mock_clock().advance_millis(150);

	let flow_id = step_with_markers(&te, markers);

	assert_eq!(ages.seen(), vec![(Some(flow_id.0), Some(150_000))]);
}

#[test]
fn a_slice_that_reads_no_marked_change_reports_no_input_age() {
	let ages = input_ages();
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	three_separate_inserts(&te);
	te.mock_clock().advance_millis(250);

	step_with_markers(&te, MarkerMap::new());

	assert!(ages.seen().is_empty(), "a slice without input markers must not report an age");
}

fn marked_slice(te: &TestEngine, markers: MarkerMap) -> (FlowId, FlowSlice) {
	let engine = te.inner().clone();
	let (flow_id, mut flow_engine, source_objects) = one_view_flow(te);
	let computer = SliceComputer::new(engine.clone()).with_markers(Some(markers));
	let step = pull_step(
		&engine,
		&computer,
		&mut flow_engine,
		SliceCursor {
			flow_id,
			source_objects: &source_objects,
			completeness_objects: None,
			cursor: CommitVersion(0),
			lsn: Lsn::new(0),
			released: (CommitVersion(0), Lsn::new(0)),
			durable_cursor: CommitVersion(0),
			fold_shape: FoldShape::PerSource,
		},
		&SliceConfig {
			checkpoint_lag: 10_000,
		},
	)
	.expect("the inserts are visible, so the flow must step");
	match step {
		SliceStep::Commit {
			slice,
			..
		} => (flow_id, slice),
		SliceStep::Skip {
			advance_to,
			..
		} => panic!("the inserts must produce view rows, not a skip to {advance_to:?}"),
	}
}

fn read_250ms_after_the_parent_then_stamped_80ms_later(
	te: &TestEngine,
	plane: &MarkerPlane,
) -> (FlowId, FlowSlice, CommitVersion) {
	let inserted = three_separate_inserts(te);
	marked_at(plane.map(), inserted, te.inner().clock().instant());
	te.mock_clock().advance_millis(250);
	let (flow_id, slice) = marked_slice(te, plane.map().clone());
	te.mock_clock().advance_millis(80);
	let view_commit = CommitVersion(inserted.0 + 1_000);
	plane.map().insert(
		view_commit,
		MarkerEntry {
			committed_at: te.inner().clock().instant(),
			writer: None,
			by_view: BTreeMap::new(),
		},
	);
	(flow_id, slice, view_commit)
}

#[test]
fn a_recorded_sample_reports_its_hop_and_its_read_to_commit_time_under_flow_and_view() {
	let ages = input_ages();
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	let ioc = IocContainer::new();
	let plane = MarkerPlane::register(&ioc);
	let (flow_id, slice, view_commit) = read_250ms_after_the_parent_then_stamped_80ms_later(&te, &plane);
	let view = slice.written_views.first().expect("the slice must have written its view").view;

	plane.record(view_commit, &slice);

	assert_eq!(
		ages.marker_spans(),
		vec![
			("flow::marker::hop", Some(flow_id.0), Some(view.0), Some(330_000)),
			("flow::marker::read_to_commit", Some(flow_id.0), Some(view.0), Some(80_000)),
		]
	);
	let recorded = ioc.resolve::<Arc<dyn LatencyReader>>().expect("the plane registers its reader").take();
	assert_eq!(recorded.len(), 1, "exactly the written view must have a sample");
	assert_eq!(
		recorded[0].hop_p100.to_std().as_micros(),
		330_000,
		"the hop span must carry the very value the latency view records"
	);
}

#[test]
fn a_fused_member_reports_a_zero_hop_and_still_its_read_to_commit_time() {
	let ages = input_ages();
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	let plane = MarkerPlane::register(&IocContainer::new());
	let (flow_id, mut slice, view_commit) = read_250ms_after_the_parent_then_stamped_80ms_later(&te, &plane);
	let written = slice.written_views.first_mut().expect("the slice must have written its view");
	written.fused_member = true;
	let view = written.view;

	plane.record(view_commit, &slice);

	assert_eq!(
		ages.marker_spans(),
		vec![
			("flow::marker::hop", Some(flow_id.0), Some(view.0), Some(0)),
			("flow::marker::read_to_commit", Some(flow_id.0), Some(view.0), Some(80_000)),
		]
	);
}

#[test]
fn a_slice_that_wrote_no_view_reports_no_marker_span() {
	let ages = input_ages();
	let te = TestEngine::builder().with_commit_queue().with_wal(|wal| wal.mode(WalMode::default())).build();
	let plane = MarkerPlane::register(&IocContainer::new());
	let (_, mut slice, view_commit) = read_250ms_after_the_parent_then_stamped_80ms_later(&te, &plane);
	slice.written_views.clear();

	plane.record(view_commit, &slice);

	assert!(ages.marker_spans().is_empty(), "a slice without a written view must report no marker span");
}

mod dictionary_ids {
	use reifydb_model::interface::catalog::column::view_layout;
	use reifydb_transaction_api::dictionary::{DictionaryAllocatorRegistry, store::SingleDictionaryStore};
	use reifydb_value::value::{
		dictionary::{DictionaryEntryId, DictionaryId},
		value_type::scalar::ScalarType,
	};

	use super::*;

	struct Fused {
		txn: DeferredTransaction,
		store: Arc<SingleDictionaryStore>,
		registry: DictionaryAllocatorRegistry,
		view: View,
		sol: DictionaryEntryId,
		_engine: TestEngine,
	}

	fn fused() -> Fused {
		let te = TestEngine::new();
		te.admin("CREATE NAMESPACE test");
		te.admin("CREATE DICTIONARY test::syms FOR utf8 AS uint16");
		te.admin("CREATE TABLE test::src { sym: utf8 with { dictionary: test::syms } }");
		te.admin(
			"CREATE DEFERRED VIEW test::head { sym: utf8 with { dictionary: test::syms } } AS { FROM test::src }",
		);
		let engine = te.inner().clone();
		let catalog = engine.catalog();
		let cache = catalog.cache();
		let namespace =
			cache.find_namespace_by_name_at("test", CommitVersion(u64::MAX)).expect("namespace test");
		let dictionary = cache
			.find_dictionary_by_name_at(namespace.id(), "syms", CommitVersion(u64::MAX))
			.expect("dictionary test::syms");
		let view = cache
			.find_view_by_name_at(namespace.id(), "head", CommitVersion(u64::MAX))
			.expect("view test::head");
		let single = engine.begin_admin(IdentityId::system()).unwrap().single.clone();
		let store = Arc::new(SingleDictionaryStore::new(system_ctx(), single));
		let registry = DictionaryAllocatorRegistry::new(store.clone());
		let sol = registry.intern_batch(&dictionary, &[Value::Utf8("sol".to_string())]).unwrap().remove(0).id;
		let version = engine.current_version().unwrap();
		let txn = DeferredTransaction::new(DeferredParams {
			ctx: system_ctx(),
			version,
			pending: Pending::new(),
			query: Some(engine.multi().begin_query(engine.multi().generate_transaction_id()).unwrap()),
			state_query: Some(engine
				.multi()
				.begin_query(engine.multi().generate_transaction_id())
				.unwrap()),
			catalog: engine.catalog(),
			interceptors: engine.create_interceptors(),
			clock: engine.clock().clone(),
			substrate: FlowSubstrate::with_dictionary(
				registry.clone(),
				engine.operator_state(),
				WriteTracker::detached(),
			),
			lookup: None,
		});
		Fused {
			txn,
			store,
			registry,
			view,
			sol,
			_engine: te,
		}
	}

	fn sym(fused: &Fused, value: Value) -> Diff {
		let layout = view_layout(&fused.view).unwrap();
		let mut value = Some(value);
		let cells = layout
			.columns()
			.iter()
			.map(|column| match column.name == "sym" {
				true => value.take().expect("one sym column"),
				false => Value::none_of(column.field_type.value_type.clone()),
			})
			.collect();
		Diff::Insert {
			post: vec![Row::new(SmallVec::new(), cells)].into(),
			origin: None,
		}
	}

	fn sym_cell(fused: &Fused, diff: &Diff) -> Value {
		let layout = view_layout(&fused.view).unwrap();
		let Diff::Insert {
			post,
			..
		} = diff
		else {
			panic!("an insert maps to an insert");
		};
		let border = rows_layout(&layout, post).unwrap();
		let slot = border.columns().iter().find(|column| column.name == "sym").expect("a sym column").slot;
		post[0].value(slot)
	}

	#[test]
	fn a_fused_feed_reads_no_dictionary_entry_for_ids_its_head_sink_emitted() {
		// Ids a head sink emits were checked or interned by that sink, so the feed must not read them back.
		// Without the skip the feed checks sol again, one storage read once the shared cache is empty.
		let mut fused = fused();
		let emitted = sym(&fused, fused.sol.to_value(ScalarType::Utf8));
		fused.registry.evict(fused.view_dictionary());
		let layout = view_layout(&fused.view).unwrap();
		let reads_before = fused.store.read_count();

		let fed = as_dictionary_ids(&mut fused.txn, &fused.view.clone(), &layout, emitted).unwrap();

		assert_eq!(fused.store.read_count() - reads_before, 0, "the feed re-read an id its head sink emitted");
		assert!(
			matches!(sym_cell(&fused, &fed), Value::DictionaryId(id, _) if id == fused.sol),
			"the feed passes the emitted id through"
		);
	}

	#[test]
	fn a_fused_feed_still_turns_a_plain_value_into_its_dictionary_id() {
		// The skip may only cover cells that are ids already, a plain value must still become its id.
		let mut fused = fused();
		let plain = sym(&fused, Value::Utf8("sol".to_string()));
		let layout = view_layout(&fused.view).unwrap();

		let fed = as_dictionary_ids(&mut fused.txn, &fused.view.clone(), &layout, plain).unwrap();

		assert!(
			matches!(sym_cell(&fused, &fed), Value::DictionaryId(id, _) if id == fused.sol),
			"a plain sol must leave the feed as the id of sol"
		);
	}

	impl Fused {
		fn view_dictionary(&self) -> DictionaryId {
			self.view.columns()[0].dictionary_id.expect("sym is a dictionary column")
		}
	}
}

mod kept_layers_carry_source_watermarks {
	use reifydb_codec::{key::encoded::EncodedKey, row::bytes::EncodedBytes};
	use reifydb_model::{
		actors::pending::{Pending, PendingWrite},
		common::SourceVersion,
		interface::catalog::flow::OperatorId,
		key::operator::state::{KeyspaceId, OperatorStateKey, group::GroupId},
	};
	use reifydb_value::util::cowvec::CowVec;

	use crate::commit::slice::compute::{kept_layers, kept_writes};

	fn watermark_key(source: u64) -> EncodedKey {
		OperatorStateKey::encoded(OperatorId(source), GroupId::ROOT, KeyspaceId::SOURCE_WATERMARK, [])
	}

	fn output_key(operator: u64) -> EncodedKey {
		OperatorStateKey::encoded(OperatorId(operator), GroupId::ROOT, KeyspaceId::NODE_COUNTER, [])
	}

	fn millis(at: i64) -> EncodedBytes {
		EncodedBytes(CowVec::new(at.to_be_bytes().to_vec()))
	}

	fn quiet(source: u64, at: i64) -> (Pending, bool) {
		let mut pending = Pending::new();
		pending.insert(vec![watermark_key(source)], vec![millis(at)]);
		(pending, false)
	}

	fn emitting(watermark: Option<(u64, i64)>) -> (Pending, bool) {
		let mut pending = Pending::new();
		pending.insert(vec![output_key(9)], vec![millis(1)]);
		if let Some((source, at)) = watermark {
			pending.insert(vec![watermark_key(source)], vec![millis(at)]);
		}
		(pending, true)
	}

	fn watermark_in(layers: &[(SourceVersion, Pending)], source: u64) -> Vec<(SourceVersion, i64)> {
		layers.iter()
			.filter_map(|(version, pending)| match pending.write_at(&watermark_key(source)) {
				Some(PendingWrite::Set(bytes)) => Some((
					*version,
					i64::from_be_bytes(bytes.0.as_slice().try_into().expect("an i64 payload")),
				)),
				_ => None,
			})
			.collect()
	}

	fn versions(layers: &[(SourceVersion, Pending)]) -> Vec<u64> {
		layers.iter().map(|(version, _)| version.0).collect()
	}

	#[test]
	fn a_quiet_layer_after_an_emitting_layer_still_commits_its_source_watermark() {
		// The commit accepts every staged watermark as stored, so a dropped write lets a later slice read the
		// old one.
		let layers =
			kept_layers(vec![SourceVersion(30), SourceVersion(31)], vec![emitting(None), quiet(4, 90_000)]);
		assert_eq!(versions(&layers), vec![30], "a quiet layer must not become a layer of its own");
		assert_eq!(watermark_in(&layers, 4), vec![(SourceVersion(30), 90_000)]);
	}

	#[test]
	fn a_quiet_layer_before_an_emitting_layer_yields_to_the_newer_advance() {
		// The carried write must land below the kept layer's own write, otherwise an older watermark overwrites
		// a newer one.
		let layers = kept_layers(
			vec![SourceVersion(30), SourceVersion(31)],
			vec![quiet(4, 80_000), emitting(Some((4, 90_000)))],
		);
		assert_eq!(versions(&layers), vec![31]);
		assert_eq!(watermark_in(&layers, 4), vec![(SourceVersion(31), 90_000)]);
	}

	#[test]
	fn a_quiet_layer_between_two_emitting_layers_joins_the_next_one() {
		// The layer list drives reads inside a commit, so carrying must never add, drop or reorder a kept
		// version.
		let layers = kept_layers(
			vec![SourceVersion(30), SourceVersion(31), SourceVersion(32)],
			vec![emitting(None), quiet(4, 90_000), emitting(None)],
		);
		assert_eq!(versions(&layers), vec![30, 32]);
		assert_eq!(watermark_in(&layers, 4), vec![(SourceVersion(32), 90_000)]);
	}

	#[test]
	fn a_slice_of_only_quiet_layers_keeps_no_layer() {
		// An all-quiet slice must still skip its commit, otherwise every idle version costs a write.
		let layers = kept_layers(
			vec![SourceVersion(30), SourceVersion(31)],
			vec![quiet(4, 80_000), quiet(5, 90_000)],
		);
		assert!(layers.is_empty());
	}

	#[test]
	fn a_slice_of_one_source_keeps_its_writes_once() {
		// The commit reads only the combined writes of one source, so a second copy is pure cost.
		let mut only = emitting(Some((4, 90_000))).0;
		only.classify(output_key(9), true);
		only.remember(output_key(9), Some(millis(5)));
		only.forget_at_flush(OperatorId(9), &[GroupId::ROOT]);

		let kept = kept_writes(vec![(SourceVersion(30), only)]);

		assert!(kept.layers.is_empty(), "one source must not keep a second copy of its writes");
		assert_eq!(kept.first_source, Some(SourceVersion(30)));
		assert_eq!(kept.combined.len(), 2);
		assert_eq!(kept.combined.pre_at(&output_key(9)), Some(true), "a lost flag forces a store read");
		assert_eq!(kept.combined.stored_at(&output_key(9)), Some(Some(&millis(5))));
		assert_eq!(kept.combined.forgets().len(), 1, "a lost forget leaves dead state behind");
	}

	#[test]
	fn a_slice_of_two_sources_keeps_each_layer_and_combines_the_newest() {
		// Readers see each source apart, so a merged layer would show them a later write too early.
		let kept = kept_writes(vec![
			(SourceVersion(30), emitting(Some((4, 80_000))).0),
			(SourceVersion(31), emitting(Some((4, 90_000))).0),
		]);

		assert_eq!(versions(&kept.layers), vec![30, 31]);
		assert_eq!(kept.first_source, Some(SourceVersion(30)), "the oldest source must name the slice");
		assert_eq!(
			watermark_in(&kept.layers, 4),
			vec![(SourceVersion(30), 80_000), (SourceVersion(31), 90_000)]
		);
		assert_eq!(
			watermark_in(&[(SourceVersion(31), kept.combined)], 4),
			vec![(SourceVersion(31), 90_000)],
			"the newest write must win"
		);
	}

	#[test]
	fn a_slice_without_layers_names_no_source_and_writes_nothing() {
		// A made up source would move the position of a slice that wrote nothing.
		let kept = kept_writes(Vec::new());

		assert!(kept.combined.is_empty());
		assert!(kept.layers.is_empty());
		assert_eq!(kept.first_source, None);
	}

	#[test]
	fn layers_that_all_emit_pass_through_unchanged() {
		// Carrying must be a no-op when nothing is dropped, otherwise every batched slice changes shape.
		let layers = kept_layers(
			vec![SourceVersion(30), SourceVersion(31)],
			vec![emitting(Some((4, 80_000))), emitting(Some((4, 90_000)))],
		);
		assert_eq!(versions(&layers), vec![30, 31]);
		assert_eq!(watermark_in(&layers, 4), vec![(SourceVersion(30), 80_000), (SourceVersion(31), 90_000)]);
	}
}

#[test]
fn every_checkpoint_of_a_unit_names_the_head_on_its_members_only() {
	// A member checkpoint without its head starts apart after a restart and applies old deletes twice.
	let te = TestEngine::new();
	let engine = te.inner().clone();
	let (head, behind, ahead) = (FlowId(901), FlowId(902), FlowId(903));
	engine.operator_state().checkpoint_set(ahead, checkpoint_at(50)).unwrap();
	let computer = SliceComputer::new(engine).with_members(Arc::from([(behind, ViewId(5)), (ahead, ViewId(6))]));

	let checkpoints = computer.unit_checkpoints(head, checkpoint_at(40)).unwrap();

	let named: Vec<(FlowId, u64, Option<FlowId>)> =
		checkpoints.iter().map(|(flow, at)| (*flow, at.version.0, at.head)).collect();
	assert_eq!(named, vec![(head, 40, None), (behind, 40, Some(head)), (ahead, 50, Some(head))]);
}
