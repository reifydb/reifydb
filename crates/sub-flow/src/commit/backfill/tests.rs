// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, mpsc};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::commit::tracker::WriteTracker;
use reifydb_engine_impl::engine::EngineInternals;
use reifydb_flow_async::{
	operator::{metrics::OperatorMetricsRegistry, provider::EmptyOperatorProvider},
	transaction::{FlowTransaction, substrate::FlowSubstrate},
};
use reifydb_model::{
	actors::pending::PendingWrite,
	commit::position::ReaderPosition,
	common::{JoinType, TimeDomain},
	flow::operator::LookupObject,
	interface::catalog::{flow::FlowEdge, id::object::TableId},
	key::{any::TaggedKey, ringbuffer::RingBufferMetadataKey},
	operator_with::LookupWith,
};
use reifydb_runtime::context::{RuntimeContext, spawner::Spawner, transaction::TransactionContext};
use reifydb_testing::{engine::TestEngine, prelude::*};
use reifydb_value::{util::cowvec::CowVec, value::partition::Partition};

use super::*;
use crate::{
	commit::{
		committer::{Committer, CommitterActor, CommitterMessage},
		quiescence::FlowMaterialization,
	},
	progress::tracker::FlowPositionTracker,
};

const LEFT_SOURCE: OperatorId = OperatorId(1);
const RIGHT_SOURCE: OperatorId = OperatorId(2);
const LOOKUP: OperatorId = OperatorId(3);

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn backfill_and_commit(te: &TestEngine) -> (CommitVersion, FlowMaterialization) {
	let engine = te.inner().clone();
	let mut query = engine.begin_query(IdentityId::system()).expect("query");
	let flow_id = engine
		.catalog()
		.list_flows_all(&mut Transaction::Query(&mut query))
		.expect("list flows")
		.first()
		.expect("one flow")
		.id;
	drop(query);

	let mut flow_engine = FlowEngineInner::new(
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
	);
	let mut txn = engine.begin_command(IdentityId::system()).expect("command");
	let flow = engine.catalog().get_flow_dag(&mut Transaction::Command(&mut txn), flow_id).expect("load flow");
	flow_engine.register(&mut txn, flow.clone()).expect("register");
	txn.rollback().expect("rollback registration probe");

	let (version, lease) = engine.acquire_current_snapshot_lease().expect("snapshot lease");
	let snapshot = Snapshot {
		version,
		lsn: Lsn::new(0),
		lease,
		cuts: HashMap::new(),
	};
	let reads = backfill_reads(&flow, &flow_engine, &snapshot, &FlowUpstreams::default());
	let mut progress = BackfillProgress::new(reads, u64::MAX);
	let (slice, _) = compute_backfill_piece(&engine, &mut flow_engine, &flow, &[], &snapshot, &mut progress)
		.expect("compute backfill");
	drop(snapshot);

	let materialization = FlowMaterialization::new(ReaderPosition::new(), FlowPositionTracker::new());
	let committer = Committer::new(
		engine.clone(),
		FlowPositionTracker::new(),
		materialization.clone(),
		engine.operator_state(),
	);
	let handle = engine.spawner().spawn_flow("backfill-test-committer", CommitterActor::new(committer));
	let (sender, receiver) = mpsc::channel();
	assert!(
		handle.actor_ref()
			.send(CommitterMessage::Slice {
				slice,
				reply: Box::new(move |result| {
					let _ = sender.send(result);
				}),
			})
			.is_ok(),
		"the committer must accept the backfill slice"
	);
	let committed =
		te.actor_system().await_message(&receiver, "backfill reply timed out").expect("commit backfill");
	(committed, materialization)
}

#[test]
fn a_backfill_reset_removes_every_ring_metadata_row_of_the_view() {
	let te = TestEngine::builder().with_commit_queue().build();
	te.admin("CREATE NAMESPACE app");
	te.admin("CREATE TABLE app::t { id: int32, val: int32 }");
	te.admin("CREATE DEFERRED VIEW app::v { id: int32, val: int32 } AS { FROM app::t MAP { id, val } }");
	let engine = te.inner().clone();
	let mut query = engine.begin_query(IdentityId::system()).expect("query");
	let flow = engine
		.catalog()
		.list_flow_dags_asc(&mut Transaction::Query(&mut query))
		.expect("list flows")
		.into_iter()
		.next()
		.expect("one flow");
	let view = flow.sink_views().next().expect("one sink view");
	let storage = engine.catalog().get_view(&mut Transaction::Query(&mut query), view).expect("view").storage_id();
	drop(query);
	let metadata_keys: [TaggedKey; 2] = [
		RingBufferMetadataKey::of(storage, None).into(),
		RingBufferMetadataKey::of(storage, Some(Partition::from_encoded(&[1]))).into(),
	];
	let mut seed = engine.begin_command(IdentityId::system()).expect("command");
	for metadata_key in &metadata_keys {
		seed.set(vec![(metadata_key.clone().into(), EncodedBytes(CowVec::new(vec![0; 16])))]).expect("seed");
	}
	seed.commit().expect("commit");

	let (version, lease) = engine.acquire_current_snapshot_lease().expect("snapshot lease");
	let mut txn = DeferredTransaction::new(DeferredParams {
		ctx: system_ctx(),
		version,
		pending: Pending::new(),
		query: Some(engine
			.multi()
			.begin_query_at_version(engine.multi().generate_transaction_id(), &lease)
			.expect("query")),
		state_query: Some(engine
			.multi()
			.begin_query_at_version(engine.multi().generate_transaction_id(), &lease)
			.expect("query")),
		catalog: engine.catalog(),
		interceptors: engine.create_interceptors(),
		clock: engine.clock().clone(),
		substrate: FlowSubstrate::with_dictionary(
			engine.dictionary_allocators(),
			engine.operator_state(),
			WriteTracker::detached(),
		),
		lookup: None,
	});
	clear_views(&engine, &mut txn, &flow, &lease, query_batch_size(&engine).expect("batch size"), u64::MAX)
		.expect("clear");
	for metadata_key in &metadata_keys {
		assert!(
			matches!(txn.pending().write_at(&metadata_key.encode()), Some(PendingWrite::Remove { .. })),
			"{metadata_key:?} must be removed"
		);
	}
}

#[test]
fn a_backfill_over_existing_rows_commits_them_and_advances_the_materialized_through() {
	let te = TestEngine::builder().with_commit_queue().build();
	te.admin("CREATE NAMESPACE app");
	te.admin("CREATE TABLE app::t { id: int32, val: int32 }");
	te.command("INSERT app::t [{id: 1, val: 10}, {id: 2, val: 20}, {id: 3, val: 30}]");
	te.admin("CREATE DEFERRED VIEW app::v { id: int32, val: int32 } AS { FROM app::t MAP { id, val } }");

	let (version, materialization) = backfill_and_commit(&te);

	assert_eq!(materialization.materialized_through(), version);
	assert_eq!(te.query("FROM app::v").first().map(|f| f.row_count()).unwrap_or(0), 3);
}

#[test]
fn a_lookup_right_input_is_not_fed_at_backfill_and_a_left_input_is() {
	let source = || OperatorDef::SourceTable {
		table: TableId::persistent(1),
		time_domain: TimeDomain::Processing,
	};
	let mut builder = FlowDag::builder(FlowId(1));
	builder.add_node(FlowNode::new(LEFT_SOURCE, source()));
	builder.add_node(FlowNode::new(RIGHT_SOURCE, source()));
	builder.add_node(FlowNode::new(
		LOOKUP,
		OperatorDef::Lookup {
			join_type: JoinType::Inner,
			right: LookupObject::Table(TableId::persistent(1)),
			left: Vec::new(),
			alias: None,
			with: LookupWith::default(),
		},
	));
	builder.add_edge(FlowEdge::new(1, builder.id(), LEFT_SOURCE, LOOKUP)).unwrap();
	builder.add_edge(FlowEdge::new(2, builder.id(), RIGHT_SOURCE, LOOKUP)).unwrap();

	let rights = lookup_right_inputs(&builder.build());

	assert!(rights.contains(&RIGHT_SOURCE));
	assert!(!rights.contains(&LEFT_SOURCE));
}
