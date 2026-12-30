// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, Mutex};

use reifydb_catalog_impl::testing_catalog;
use reifydb_codec::row::{
	bytes::RowBuilder,
	shape::{RowFamily, RowShape, RowShapeField, id::RowShapeId, registered::RegisteredRowShape},
	view::{Row, RowBase},
};
use reifydb_core::commit::tracker::WriteTracker;
use reifydb_model::{
	actors::pending::Pending,
	common::{JoinType, TimeDomain, WindowKind, WindowSize},
	flow::operator::{FlowNode, LookupObject, OperatorDef},
	interface::{
		catalog::{
			flow::FlowEdge,
			id::{
				buffer::SeriesId,
				object::{TableId, ViewId},
			},
		},
		change::{Diff, Diffs},
		flow::OperatorCapability,
	},
	operator_with::{ApplyWith, Emit, LookupWith, MemberWith, Windows},
};
use reifydb_runtime::context::{
	RuntimeContext,
	clock::{Clock, MockClock},
	spawner::Spawner,
	transaction::TransactionContext,
};
use reifydb_testing::{
	engine::TestEngine,
	flow::rows::{layout_of, rows_of},
};
use reifydb_transaction_api::{interceptor::interceptors::Interceptors, transaction::Transaction};
use reifydb_value::{
	factory::time::at_millis,
	value::{
		duration::Duration,
		identity::IdentityId,
		row_number::RowNumber,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use smallvec::{SmallVec, smallvec};

use super::*;
use crate::{
	operator::{
		BoxedHostOperator, HostOperator, InputOrder, OperatorOutput, TargetedDiffs, host::HostContext,
		metrics::OperatorMetricsRegistry, provider::EmptyOperatorProvider, sink::DurableSink,
	},
	transaction::{DeferredParams, deferred::DeferredTransaction, substrate::FlowSubstrate},
};

const SOURCE: OperatorId = OperatorId(1);

fn completeness_rows(rows: &[(u64, DateTime)]) -> Vec<Row> {
	// Must be stored rows: the reader finds columns by base field name, so bare rows would assert nothing.
	let shape = RowShape::new(
		RowFamily::Table,
		vec![
			RowShapeField::of("object_id", ValueType::Uint64),
			RowShapeField::of("complete_through", ValueType::DateTime),
		],
	);
	rows.iter()
		.enumerate()
		.map(|(i, (o, at))| {
			let mut builder = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
			shape.set_values(&mut builder, &[Value::Uint64(*o), Value::DateTime(*at)])
				.expect("test row value must encode");
			Row::new(
				smallvec![RowBase::new(builder.freeze_bytes(), shape.clone(), RowNumber(i as u64 + 1))],
				SmallVec::new(),
			)
		})
		.collect()
}

fn completeness_change(rows: &[(u64, DateTime)]) -> Change {
	let post = completeness_rows(rows);
	Change {
		origin: ChangeOrigin::Object(COMPLETENESS_OBJECT),
		version: ChangeVersion::from(CommitVersion(1)),
		diffs: smallvec![Diff::insert(post)],
		changed_at: DateTime::default(),
	}
}

fn deferred(engine: &TestEngine) -> DeferredTransaction {
	let parent = engine.begin_admin(IdentityId::system()).unwrap();
	let version = parent.version();
	DeferredTransaction::new(DeferredParams {
		ctx: Arc::new(TransactionContext::system(parent.multi.runtime_context())),
		version,
		pending: Pending::new(),
		query: Some(parent.multi.begin_query(parent.multi.generate_transaction_id()).unwrap()),
		state_query: Some(parent.multi.begin_query(parent.multi.generate_transaction_id()).unwrap()),
		catalog: testing_catalog(),
		interceptors: Interceptors::new(),
		clock: Clock::Mock(MockClock::from_millis(0)),
		substrate: FlowSubstrate::with_dictionary(
			parent.dictionary_allocators()
				.expect("admin transaction reached a flow without a dictionary registry"),
			engine.inner().operator_state(),
			WriteTracker::detached(),
		),
		lookup: None,
	})
}

#[test]
fn an_assertion_is_read_from_the_post_image() {
	let mut asserted = BTreeMap::new();

	collect_completeness(&completeness_change(&[(7, at_millis(9_000))]), &mut asserted).unwrap();

	assert_eq!(asserted, BTreeMap::from([(7u64, at_millis(9_000))]));
}

#[test]
fn a_deleted_completeness_row_asserts_nothing() {
	let pre = completeness_rows(&[(7, at_millis(9_000))]);
	let change = Change {
		origin: ChangeOrigin::Object(COMPLETENESS_OBJECT),
		version: ChangeVersion::from(CommitVersion(1)),
		diffs: smallvec![Diff::remove(pre)],
		changed_at: DateTime::default(),
	};
	let mut asserted = BTreeMap::new();

	collect_completeness(&change, &mut asserted).unwrap();

	assert!(asserted.is_empty());
}

#[test]
fn an_assertion_resolves_across_object_kinds_and_only_for_the_asserting_flow() {
	let sources = BTreeMap::from([(
		ObjectId::Series(SeriesId::persistent(9)),
		vec![(FlowId(1), OperatorId(3)), (FlowId(2), OperatorId(4))],
	)]);
	let asserted = BTreeMap::from([(9u64, at_millis(9_000))]);

	let arrivals = completeness_arrivals(&sources, FlowId(1), &asserted);

	assert_eq!(
		arrivals,
		vec![SourceArrival {
			source: OperatorId(3),
			at: at_millis(9_000)
		}]
	);
}

#[test]
fn an_assertion_for_an_object_this_flow_does_not_read_yields_no_arrival() {
	let sources = BTreeMap::from([(ObjectId::Table(TableId::persistent(5)), vec![(FlowId(2), OperatorId(4))])]);
	let asserted = BTreeMap::from([(5u64, at_millis(9_000))]);

	let arrivals = completeness_arrivals(&sources, FlowId(1), &asserted);

	assert!(arrivals.is_empty());
}

#[test]
fn a_visible_output_watermark_arrives_only_for_the_operators_of_the_reading_flow() {
	let object = ObjectId::View(ViewId(5));
	let sources = BTreeMap::from([(object, vec![(FlowId(1), OperatorId(3)), (FlowId(2), OperatorId(4))])]);
	let output_watermarks = OutputWatermarks::default();
	output_watermarks.publish(object, at_millis(9_000), CommitVersion(10));

	let (arrivals, _) = published_arrivals(
		&sources,
		&output_watermarks,
		FlowId(1),
		CommitVersion(20),
		&[(OperatorId(3), TimeDomain::Event), (OperatorId(4), TimeDomain::Event)],
	);

	assert_eq!(
		arrivals,
		vec![SourceArrival {
			source: OperatorId(3),
			at: at_millis(9_000)
		}]
	);
}

#[test]
fn a_output_watermark_stamped_at_the_readers_own_version_yields_no_arrival() {
	let object = ObjectId::View(ViewId(5));
	let sources = BTreeMap::from([(object, vec![(FlowId(1), OperatorId(3))])]);
	let output_watermarks = OutputWatermarks::default();
	output_watermarks.publish(object, at_millis(9_000), CommitVersion(10));

	assert!(published_arrivals(
		&sources,
		&output_watermarks,
		FlowId(1),
		CommitVersion(10),
		&[(OperatorId(3), TimeDomain::Event), (OperatorId(4), TimeDomain::Event)]
	)
	.0
	.is_empty());
	assert_eq!(
		published_arrivals(
			&sources,
			&output_watermarks,
			FlowId(1),
			CommitVersion(11),
			&[(OperatorId(3), TimeDomain::Event), (OperatorId(4), TimeDomain::Event)]
		)
		.0,
		vec![SourceArrival {
			source: OperatorId(3),
			at: at_millis(9_000)
		}],
		"one version past the stamp the same output watermark must fold, or nothing is ever folded at all"
	);
}

#[test]
fn a_table_source_no_flow_publishes_for_yields_no_arrival() {
	let object = ObjectId::Table(TableId::persistent(5));
	let sources = BTreeMap::from([(object, vec![(FlowId(1), OperatorId(3))])]);
	let output_watermarks = OutputWatermarks::default();

	let (arrivals, _) = published_arrivals(
		&sources,
		&output_watermarks,
		FlowId(1),
		CommitVersion(20),
		&[(OperatorId(3), TimeDomain::Event), (OperatorId(4), TimeDomain::Event)],
	);

	assert!(arrivals.is_empty());
}

#[test]
fn an_unpublished_view_is_reported_when_a_sibling_source_is_already_visible() {
	let stuck = ObjectId::View(ViewId(5));
	let live = ObjectId::View(ViewId(6));
	let sources =
		BTreeMap::from([(stuck, vec![(FlowId(1), OperatorId(3))]), (live, vec![(FlowId(1), OperatorId(4))])]);
	let output_watermarks = OutputWatermarks::default();
	output_watermarks.publish(live, at_millis(9_000), CommitVersion(10));

	let (_, silent) = published_arrivals(
		&sources,
		&output_watermarks,
		FlowId(1),
		CommitVersion(20),
		&[(OperatorId(3), TimeDomain::Event), (OperatorId(4), TimeDomain::Event)],
	);

	assert_eq!(silent, vec![stuck]);
}

#[test]
fn an_unpublished_view_read_only_by_an_uncounted_source_is_never_reported() {
	let stuck = ObjectId::View(ViewId(5));
	let live = ObjectId::View(ViewId(6));
	let sources =
		BTreeMap::from([(stuck, vec![(FlowId(1), OperatorId(3))]), (live, vec![(FlowId(1), OperatorId(4))])]);
	let output_watermarks = OutputWatermarks::default();
	output_watermarks.publish(live, at_millis(9_000), CommitVersion(10));

	let (_, silent) = published_arrivals(
		&sources,
		&output_watermarks,
		FlowId(1),
		CommitVersion(20),
		&[(OperatorId(4), TimeDomain::Event)],
	);

	assert!(silent.is_empty(), "an uncounted reader's view must not be named; found {silent:?}");
}

#[test]
fn an_unpublished_view_is_not_reported_while_no_source_is_visible_yet() {
	let stuck = ObjectId::View(ViewId(5));
	let other = ObjectId::View(ViewId(6));
	let sources =
		BTreeMap::from([(stuck, vec![(FlowId(1), OperatorId(3))]), (other, vec![(FlowId(1), OperatorId(4))])]);
	let output_watermarks = OutputWatermarks::default();

	let (arrivals, silent) = published_arrivals(
		&sources,
		&output_watermarks,
		FlowId(1),
		CommitVersion(20),
		&[(OperatorId(3), TimeDomain::Event), (OperatorId(4), TimeDomain::Event)],
	);

	assert!(arrivals.is_empty());
	assert!(silent.is_empty(), "a cold flow must name nothing; found {silent:?}");
}

#[test]
fn a_withheld_sibling_does_not_count_as_visible_and_keeps_the_report_silent() {
	let stuck = ObjectId::View(ViewId(5));
	let withheld = ObjectId::View(ViewId(6));
	let sources = BTreeMap::from([
		(stuck, vec![(FlowId(1), OperatorId(3))]),
		(withheld, vec![(FlowId(1), OperatorId(4))]),
	]);
	let output_watermarks = OutputWatermarks::default();
	output_watermarks.publish(withheld, at_millis(9_000), CommitVersion(20));

	let (arrivals, silent) = published_arrivals(
		&sources,
		&output_watermarks,
		FlowId(1),
		CommitVersion(20),
		&[(OperatorId(3), TimeDomain::Event), (OperatorId(4), TimeDomain::Event)],
	);

	assert!(arrivals.is_empty(), "an output watermark stamped at the reader's own version must not fold");
	assert!(silent.is_empty());
}

#[test]
fn an_unpublished_table_is_never_reported_even_beside_a_visible_source() {
	let table = ObjectId::Table(TableId::persistent(5));
	let live = ObjectId::View(ViewId(6));
	let sources =
		BTreeMap::from([(table, vec![(FlowId(1), OperatorId(3))]), (live, vec![(FlowId(1), OperatorId(4))])]);
	let output_watermarks = OutputWatermarks::default();
	output_watermarks.publish(live, at_millis(9_000), CommitVersion(10));

	let (_, silent) = published_arrivals(
		&sources,
		&output_watermarks,
		FlowId(1),
		CommitVersion(20),
		&[(OperatorId(3), TimeDomain::Event), (OperatorId(4), TimeDomain::Event)],
	);

	assert!(silent.is_empty());
}

#[test]
fn process_version_folds_a_published_output_watermark_into_the_source_watermark() {
	let engine = TestEngine::new();
	let mut inner = FlowEngineInner::new(
		engine.catalog(),
		engine.executor().routines.clone(),
		RuntimeContext::builder(Spawner::inline()).clock(engine.clock().clone()).build(),
		Arc::new(EmptyOperatorProvider),
		FlowSubstrate::with_dictionary(
			engine.inner().dictionary_allocators(),
			engine.inner().operator_state(),
			WriteTracker::detached(),
		),
		OperatorMetricsRegistry::new(),
	);
	let object = ObjectId::View(ViewId(9));
	let mut builder = FlowDag::builder(FlowId(1));
	builder.add_node(FlowNode::new(
		SOURCE,
		OperatorDef::SourceTable {
			table: TableId::persistent(9),
			time_domain: TimeDomain::Event,
		},
	));
	let flow = builder.build();
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), flow.clone()).unwrap();
	inner.sources.insert(object, vec![(FlowId(1), SOURCE)]);
	inner.add_sink(FlowId(2), OperatorId(4), object);
	inner.substrate.output_watermarks.publish(object, at_millis(30_000), CommitVersion(1));

	let mut txn = deferred(&engine);
	let topo = flow.topological_order();
	inner.process_version(&mut txn, &flow, FlowId(1), ChangeVersion::from(CommitVersion(5)), vec![], topo).unwrap();

	assert_eq!(
		SourceWatermarks::source_watermark(SOURCE, &mut txn).unwrap(),
		at_millis(30_000),
		"the published watermark must reach the flow watermark through process_version, not only the \
		 helper"
	);
}

fn lookup_flow(right: LookupObject) -> FlowDag {
	let mut builder = FlowDag::builder(FlowId(1));
	builder.add_node(FlowNode::new(
		SOURCE,
		OperatorDef::SourceTable {
			table: TableId::persistent(3),
			time_domain: TimeDomain::Event,
		},
	));
	builder.add_node(FlowNode::new(
		OperatorId(2),
		OperatorDef::Lookup {
			join_type: JoinType::Inner,
			right,
			left: vec![],
			alias: Some("price".to_string()),
			with: LookupWith {
				drop: None,
				forget: None,
				emit: Emit::Off,
				exact: false,
			},
		},
	));
	builder.add_edge(FlowEdge::new(1u64, FlowId(1), SOURCE, OperatorId(2))).unwrap();
	builder.build()
}

fn lookup_engine(engine: &TestEngine) -> FlowEngineInner {
	FlowEngineInner::new(
		engine.catalog(),
		engine.executor().routines.clone(),
		RuntimeContext::builder(Spawner::inline()).clock(engine.clock().clone()).build(),
		Arc::new(EmptyOperatorProvider),
		FlowSubstrate::with_dictionary(
			engine.inner().dictionary_allocators(),
			engine.inner().operator_state(),
			WriteTracker::detached(),
		),
		OperatorMetricsRegistry::new(),
	)
}

fn deferred_view(engine: &TestEngine) -> ViewId {
	engine.admin("CREATE NAMESPACE s");
	engine.admin("CREATE TABLE s::t { k: int32 }");
	engine.admin("CREATE DEFERRED VIEW s::v { k: int32 } AS { FROM s::t }");
	let mut query = engine.begin_query(IdentityId::system()).unwrap();
	let catalog = engine.catalog();
	let namespace = catalog
		.find_namespace_by_name(&mut Transaction::Query(&mut query), "s")
		.expect("the namespace lookup must succeed")
		.expect("the namespace must exist");
	catalog.find_view_by_name(&mut Transaction::Query(&mut query), namespace.id(), "v")
		.expect("the view lookup must succeed")
		.expect("the view must exist")
		.id()
}

#[test]
fn a_lookup_on_a_deferred_view_holds_the_flow_watermark_at_the_views_output_watermark() {
	// The lookup is added before registration, as add_core does, so its view's domain is resolved from the catalog.
	let engine = TestEngine::new();
	let mut inner = lookup_engine(&engine);
	let view_id = deferred_view(&engine);
	let view = ObjectId::View(view_id);
	let flow = lookup_flow(LookupObject::View(view_id));
	inner.add_lookup_source(FlowId(1), OperatorId(2), view);
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), flow.clone()).unwrap();
	inner.add_sink(FlowId(2), OperatorId(4), view);
	inner.substrate.output_watermarks.publish(view, at_millis(30_000), CommitVersion(1));

	let mut txn = deferred(&engine);
	SourceWatermarks::advance(SOURCE, &mut txn, at_millis(90_000)).unwrap();
	let topo = flow.topological_order();
	inner.process_version(&mut txn, &flow, FlowId(1), ChangeVersion::from(CommitVersion(5)), vec![], topo).unwrap();

	assert_eq!(
		inner.flow_watermark_sources(&flow).into_iter().map(|(id, _)| id).collect::<Vec<_>>(),
		vec![SOURCE, OperatorId(2)]
	);
	assert_eq!(
		SourceWatermarks::source_watermark(OperatorId(2), &mut txn).unwrap(),
		at_millis(30_000),
		"the view's published watermark must reach the lookup's own flow watermark"
	);
	assert_eq!(
		SourceWatermarks::flow_watermark(&inner.flow_watermark_sources(&flow), &mut txn).unwrap(),
		at_millis(30_000),
		"the flow watermark must be the min of the left source and the lookup's view, not the left alone"
	);
}

#[test]
fn a_lookup_on_a_table_never_holds_the_flow_watermark() {
	// A table lookup registers no lookup source, so only the left table source holds the watermark.
	let engine = TestEngine::new();
	let mut inner = lookup_engine(&engine);
	let flow = lookup_flow(LookupObject::Table(TableId::persistent(4)));
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), flow.clone()).unwrap();

	assert_eq!(inner.flow_watermark_sources(&flow).into_iter().map(|(id, _)| id).collect::<Vec<_>>(), vec![SOURCE]);
}

#[test]
fn dropping_a_lookup_flow_unregisters_its_flow_watermark_source() {
	// Removing the flow must drop every watermark source it registered, the lookup's included.
	let engine = TestEngine::new();
	let mut inner = lookup_engine(&engine);
	let view_id = deferred_view(&engine);
	let view = ObjectId::View(view_id);
	let flow = lookup_flow(LookupObject::View(view_id));
	inner.add_lookup_source(FlowId(1), OperatorId(2), view);
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), flow.clone()).unwrap();
	assert_eq!(
		inner.flow_watermark_sources(&flow).into_iter().map(|(id, _)| id).collect::<Vec<_>>(),
		vec![SOURCE, OperatorId(2)],
		"both sources must be registered, or their removal below proves nothing"
	);

	inner.remove_flow(FlowId(1));

	assert!(inner.lookup_sources.is_empty());
	assert_eq!(
		inner.flow_watermark_sources(&flow).into_iter().map(|(id, _)| id).collect::<Vec<_>>(),
		Vec::<OperatorId>::new()
	);
}

#[test]
fn process_version_folds_an_assertion_into_the_output_watermark() {
	let engine = TestEngine::new();
	let mut inner = FlowEngineInner::new(
		engine.catalog(),
		engine.executor().routines.clone(),
		RuntimeContext::builder(Spawner::inline()).clock(engine.clock().clone()).build(),
		Arc::new(EmptyOperatorProvider),
		FlowSubstrate::with_dictionary(
			engine.inner().dictionary_allocators(),
			engine.inner().operator_state(),
			WriteTracker::detached(),
		),
		OperatorMetricsRegistry::new(),
	);
	let mut builder = FlowDag::builder(FlowId(1));
	builder.add_node(FlowNode::new(
		SOURCE,
		OperatorDef::SourceSeries {
			series: SeriesId::persistent(9),
			time_domain: TimeDomain::Processing,
		},
	));
	let flow = builder.build();
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), flow.clone()).unwrap();
	inner.sources.insert(ObjectId::Series(SeriesId::persistent(9)), vec![(FlowId(1), SOURCE)]);

	let mut txn = deferred(&engine);
	let topo = flow.topological_order();
	inner.process_version(
		&mut txn,
		&flow,
		FlowId(1),
		ChangeVersion::from(CommitVersion(1)),
		vec![completeness_change(&[(9, at_millis(30_000))])],
		topo,
	)
	.unwrap();

	assert_eq!(
		SourceWatermarks::source_watermark(SOURCE, &mut txn).unwrap(),
		at_millis(30_000),
		"the assertion must reach the output watermark through process_version, not only the helper"
	);
}

#[test]
fn an_assertion_advances_a_source_that_produced_no_rows_in_the_commit() {
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);
	let sources = BTreeMap::from([(ObjectId::Series(SeriesId::persistent(9)), vec![(FlowId(1), SOURCE)])]);
	let asserted = BTreeMap::from([(9u64, at_millis(30_000))]);

	let arrivals = completeness_arrivals(&sources, FlowId(1), &asserted);
	capture_flow_watermark(&mut txn, &[(SOURCE, TimeDomain::Event)], &arrivals).unwrap();

	assert_eq!(
		SourceWatermarks::source_watermark(SOURCE, &mut txn).unwrap(),
		at_millis(30_000),
		"an assertion with no rows in the commit must still advance the source"
	);
}

#[test]
fn a_versions_own_rows_do_not_move_the_flow_watermark_the_operators_gate_against() {
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	capture_flow_watermark(
		&mut txn,
		&[(SOURCE, TimeDomain::Event)],
		&[SourceArrival {
			source: SOURCE,
			at: at_millis(5_000),
		}],
	)
	.unwrap();
	capture_flow_watermark(
		&mut txn,
		&[(SOURCE, TimeDomain::Event)],
		&[SourceArrival {
			source: SOURCE,
			at: at_millis(20_000),
		}],
	)
	.unwrap();

	assert_eq!(
		txn.flow_watermark(),
		Some(at_millis(5_000)),
		"the flow watermark must be the one that existed before this version's rows, not after them"
	);

	assert_eq!(
		SourceWatermarks::source_watermark(SOURCE, &mut txn).unwrap(),
		at_millis(20_000),
		"the version's rows must still have advanced the source, or the flow watermark is only stale \
		 because nothing was folded in at all"
	);
}

struct Recorder {
	id: OperatorId,
	order: InputOrder,
	calls: Arc<Mutex<Vec<Vec<ChangeOrigin>>>>,
}

impl HostOperator for Recorder {
	fn id(&self) -> OperatorId {
		self.id
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn input_order(&self) -> InputOrder {
		self.order
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		let origins = change
			.diffs
			.iter()
			.map(|diff| diff.origin().cloned().unwrap_or(change.origin.clone()))
			.collect();
		self.calls.lock().unwrap().push(origins);
		Ok(OperatorOutput::all(change.diffs, change.changed_at))
	}
}

fn recorder(id: OperatorId, order: InputOrder) -> (Box<Recorder>, Arc<Mutex<Vec<Vec<ChangeOrigin>>>>) {
	let calls = Arc::new(Mutex::new(Vec::new()));
	(
		Box::new(Recorder {
			id,
			order,
			calls: calls.clone(),
		}),
		calls,
	)
}

fn one_row_change(origin: ObjectId) -> Change {
	let layout = layout_of(&[("k", TypeSpec::bare(ValueType::Uint64))]);
	let post = rows_of(&layout, vec![vec![("k", Value::Uint64(1))]]);
	Change {
		origin: ChangeOrigin::Object(origin),
		version: ChangeVersion::from(CommitVersion(5)),
		diffs: smallvec![Diff::insert(post)],
		changed_at: DateTime::default(),
	}
}

#[test]
fn a_version_from_a_view_and_a_table_reaches_a_two_input_node_in_one_dispatch_right_first() {
	let engine = TestEngine::new();
	let mut inner = lookup_engine(&engine);
	let left = OperatorId(1);
	let right = OperatorId(2);
	let paired = OperatorId(3);
	let mut builder = FlowDag::builder(FlowId(1));
	builder.add_node(FlowNode::new(
		left,
		OperatorDef::SourceTable {
			table: TableId::persistent(9),
			time_domain: TimeDomain::Event,
		},
	));
	builder.add_node(FlowNode::new(
		right,
		OperatorDef::SourceTable {
			table: TableId::persistent(3),
			time_domain: TimeDomain::Processing,
		},
	));
	builder.add_node(FlowNode::new(
		paired,
		OperatorDef::Lookup {
			join_type: JoinType::Inner,
			right: LookupObject::Table(TableId::persistent(3)),
			left: vec![],
			alias: Some("price".to_string()),
			with: LookupWith {
				drop: None,
				forget: None,
				emit: Emit::On,
				exact: false,
			},
		},
	));
	builder.add_edge(FlowEdge::new(1u64, FlowId(1), left, paired)).unwrap();
	builder.add_edge(FlowEdge::new(2u64, FlowId(1), right, paired)).unwrap();
	let flow = builder.build();
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), flow.clone()).unwrap();
	inner.sources.insert(ObjectId::View(ViewId(9)), vec![(FlowId(1), left)]);
	inner.sources.insert(ObjectId::Table(TableId::persistent(3)), vec![(FlowId(1), right)]);
	let (left_op, _) = recorder(left, InputOrder::Declared);
	let (right_op, _) = recorder(right, InputOrder::Declared);
	let (paired_op, calls) = recorder(paired, InputOrder::Reversed);
	inner.insert_operator(FlowId(1), left, left_op);
	inner.insert_operator(FlowId(1), right, right_op);
	inner.insert_operator(FlowId(1), paired, paired_op);

	let mut txn = deferred(&engine);
	let topo = flow.topological_order();
	inner.process_version(
		&mut txn,
		&flow,
		FlowId(1),
		ChangeVersion::from(CommitVersion(5)),
		vec![
			one_row_change(ObjectId::View(ViewId(9))),
			one_row_change(ObjectId::Table(TableId::persistent(3))),
		],
		topo,
	)
	.unwrap();

	assert_eq!(
		*calls.lock().unwrap(),
		vec![vec![ChangeOrigin::Flow(right), ChangeOrigin::Flow(left)]],
		"one version must reach a two-input node in one dispatch with its right side first, not one run per \
		 origin kind"
	);
}

struct ToMember {
	id: OperatorId,
	members: usize,
	member: usize,
}

impl HostOperator for ToMember {
	fn id(&self) -> OperatorId {
		self.id
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		let mut members = vec![Diffs::new(); self.members];
		members[self.member] = change.diffs;
		Ok(OperatorOutput::targeted(TargetedDiffs::PerMember(members), change.changed_at))
	}
}

struct ToAll {
	id: OperatorId,
}

impl HostOperator for ToAll {
	fn id(&self) -> OperatorId {
		self.id
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		Ok(OperatorOutput::all(change.diffs, change.changed_at))
	}
}

struct ToEachMember {
	id: OperatorId,
	members: usize,
}

impl HostOperator for ToEachMember {
	fn id(&self) -> OperatorId {
		self.id
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		let members = (0..self.members)
			.map(|member| {
				let mut diffs = change.diffs.clone();
				for diff in diffs.iter_mut() {
					diff.set_origin(Some(ChangeOrigin::Flow(OperatorId(100 + member as u64))));
				}
				diffs
			})
			.collect();
		Ok(OperatorOutput::targeted(TargetedDiffs::PerMember(members), change.changed_at))
	}
}

type Calls = Arc<Mutex<Vec<Vec<ChangeOrigin>>>>;

fn member(state: u64, seconds: i64) -> MemberWith {
	MemberWith {
		state: OperatorId(state),
		window: WindowKind::Tumbling {
			size: WindowSize::Duration(Duration::from_milliseconds_const(seconds * 1_000)),
		},
		immutable: None,
	}
}

fn two_members() -> OperatorDef {
	OperatorDef::Apply {
		operator: "split".to_string(),
		params: vec![],
		with: ApplyWith {
			windows: Windows::Members(vec![member(10, 1), member(11, 60)]),
			..ApplyWith::default()
		},
	}
}

fn no_members() -> OperatorDef {
	OperatorDef::Filter {
		conditions: vec![],
	}
}

fn run_split(members: usize, member: usize) -> (Result<(), ValueError>, Calls, Calls) {
	run_split_on(
		two_members(),
		Box::new(ToMember {
			id: OperatorId(2),
			members,
			member,
		}),
	)
}

fn run_split_on(node: OperatorDef, operator: BoxedHostOperator) -> (Result<(), ValueError>, Calls, Calls) {
	let engine = TestEngine::new();
	let mut inner = lookup_engine(&engine);
	let source = OperatorId(1);
	let split = OperatorId(2);
	let first = OperatorId(3);
	let second = OperatorId(4);
	let mut builder = FlowDag::builder(FlowId(1));
	builder.add_node(FlowNode::new(
		source,
		OperatorDef::SourceTable {
			table: TableId::persistent(9),
			time_domain: TimeDomain::Event,
		},
	));
	builder.add_node(FlowNode::new(split, node));
	for id in [first, second] {
		builder.add_node(FlowNode::new(
			id,
			OperatorDef::Filter {
				conditions: vec![],
			},
		));
	}
	builder.add_edge(FlowEdge::new(1u64, FlowId(1), source, split)).unwrap();
	builder.add_edge(FlowEdge::new(2u64, FlowId(1), split, first)).unwrap();
	builder.add_edge(FlowEdge::new(3u64, FlowId(1), split, second)).unwrap();
	let flow = builder.build();
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), flow.clone()).unwrap();
	inner.sources.insert(ObjectId::View(ViewId(9)), vec![(FlowId(1), source)]);
	let (source_op, _) = recorder(source, InputOrder::Declared);
	let (first_op, first_calls) = recorder(first, InputOrder::Declared);
	let (second_op, second_calls) = recorder(second, InputOrder::Declared);
	inner.insert_operator(FlowId(1), source, source_op);
	inner.insert_operator(FlowId(1), split, operator);
	inner.insert_operator(FlowId(1), first, first_op);
	inner.insert_operator(FlowId(1), second, second_op);

	let mut txn = deferred(&engine);
	let topo = flow.topological_order();
	let result = inner.process_version(
		&mut txn,
		&flow,
		FlowId(1),
		ChangeVersion::from(CommitVersion(5)),
		vec![one_row_change(ObjectId::View(ViewId(9)))],
		topo,
	);
	(result.map(|_| ()), first_calls, second_calls)
}

#[test]
fn a_member_output_reaches_only_the_child_at_its_index() {
	// A member list must reach exactly the child at its index, otherwise one view of a group gets another's rows.
	let (result, first, second) = run_split(2, 1);

	result.unwrap();
	assert!(first.lock().unwrap().is_empty(), "the child at index 0 must not see rows emitted to member 1");
	assert_eq!(
		*second.lock().unwrap(),
		vec![vec![ChangeOrigin::Flow(OperatorId(2))]],
		"the child at index 1 must see the member 1 rows exactly once"
	);
}

#[test]
fn a_member_index_past_the_last_child_is_refused() {
	// A member index with no child must stop the flow, otherwise its rows are dropped without a trace.
	let (result, first, second) = run_split(3, 2);

	let err = result.expect_err("a member index past the last child must be an error");
	assert!(
		err.to_string().contains("operator 2 emitted to member 2 but has 2 children"),
		"the error must name the operator, the member and the child count, got: {err}"
	);
	assert!(first.lock().unwrap().is_empty(), "no child may run after a refused fan-out");
	assert!(second.lock().unwrap().is_empty(), "no child may run after a refused fan-out");
}

#[test]
fn a_member_output_from_a_node_without_members_is_refused() {
	// A plain node must never emit to a member, otherwise rows silently reach one child of an ordinary fan-out.
	let (result, first, second) = run_split_on(
		no_members(),
		Box::new(ToMember {
			id: OperatorId(2),
			members: 2,
			member: 1,
		}),
	);

	let err = result.expect_err("a member output from a node without members must be an error");
	assert!(
		err.to_string().contains("operator 2 emitted to member 1 but declares no members"),
		"the error must name the operator and the member, got: {err}"
	);
	assert!(first.lock().unwrap().is_empty(), "no child may run after a refused fan-out");
	assert!(second.lock().unwrap().is_empty(), "no child may run after a refused fan-out");
}

#[test]
fn an_output_for_all_children_from_a_node_with_members_is_refused() {
	// A member node must never emit to all, otherwise every view of a group gets every member's rows.
	let (result, first, second) = run_split_on(
		two_members(),
		Box::new(ToAll {
			id: OperatorId(2),
		}),
	);

	let err = result.expect_err("an output for all children from a node with members must be an error");
	assert!(
		err.to_string().contains("operator 2 emitted to all children but declares 2 members"),
		"the error must name the operator and the member count, got: {err}"
	);
	assert!(first.lock().unwrap().is_empty(), "no child may run after a refused fan-out");
	assert!(second.lock().unwrap().is_empty(), "no child may run after a refused fan-out");
}

#[test]
fn each_member_output_reaches_only_its_own_child() {
	// Child i must get member i's diffs and no other's, otherwise two views of a group swap or share rows.
	let (result, first, second) = run_split_on(
		two_members(),
		Box::new(ToEachMember {
			id: OperatorId(2),
			members: 2,
		}),
	);

	result.unwrap();
	assert_eq!(
		*first.lock().unwrap(),
		vec![vec![ChangeOrigin::Flow(OperatorId(100))]],
		"child 0 must see exactly the diff tagged for member 0"
	);
	assert_eq!(
		*second.lock().unwrap(),
		vec![vec![ChangeOrigin::Flow(OperatorId(101))]],
		"child 1 must see exactly the diff tagged for member 1"
	);
}

struct RowCounter {
	id: OperatorId,
	fail_on: Option<usize>,
	calls: Arc<Mutex<Vec<usize>>>,
}

impl RowCounter {
	fn count(&self, change: &Change) -> Result<(), ValueError> {
		let mut calls = self.calls.lock().unwrap();
		calls.push(change.row_count());
		if self.fail_on == Some(calls.len()) {
			return Err(internal_error!("call {} fails", calls.len()));
		}
		Ok(())
	}
}

impl HostOperator for RowCounter {
	fn id(&self) -> OperatorId {
		self.id
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		self.count(&change)?;
		Ok(OperatorOutput::all(change.diffs, change.changed_at))
	}
}

impl DurableSink for RowCounter {
	fn id(&self) -> OperatorId {
		self.id
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _txn: &mut DeferredTransaction, change: Change) -> Result<Change, ValueError> {
		self.count(&change)?;
		Ok(Change::from_flow(self.id, change.version, Vec::new(), change.changed_at))
	}
}

fn run_rows(rows: u64, fail_on: Option<usize>) -> (Result<u32, ValueError>, [Vec<usize>; 3]) {
	let engine = TestEngine::new();
	let mut inner = lookup_engine(&engine);
	let ids = [OperatorId(1), OperatorId(2), OperatorId(3)];
	let mut builder = FlowDag::builder(FlowId(1));
	builder.add_node(FlowNode::new(
		ids[0],
		OperatorDef::SourceTable {
			table: TableId::persistent(9),
			time_domain: TimeDomain::Event,
		},
	));
	builder.add_node(FlowNode::new(ids[1], no_members()));
	builder.add_node(FlowNode::new(ids[2], no_members()));
	builder.add_edge(FlowEdge::new(1u64, FlowId(1), ids[0], ids[1])).unwrap();
	builder.add_edge(FlowEdge::new(2u64, FlowId(1), ids[1], ids[2])).unwrap();
	let flow = builder.build();
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), flow.clone()).unwrap();
	inner.sources.insert(ObjectId::View(ViewId(9)), vec![(FlowId(1), ids[0])]);
	let calls = [(); 3].map(|_| Arc::new(Mutex::new(Vec::new())));
	let counter = |at: usize, fail_on: Option<usize>| {
		Box::new(RowCounter {
			id: ids[at],
			fail_on,
			calls: calls[at].clone(),
		})
	};
	inner.insert_operator(FlowId(1), ids[0], counter(0, None));
	inner.insert_operator(FlowId(1), ids[1], counter(1, fail_on));
	inner.operators.remove(&(FlowId(1), ids[2]));
	inner.durable_sinks.insert((FlowId(1), ids[2]), counter(2, None));

	let layout = layout_of(&[("k", TypeSpec::bare(ValueType::Uint64))]);
	let post = rows_of(&layout, (0..rows).map(|k| vec![("k", Value::Uint64(k))]).collect());
	let result = inner.process_version(
		&mut deferred(&engine),
		&flow,
		FlowId(1),
		ChangeVersion::from(CommitVersion(5)),
		vec![Change {
			origin: ChangeOrigin::Object(ObjectId::View(ViewId(9))),
			version: ChangeVersion::from(CommitVersion(5)),
			diffs: smallvec![Diff::insert(post)],
			changed_at: DateTime::default(),
		}],
		flow.topological_order(),
	);
	(result, calls.map(|calls| calls.lock().unwrap().clone()))
}

#[test]
fn no_operator_and_no_sink_gets_more_than_ten_thousand_rows_in_one_call() {
	// Without the limit one large commit decides how much memory a single operator call needs.
	let (result, calls) = run_rows(25_000, None);
	result.unwrap();
	assert_eq!(calls, [(); 3].map(|_| vec![10_000, 10_000, 5_000]));
}

#[test]
fn a_change_of_ten_thousand_rows_is_one_call() {
	let (result, calls) = run_rows(10_000, None);
	result.unwrap();
	assert_eq!(calls, [(); 3].map(|_| vec![10_000]));
}

#[test]
fn an_error_in_a_later_batch_fails_the_apply_and_stops_the_flow() {
	// Rows of the batches before the failure must never reach the next operator.
	let (result, calls) = run_rows(35_000, Some(2));
	let err = result.expect_err("a failed batch must fail the whole apply");
	assert!(err.to_string().contains("call 2 fails"), "the error must be the operator's own, got: {err}");
	assert_eq!(calls[1], vec![10_000, 10_000]);
	assert!(calls[2].is_empty());
}
