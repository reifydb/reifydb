// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::commit::tracker::WriteTracker;
use reifydb_flow::context::FlowContext;
use reifydb_model::{
	common::{JoinType, TimeDomain, WindowKind, WindowSize},
	flow::{
		dag::FlowDag,
		operator::{FlowNode, LookupObject, OperatorDef},
		parameter::DeclaredParameter,
	},
	interface::{
		catalog::{
			flow::{FlowEdge, FlowId, OperatorId},
			id::{
				buffer::RingBufferId,
				object::{TableId, ViewId},
			},
		},
		change::Change,
		flow::OperatorCapability,
	},
	operator_with::{AggregateWith, ApplyWith, Emit, LookupWith, MemberWith, Windows},
};
use reifydb_rql_expression_compile::expression::parse_expression;
use reifydb_runtime::context::{RuntimeContext, spawner::Spawner};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{
	config::ExtensionParams,
	error::ValueError,
	value::{duration::Duration, identity::IdentityId, value_type::ValueType},
};

use crate::{
	engine::FlowEngineInner,
	operator::{
		BoxedHostOperator, HostOperator, OperatorOutput,
		host::HostContext,
		metrics::OperatorMetricsRegistry,
		provider::{EmptyOperatorProvider, OperatorProvider},
	},
	transaction::substrate::FlowSubstrate,
};

const FLOW: FlowId = FlowId(1);
const SOURCE: OperatorId = OperatorId(1);
const AGGREGATE: OperatorId = OperatorId(3);

const LOOKUP: OperatorId = OperatorId(4);
const SECOND_SOURCE: OperatorId = OperatorId(5);

#[test]
fn registering_an_aggregate_with_a_bad_percentile_literal_returns_the_create_error_instead_of_panicking() {
	let engine = TestEngine::new();
	engine.admin("CREATE NAMESPACE s");
	engine.admin("CREATE TABLE s::t { g: int32, latency: Option(float64) }");
	let create = engine.admin_err(
		"CREATE DEFERRED VIEW s::bad { g: int32, p: Option(float64) } AS { FROM s::t | aggregate { p: stats::approx_percentile(latency, 1.5, 0.01) } by { g } }",
	);

	let mut txn = engine.begin_command(IdentityId::system()).expect("a command transaction must open");
	let catalog = engine.catalog();
	let namespace = catalog
		.find_namespace_by_name(&mut Transaction::Command(&mut txn), "s")
		.expect("the namespace lookup must succeed")
		.expect("the namespace must exist");
	let table = catalog
		.find_table_by_name(&mut Transaction::Command(&mut txn), namespace.id(), "t")
		.expect("the table lookup must succeed")
		.expect("the table must exist");

	let mut builder = FlowDag::builder(FLOW);
	builder.add_node(FlowNode::new(
		SOURCE,
		OperatorDef::SourceTable {
			table: table.id,
			time_domain: TimeDomain::Processing,
		},
	));
	builder.add_node(FlowNode::new(
		AGGREGATE,
		OperatorDef::Aggregate {
			by: parse_expression("g").expect("the group key must parse"),
			map: parse_expression("p: stats::approx_percentile(latency, 1.5, 0.01)")
				.expect("the aggregation must parse"),
			with: AggregateWith {},
		},
	));
	builder.add_edge(FlowEdge::new(1, builder.id(), SOURCE, AGGREGATE)).expect("both edge ends must exist");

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

	let diagnostic = inner
		.register(&mut txn, builder.build())
		.expect_err("an aggregate call the flow cannot rewrite must fail registration")
		.diagnostic();
	assert_eq!(diagnostic.code, "FLOW_060", "the error must be the percentile range error: {diagnostic:?}");
	assert!(
		create.contains(&diagnostic.code),
		"register must report the code create reports, create said: {create}"
	);
	assert!(
		diagnostic.message.contains("aggregate output 'p'"),
		"the error must name the output like create does: {diagnostic:?}"
	);
}

fn lookup_engine_inner(engine: &TestEngine) -> FlowEngineInner {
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

fn table_id(engine: &TestEngine, txn: &mut CommandTransaction, name: &str) -> TableId {
	let catalog = engine.catalog();
	let namespace = catalog
		.find_namespace_by_name(&mut Transaction::Command(txn), "s")
		.expect("the namespace lookup must succeed")
		.expect("the namespace must exist");
	catalog.find_table_by_name(&mut Transaction::Command(txn), namespace.id(), name)
		.expect("the table lookup must succeed")
		.expect("the table must exist")
		.id
}

fn view_id(engine: &TestEngine, txn: &mut CommandTransaction, name: &str) -> ViewId {
	let catalog = engine.catalog();
	let namespace = catalog
		.find_namespace_by_name(&mut Transaction::Command(txn), "s")
		.expect("the namespace lookup must succeed")
		.expect("the namespace must exist");
	catalog.find_view_by_name(&mut Transaction::Command(txn), namespace.id(), name)
		.expect("the view lookup must succeed")
		.expect("the view must exist")
		.id()
}

fn ringbuffer_id(engine: &TestEngine, txn: &mut CommandTransaction, name: &str) -> RingBufferId {
	let catalog = engine.catalog();
	let namespace = catalog
		.find_namespace_by_name(&mut Transaction::Command(txn), "s")
		.expect("the namespace lookup must succeed")
		.expect("the namespace must exist");
	catalog.find_ringbuffer_by_name(&mut Transaction::Command(txn), namespace.id(), name)
		.expect("the ring buffer lookup must succeed")
		.expect("the ring buffer must exist")
		.id
}

fn lookup_flow(left: TableId, right: LookupObject, key: &str) -> FlowDag {
	let mut builder = FlowDag::builder(FLOW);
	builder.add_node(FlowNode::new(
		SOURCE,
		OperatorDef::SourceTable {
			table: left,
			time_domain: TimeDomain::Processing,
		},
	));
	builder.add_node(FlowNode::new(
		LOOKUP,
		OperatorDef::Lookup {
			join_type: JoinType::Inner,
			right,
			left: parse_expression(key).expect("the left key must parse"),
			alias: Some("r".to_string()),
			with: LookupWith {
				drop: None,
				forget: None,
				emit: Emit::Off,
				exact: false,
			},
		},
	));
	builder.add_edge(FlowEdge::new(1, builder.id(), SOURCE, LOOKUP)).expect("both edge ends must exist");
	builder.build()
}

#[test]
fn a_lookup_whose_left_key_is_text_against_an_int32_partition_column_fails_registration_with_lookup_003() {
	let engine = TestEngine::new();
	engine.admin("CREATE NAMESPACE s");
	engine.admin("CREATE TABLE s::l { k: utf8, a: int32 }");
	engine.admin("CREATE TABLE s::r { k: int32, b: int32 } WITH { partition: { by: { k } } }");

	let mut txn = engine.begin_command(IdentityId::system()).expect("a command transaction must open");
	let left = table_id(&engine, &mut txn, "l");
	let right = table_id(&engine, &mut txn, "r");

	let diagnostic = lookup_engine_inner(&engine)
		.register(&mut txn, lookup_flow(left, LookupObject::Table(right), "k"))
		.expect_err("a text key against an int32 partition column must fail registration")
		.diagnostic();
	assert_eq!(diagnostic.code, "LOOKUP_003", "got: {diagnostic:?}");
	assert!(
		diagnostic.message.contains(&ValueType::Utf8.to_string())
			&& diagnostic.message.contains(&ValueType::Int32.to_string()),
		"the message must name both types: {diagnostic:?}"
	);
}

#[test]
fn a_lookup_whose_int64_left_key_meets_an_int32_partition_column_registers() {
	let engine = TestEngine::new();
	engine.admin("CREATE NAMESPACE s");
	engine.admin("CREATE TABLE s::l { k: int64, a: int32 }");
	engine.admin("CREATE TABLE s::r { k: int32, b: int32 } WITH { partition: { by: { k } } }");

	let mut txn = engine.begin_command(IdentityId::system()).expect("a command transaction must open");
	let left = table_id(&engine, &mut txn, "l");
	let right = table_id(&engine, &mut txn, "r");

	lookup_engine_inner(&engine)
		.register(&mut txn, lookup_flow(left, LookupObject::Table(right), "k"))
		.expect("an int64 key against an int32 partition column must register");
}

#[test]
fn a_lookup_whose_text_left_key_meets_a_dictionary_partition_column_registers() {
	let engine = TestEngine::new();
	engine.admin("CREATE NAMESPACE s");
	engine.admin("CREATE DICTIONARY s::syms FOR utf8 AS uint16");
	engine.admin("CREATE TABLE s::l { mint: utf8, a: int32 }");
	engine.admin(
		"CREATE TABLE s::r { mint: utf8 with { dictionary: s::syms }, b: int32 } WITH { partition: { by: { dictionary::id(mint) } } }",
	);

	let mut txn = engine.begin_command(IdentityId::system()).expect("a command transaction must open");
	let left = table_id(&engine, &mut txn, "l");
	let right = table_id(&engine, &mut txn, "r");

	lookup_engine_inner(&engine)
		.register(&mut txn, lookup_flow(left, LookupObject::Table(right), "mint"))
		.expect("a text key against a dictionary text partition column must register");
}

#[test]
fn a_lookup_whose_text_left_key_meets_a_dictionary_ringbuffer_partition_column_registers() {
	let engine = TestEngine::new();
	engine.admin("CREATE NAMESPACE s");
	engine.admin("CREATE DICTIONARY s::keys FOR utf8 AS uint32");
	engine.admin("CREATE TABLE s::l { pool: utf8, a: int32 }");
	engine.admin(
		"CREATE RINGBUFFER s::info { pool: utf8 with { dictionary: s::keys }, b: int32 } WITH { capacity: 1, partition: { by: { dictionary::id(pool) } } }",
	);

	let mut txn = engine.begin_command(IdentityId::system()).expect("a command transaction must open");
	let left = table_id(&engine, &mut txn, "l");
	let right = ringbuffer_id(&engine, &mut txn, "info");

	lookup_engine_inner(&engine)
		.register(&mut txn, lookup_flow(left, LookupObject::RingBuffer(right), "pool"))
		.expect("a text key against a dictionary text ring buffer partition column must register");
}

#[test]
fn a_lookup_whose_text_left_key_meets_an_int32_ringbuffer_partition_column_fails_registration_with_lookup_003() {
	let engine = TestEngine::new();
	engine.admin("CREATE NAMESPACE s");
	engine.admin("CREATE TABLE s::l { k: utf8, a: int32 }");
	engine.admin("CREATE RINGBUFFER s::r { k: int32, b: int32 } WITH { capacity: 1, partition: { by: { k } } }");

	let mut txn = engine.begin_command(IdentityId::system()).expect("a command transaction must open");
	let left = table_id(&engine, &mut txn, "l");
	let right = ringbuffer_id(&engine, &mut txn, "r");

	let diagnostic = lookup_engine_inner(&engine)
		.register(&mut txn, lookup_flow(left, LookupObject::RingBuffer(right), "k"))
		.expect_err("a text key against an int32 ring buffer partition column must fail registration")
		.diagnostic();
	assert_eq!(diagnostic.code, "LOOKUP_003", "got: {diagnostic:?}");
}

#[test]
fn a_lookup_on_a_sorted_view_fails_registration_with_lookup_001() {
	let engine = TestEngine::new();
	engine.admin("CREATE NAMESPACE s");
	engine.admin("CREATE TABLE s::l { k: int32, a: int32 }");
	engine.admin("CREATE TABLE s::src { k: int32, b: int32 }");
	engine.admin(
		"CREATE DEFERRED VIEW s::sorted { k: int32, b: int32 } WITH { partition: { by: { k } } } AS { FROM s::src SORT { b } }",
	);

	let mut txn = engine.begin_command(IdentityId::system()).expect("a command transaction must open");
	let left = table_id(&engine, &mut txn, "l");
	let right = view_id(&engine, &mut txn, "sorted");

	let diagnostic = lookup_engine_inner(&engine)
		.register(&mut txn, lookup_flow(left, LookupObject::View(right), "k"))
		.expect_err("a sorted view must not be looked up")
		.diagnostic();
	assert_eq!(diagnostic.code, "LOOKUP_001", "got: {diagnostic:?}");
}

#[test]
fn a_lookup_on_a_ringbuffer_view_fails_registration_with_lookup_001() {
	let engine = TestEngine::new();
	engine.admin("CREATE NAMESPACE s");
	engine.admin("CREATE TABLE s::l { k: int32, a: int32 }");
	engine.admin("CREATE TABLE s::src { k: int32, b: int32 }");
	engine.admin(
		"CREATE DEFERRED RINGBUFFER VIEW s::rb { k: int32, b: int32 } WITH { capacity: 10, partition: { by: { k } } } AS { FROM s::src }",
	);

	let mut txn = engine.begin_command(IdentityId::system()).expect("a command transaction must open");
	let left = table_id(&engine, &mut txn, "l");
	let right = view_id(&engine, &mut txn, "rb");

	let diagnostic = lookup_engine_inner(&engine)
		.register(&mut txn, lookup_flow(left, LookupObject::View(right), "k"))
		.expect_err("a ring buffer view must not be looked up")
		.diagnostic();
	assert_eq!(diagnostic.code, "LOOKUP_001", "got: {diagnostic:?}");
}

#[test]
fn a_lookup_with_two_inputs_fails_registration_instead_of_reading_the_second_as_a_side() {
	let engine = TestEngine::new();
	engine.admin("CREATE NAMESPACE s");
	engine.admin("CREATE TABLE s::l { k: int32, a: int32 }");
	engine.admin("CREATE TABLE s::r { k: int32, b: int32 } WITH { partition: { by: { k } } }");

	let mut txn = engine.begin_command(IdentityId::system()).expect("a command transaction must open");
	let left = table_id(&engine, &mut txn, "l");
	let right = table_id(&engine, &mut txn, "r");

	let mut builder = FlowDag::builder(FLOW);
	builder.add_node(FlowNode::new(
		SOURCE,
		OperatorDef::SourceTable {
			table: left,
			time_domain: TimeDomain::Processing,
		},
	));
	builder.add_node(FlowNode::new(
		SECOND_SOURCE,
		OperatorDef::SourceTable {
			table: right,
			time_domain: TimeDomain::Processing,
		},
	));
	builder.add_node(FlowNode::new(
		LOOKUP,
		OperatorDef::Lookup {
			join_type: JoinType::Inner,
			right: LookupObject::Table(right),
			left: parse_expression("k").expect("the left key must parse"),
			alias: Some("r".to_string()),
			with: LookupWith {
				drop: None,
				forget: None,
				emit: Emit::Off,
				exact: false,
			},
		},
	));
	builder.add_edge(FlowEdge::new(1, builder.id(), SOURCE, LOOKUP)).expect("both edge ends must exist");
	builder.add_edge(FlowEdge::new(2, builder.id(), SECOND_SOURCE, LOOKUP)).expect("both edge ends must exist");

	let diagnostic = lookup_engine_inner(&engine)
		.register(&mut txn, builder.build())
		.expect_err("a lookup with two inputs must fail registration")
		.diagnostic();
	assert!(diagnostic.message.contains("Lookup"), "the error must name the lookup: {diagnostic:?}");
}

struct Passing {
	id: OperatorId,
}

impl HostOperator for Passing {
	fn id(&self) -> OperatorId {
		self.id
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		Ok(change.into())
	}
}

struct PassingProvider;

impl OperatorProvider for PassingProvider {
	fn parameters(&self, _operator: &str) -> Option<&[DeclaredParameter]> {
		None
	}

	fn provide(
		&self,
		operator_id: OperatorId,
		_params: &ExtensionParams,
		_with: &ApplyWith,
	) -> Result<BoxedHostOperator, ValueError> {
		Ok(Box::new(Passing {
			id: operator_id,
		}))
	}
}

fn member(state: u64, seconds: i64) -> MemberWith {
	MemberWith {
		state: OperatorId(state),
		window: WindowKind::Tumbling {
			size: WindowSize::Duration(Duration::from_milliseconds_const(seconds * 1_000)),
		},
		immutable: None,
	}
}

fn add_three_member_node(children: u64) -> Result<(), ValueError> {
	let engine = TestEngine::new();
	let mut inner = FlowEngineInner::new(
		engine.catalog(),
		engine.executor().routines.clone(),
		RuntimeContext::builder(Spawner::inline()).clock(engine.clock().clone()).build(),
		Arc::new(PassingProvider),
		FlowSubstrate::with_dictionary(
			engine.inner().dictionary_allocators(),
			engine.inner().operator_state(),
			WriteTracker::detached(),
		),
		OperatorMetricsRegistry::new(),
	);
	let node = OperatorId(2);
	let mut builder = FlowDag::builder(FLOW);
	builder.add_node(FlowNode::new(
		SOURCE,
		OperatorDef::SourceView {
			view: ViewId(9),
		},
	));
	builder.add_node(FlowNode::new(
		node,
		OperatorDef::Apply {
			operator: "split".to_string(),
			params: vec![],
			with: ApplyWith {
				windows: Windows::Members(vec![member(10, 1), member(11, 60), member(12, 3_600)]),
				..ApplyWith::default()
			},
		},
	));
	builder.add_edge(FlowEdge::new(1, FLOW, SOURCE, node)).expect("both edge ends must exist");
	for child in 0..children {
		let id = OperatorId(20 + child);
		builder.add_node(FlowNode::new(
			id,
			OperatorDef::Filter {
				conditions: vec![],
			},
		));
		builder.add_edge(FlowEdge::new(2 + child, FLOW, node, id)).expect("both edge ends must exist");
	}
	let flow = builder.build();
	inner.insert_operator(
		FLOW,
		SOURCE,
		Box::new(Passing {
			id: SOURCE,
		}),
	);

	let mut txn = engine.begin_command(IdentityId::system()).expect("a command transaction must open");
	inner.add(
		&mut Transaction::Command(&mut txn),
		&flow,
		flow.get_operator(&node).expect("the member node must be in the flow"),
		&Arc::new(FlowContext::default()),
	)
}

#[test]
fn a_node_with_three_members_and_two_children_fails_registration() {
	// A member without a child must stop registration, otherwise its rows have no view to reach.
	let err = add_three_member_node(2).expect_err("three members over two children must fail registration");

	assert!(
		err.to_string().contains("operator 2 declares 3 members but has 2 children"),
		"the error must name the operator, the member count and the child count, got: {err}"
	);
}

#[test]
fn a_node_with_three_members_and_three_children_registers() {
	// The count check must pass a matching node, otherwise no group can ever register.
	add_three_member_node(3).expect("three members over three children must register");
}
