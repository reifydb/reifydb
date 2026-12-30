// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	ops::Bound,
	slice::from_ref,
	sync::{
		Arc,
		atomic::{AtomicUsize, Ordering},
	},
};

use reifydb_codec::row::{
	bytes::read_shape_id,
	layout::RowLayout,
	shape::{RowFamily, id::RowShapeId, registered::RegisteredRowShape},
	view::Row,
};
use reifydb_core::commit::tracker::WriteTracker;
use reifydb_flow::operator::{sink::table::TableSink, source::catalog_layout};
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	actors::pending::PendingWrite,
	common::{ChangeVersion, CommitVersion, SourceVersion},
	default::flow::LOOKUP_CACHE_ENTRIES_TESTING,
	interface::{
		catalog::{
			dictionary::Dictionary,
			id::{column::ColumnId, object::ViewId},
			partition::PartitionColumn,
			ringbuffer::RingBuffer,
			table::Table,
			view::{TableView, View, ViewKind},
		},
		change::{Change, Diff},
	},
	key::{any::TaggedKey, row::partitioned::StoragePartitionedRowKey},
	metrics::{heap::DropCounts, scan::PageRequests},
	partition::{layout::PartitionLayout, partition_of_exact_values},
	row::row_shape_from_columns,
	state::timer::{StateStore, TimerKind},
};
use reifydb_rql_expression_compile::expression::parse_expression;
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_testing::{
	engine::TestEngine,
	flow::rows::{layout_of, row_values, rows_of},
};
use reifydb_transaction_api::multi::RangeScope;
use reifydb_value::{
	factory::time::{at_millis, secs},
	util::hash::xxh3_128,
	value::{
		Value,
		constraint::{Constraint, TypeConstraint},
		dictionary::DictionaryEntryId,
		identity::IdentityId,
		partition::Partition,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType, scalar::ScalarType, type_spec::TypeSpec},
	},
};

use super::*;
use crate::{
	operator::{
		HostOperator,
		host::TxnHostContext,
		lookup::{
			forget::FORGET_BATCH,
			store::{StoredRead, decode_read, read_key},
		},
		sink::DurableSink,
	},
	timer::{extension::TimerExtension, wheel::TimerWheel},
	transaction::{
		FlowTransaction, LookupAt, LookupContext, LookupVersions, ViewLayers, deferred::DeferredTransaction,
		substrate::tests::persist, tests::FlowTxn,
	},
};

const OP: u64 = 77;
const LEFT: u64 = 76;
const RIGHT: u64 = 75;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

struct NoProducer;

impl LookupVersions for NoProducer {
	fn view_version(&self, _view: ViewId, _source: SourceVersion) -> Option<CommitVersion> {
		None
	}

	fn view_commit_through(&self, _view: ViewId, _commit: CommitVersion) -> Option<CommitVersion> {
		None
	}
}

fn right_table(engine: &TestEngine, dictionary: bool) -> Table {
	engine.admin("CREATE NAMESPACE t");
	if dictionary {
		engine.admin("CREATE DICTIONARY t::d FOR utf8 AS uint32");
		engine.admin(
			"CREATE TABLE t::r { k: utf8 with { dictionary: t::d }, v: int32 } WITH { partition: { by: { dictionary::id(k) } } }",
		);
	} else {
		engine.admin("CREATE TABLE t::r { k: utf8, v: int32 } WITH { partition: { by: { k } } }");
	}
	let catalog = engine.inner().catalog();
	let namespace = catalog.cache().find_namespace_by_name_at("t", CommitVersion(u64::MAX)).expect("namespace t");
	catalog.cache().find_table_by_name_at(namespace.id(), "r", CommitVersion(u64::MAX)).expect("table t::r")
}

fn dictionary_of(engine: &TestEngine) -> Dictionary {
	let catalog = engine.inner().catalog();
	let namespace = catalog.cache().find_namespace_by_name_at("t", CommitVersion(u64::MAX)).expect("namespace t");
	catalog.cache()
		.find_dictionary_by_name_at(namespace.id(), "d", CommitVersion(u64::MAX))
		.expect("dictionary t::d")
}

fn put_right(engine: &TestEngine, key: &str, value: i32) -> CommitVersion {
	engine.command(&format!("INSERT t::r [{{ k: '{key}', v: {value} }}]"));
	engine.inner().current_version().expect("current version")
}

fn left_schema() -> RowLayout {
	layout_of(&[("lk", TypeSpec::bare(ValueType::Utf8))])
}

fn left_layout() -> RowLayout {
	layout_of(&[
		("lk", TypeSpec::bare(ValueType::Utf8)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	])
}

fn with_left(op: LookupOperator, left: RowLayout) -> LookupOperator {
	let right = op.right_layout.clone();
	op.with_input_layouts(Some(left), right)
}

fn with_right(op: LookupOperator, right: RowLayout) -> LookupOperator {
	let left = op.left_layout.clone();
	op.with_input_layouts(left, Some(right))
}

fn output(op: &LookupOperator) -> RowLayout {
	op.output_layout().unwrap().expect("a lookup declares its output layout")
}

fn lookup(table: &Table, join_type: JoinType, forget: Option<Duration>) -> LookupOperator {
	lookup_with(table, join_type, forget, forget)
}

fn lookup_with(
	table: &Table,
	join_type: JoinType,
	drop_span: Option<Duration>,
	forget: Option<Duration>,
) -> LookupOperator {
	let op = LookupOperator::new(LookupConfig {
		operator: OperatorId(OP),
		left_node: OperatorId(LEFT),
		right_node: None,
		right_kept: Vec::new(),
		emit_after: None,
		exact: true,
		join_type,
		right: LookupObject::Table(table.id),
		deferred: true,
		storage: StorageId::from(table.id),
		columns: table.columns.clone(),
		partition_by: table.partition_by.clone(),
		shape: row_shape_from_columns(RowFamily::Table, &table.columns),
		left: parse_expression("lk").expect("the left key parses"),
		left_user_layout: left_schema(),
		right_user_layout: catalog_layout(&table.columns).unwrap(),
		alias: Some("r".to_string()),
		left_drop: drop_span,
		left_forget: forget,
		routines: Routines::empty(),
		runtime_context: RuntimeContext::testing(0, 1),
		ctx: Arc::new(FlowContext::default()),
		writes: WriteTracker::detached().register(StorageId::from(table.id)),
		cache_entries: LOOKUP_CACHE_ENTRIES_TESTING as usize,
	})
	.expect("the lookup operator must build");
	with_left(op, left_layout())
}

fn ringbuffer_lookup(ringbuffer: &RingBuffer) -> LookupOperator {
	let op = LookupOperator::new(LookupConfig {
		operator: OperatorId(OP),
		left_node: OperatorId(LEFT),
		right_node: None,
		right_kept: Vec::new(),
		emit_after: None,
		exact: true,
		join_type: JoinType::Left,
		right: LookupObject::RingBuffer(ringbuffer.id),
		deferred: false,
		storage: StorageId::RingBuffer(ringbuffer.id),
		columns: ringbuffer.columns.clone(),
		partition_by: ringbuffer.partition_by.clone(),
		shape: row_shape_from_columns(RowFamily::RingBuffer, &ringbuffer.columns),
		left: parse_expression("lk").expect("the left key parses"),
		left_user_layout: left_schema(),
		right_user_layout: catalog_layout(&ringbuffer.columns).unwrap(),
		alias: Some("r".to_string()),
		left_drop: None,
		left_forget: None,
		routines: Routines::empty(),
		runtime_context: RuntimeContext::testing(0, 1),
		ctx: Arc::new(FlowContext::default()),
		writes: WriteTracker::detached().register(StorageId::RingBuffer(ringbuffer.id)),
		cache_entries: LOOKUP_CACHE_ENTRIES_TESTING as usize,
	})
	.expect("the lookup operator must build");
	with_left(op, left_layout())
}

fn txn_at(engine: &TestEngine, version: CommitVersion) -> DeferredTransaction {
	engine.flow_txn().at(version).catalog(engine.inner().catalog()).deferred()
}

fn rows(keys: &[Option<&str>], numbers: &[u64], at: DateTime) -> Vec<Row> {
	let lk = TypeSpec {
		value_type: ValueType::Utf8,
		optional: keys.iter().any(Option::is_none),
	};
	let layout = layout_of(&[
		("lk", lk),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	]);
	let rows = keys
		.iter()
		.zip(numbers)
		.map(|(key, number)| {
			vec![
				(
					"lk",
					match key {
						Some(key) => Value::Utf8(key.to_string()),
						None => Value::None {
							inner: ValueType::Utf8,
						},
					},
				),
				(SystemColumn::RowNumbers.name(), Value::Uint64(*number)),
				(SystemColumn::Time.name(), Value::DateTime(at)),
			]
		})
		.collect();
	rows_of(&layout, rows)
}

fn run(op: &mut LookupOperator, txn: &mut DeferredTransaction, source: CommitVersion, diff: Diff) -> Vec<Diff> {
	let change = Change::from_flow(OperatorId(LEFT), ChangeVersion::from(source), vec![diff], DateTime::default());
	op.apply(&mut TxnHostContext::new(txn, OperatorId(OP)), change).unwrap().diffs.iter().cloned().collect()
}

fn commit(engine: &TestEngine, txn: &mut DeferredTransaction) {
	let taken = txn.take_pending();
	persist(&engine.inner().operator_state(), &taken);
}

fn stored_read(txn: &mut DeferredTransaction, row: u64) -> Option<StoredRead> {
	let stored = TxnHostContext::new(txn, OperatorId(OP))
		.state_get(from_ref(&read_key(RowNumber(row))))
		.unwrap()
		.pop()
		.flatten();
	stored.map(|stored| decode_read(&stored).unwrap())
}

fn stores_a_right_row(txn: &mut DeferredTransaction, row: u64) -> bool {
	stored_read(txn, row).is_some_and(|read| read.right.is_some())
}

fn cell(op: &LookupOperator, rows: &[Row], name: &str, row: usize) -> Value {
	row_values(&output(op), rows, name)[row].clone()
}

fn only_insert(diffs: &[Diff]) -> Arc<[Row]> {
	assert_eq!(diffs.len(), 1, "exactly one diff expected, got {diffs:?}");
	match &diffs[0] {
		Diff::Insert {
			post,
			..
		} => post.clone(),
		other => panic!("expected an insert, got {other:?}"),
	}
}

fn only_remove(diffs: &[Diff]) -> Arc<[Row]> {
	assert_eq!(diffs.len(), 1, "exactly one diff expected, got {diffs:?}");
	match &diffs[0] {
		Diff::Remove {
			pre,
			..
		} => pre.clone(),
		other => panic!("expected a remove, got {other:?}"),
	}
}

fn stored_partitions(engine: &TestEngine, storage: StorageId) -> Vec<(Partition, EncodedBytes)> {
	let query = engine.inner().multi().begin_query(engine.inner().multi().generate_transaction_id()).unwrap();
	query.range_partitioned_row(&system_ctx(), storage, Bound::Unbounded, Bound::Unbounded, RangeScope::All, 16)
		.map(|row| {
			let row = row.unwrap();
			let key: StoragePartitionedRowKey = row.key;
			(key.partition.0, row.bytes)
		})
		.collect()
}

fn commit_flow_pending(engine: &TestEngine, txn: &mut DeferredTransaction) {
	let pending = txn.take_pending();
	let mut cmd = engine.begin_admin(IdentityId::system()).unwrap();
	for (key, write) in pending.iter_sorted() {
		let key = TaggedKey::decode(key).unwrap();
		match write {
			PendingWrite::Set(value) => cmd.set(vec![(key.clone(), value.clone())]).unwrap(),
			PendingWrite::Remove {
				..
			} => cmd.remove(vec![(key.clone(), None)]).unwrap(),
		};
	}
	cmd.commit().unwrap();
}

#[test]
#[allow(clippy::disallowed_methods)]
fn lookup_partition_equals_the_partition_a_table_and_a_view_stored() {
	let engine = TestEngine::new();
	let table = right_table(&engine, true);
	let version = put_right(&engine, "a", 1);
	let stored = stored_partitions(&engine, StorageId::from(table.id));
	assert_eq!(stored.len(), 1, "the table must hold the one inserted row");

	let mut txn = txn_at(&engine, version);
	let mut host = TxnHostContext::new(&mut txn, OperatorId(OP));
	let partition = PartitionLookup::new(&table.columns, &table.partition_by, false)
		.partition(&mut host, &mut DictionaryMemo::default(), &[Value::Utf8("a".to_string())])
		.unwrap();
	assert_eq!(partition, Some(stored[0].0.clone()), "the table row must be found under the lookup's partition");
	assert_ne!(
		partition,
		Some(partition_of_exact_values(&[Value::Utf8("a".to_string())]).unwrap()),
		"a dictionary column must not hash its plain value"
	);

	assert_eq!(
		read_shape_id(&stored[0].1),
		table.row_shape,
		"a table row written by the engine must carry the catalog-derived shape"
	);

	let dictionary = dictionary_of(&engine);
	let namespace =
		engine.inner().catalog().cache().find_namespace_by_name_at("t", CommitVersion(u64::MAX)).unwrap();
	let view_columns = vec![
		Column {
			id: ColumnId(901),
			name: "k".to_string(),
			constraint: TypeConstraint::with_constraint(
				ValueType::Utf8,
				Constraint::Dictionary(dictionary.id, dictionary.id_type.clone()),
			),
			properties: vec![],
			auto_increment: false,
			dictionary_id: Some(dictionary.id),
		},
		Column {
			id: ColumnId(902),
			name: "v".to_string(),
			constraint: TypeConstraint::of(ValueType::Int32),
			properties: vec![],
			auto_increment: false,
			dictionary_id: None,
		},
	];
	let view = View::Table(TableView {
		id: ViewId(900),
		namespace: namespace.id(),
		name: "pv".to_string(),
		kind: ViewKind::Deferred,
		columns: view_columns.clone(),
		row_shape: RowShapeId(1),
		primary_key: None,
		partition_by: vec![PartitionColumn::stored("k")],
		sort: vec![],
	});
	let storage = view.storage_id();
	let input_layout = layout_of(&[
		("k", TypeSpec::bare(ValueType::Utf8)),
		("v", TypeSpec::bare(ValueType::Int32)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	]);
	let view_shape =
		RegisteredRowShape::new(row_shape_from_columns(RowFamily::Table, &view_columns), RowShapeId(900));
	let mut sink = TableSink::new(
		OperatorId(OP + 1),
		view,
		"ns::view".to_string(),
		view_shape.clone(),
		RuntimeContext::testing(0, 1),
	)
	.with_input_layout(Some(input_layout.clone()));
	let stamp = Value::DateTime(DateTime::from_nanos(1_000));
	let input = rows_of(
		&input_layout,
		vec![vec![
			("k", Value::Utf8("a".to_string())),
			("v", Value::Int32(5)),
			(SystemColumn::RowNumbers.name(), Value::Uint64(1)),
			(SystemColumn::Time.name(), stamp),
		]],
	);
	let mut sink_txn = txn_at(&engine, version);
	DurableSink::apply(
		&mut sink,
		&mut sink_txn,
		Change::from_flow(
			OperatorId(LEFT),
			ChangeVersion::from(version),
			vec![Diff::insert(input)],
			DateTime::default(),
		),
	)
	.unwrap();
	commit_flow_pending(&engine, &mut sink_txn);

	let stored = stored_partitions(&engine, storage);
	assert_eq!(stored.len(), 1, "the view sink must have written the one row");
	let later = engine.inner().current_version().unwrap();
	let mut txn = txn_at(&engine, later);
	let mut host = TxnHostContext::new(&mut txn, OperatorId(OP));
	let partition = PartitionLookup::new(&view_columns, &[PartitionColumn::stored("k")], false)
		.partition(&mut host, &mut DictionaryMemo::default(), &[Value::Utf8("a".to_string())])
		.unwrap();
	assert_eq!(partition, Some(stored[0].0.clone()), "the view row must be found under the lookup's partition");
	assert_eq!(
		read_shape_id(&stored[0].1),
		view_shape.id(),
		"a view row written by the sink must carry the shape it was registered with"
	);
}

fn paired_value_for_a_row_from_an_older_source(exact: bool) -> Value {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let source = put_right(&engine, "a", 10);
	let step = put_right(&engine, "a", 20);
	let mut op = lookup(&table, JoinType::Inner, None);
	op.config.exact = exact;
	let mut txn = txn_at(&engine, step);
	let out = only_insert(&run(&mut op, &mut txn, source, Diff::insert(rows(&[Some("a")], &[7], at_millis(5)))));
	cell(&op, &out, "r_v", 0)
}

#[test]
fn an_exact_lookup_pairs_with_the_right_side_as_of_the_rows_own_source() {
	assert_eq!(paired_value_for_a_row_from_an_older_source(true), Value::Int32(10));
}

#[test]
fn a_lookup_that_opted_out_of_exact_pairs_with_the_right_side_at_its_step_end() {
	assert_eq!(paired_value_for_a_row_from_an_older_source(false), Value::Int32(20));
}

#[test]
fn a_re_emitting_lookup_pairs_a_new_row_at_its_step_end() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let source = put_right(&engine, "a", 10);
	let step = put_right(&engine, "a", 20);
	let mut op = re_emitting(&table, JoinType::Inner, None);
	let mut txn = txn_at(&engine, step);
	let out = only_insert(&run(&mut op, &mut txn, source, Diff::insert(rows(&[Some("a")], &[7], at_millis(5)))));
	assert_eq!(cell(&op, &out, "r_v", 0), Value::Int32(20));
}

#[test]
fn a_re_emitting_lookup_never_pairs_with_a_right_row_committed_after_its_step() {
	// A right row read early must never be published: its later removal can fold away, and the pair would stay
	// forever.
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let step = put_right(&engine, "a", 10);
	let ahead = put_right(&engine, "a", 20);
	for mut op in [re_emitting(&table, JoinType::Inner, None), delayed(&table, Duration::from_hours(1).unwrap())] {
		let mut txn = txn_at(&engine, step);
		txn.snapshot = ahead;
		let left = Diff::insert(rows(&[Some("a")], &[7], at_millis(5)));
		let out = only_insert(&run(&mut op, &mut txn, step, left));
		assert_eq!(cell(&op, &out, "r_v", 0), Value::Int32(10));
	}
}

#[test]
fn an_inner_lookup_returns_the_right_row_of_its_partition() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	put_right(&engine, "b", 20);
	let version = put_right(&engine, "a", 10);
	let mut op = lookup(&table, JoinType::Inner, None);
	let mut txn = txn_at(&engine, version);

	let out = only_insert(&run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("a")], &[7], at_millis(5)))));

	assert_eq!(out.len(), 1);
	assert_eq!(cell(&op, &out, "lk", 0), Value::Utf8("a".to_string()));
	assert_eq!(cell(&op, &out, "r_k", 0), Value::Utf8("a".to_string()));
	assert_eq!(cell(&op, &out, "r_v", 0), Value::Int32(10), "the row of partition a, not of b");
	assert_eq!(
		row_values(&output(&op), &out, SystemColumn::RowNumbers.name()),
		vec![Value::Uint64(7)],
		"the output id is the left row's own number, so it never depends on the order rows arrive in"
	);
	assert!(stores_a_right_row(&mut txn, 7), "MD28: the published right row is stored per published row");
}

#[test]
fn an_inner_lookup_with_no_match_emits_and_stores_nothing() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let version = put_right(&engine, "a", 10);
	let mut op = lookup(&table, JoinType::Inner, Some(Duration::from_seconds(10).unwrap()));
	let mut txn = txn_at(&engine, version);

	let out = run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("zz"), None], &[7, 8], at_millis(5))));

	assert!(out.is_empty(), "no output for an unmatched or none key, got {out:?}");
	assert_eq!(stored_read(&mut txn, 7), None);
	assert_eq!(stored_read(&mut txn, 8), None);
}

#[test]
fn a_left_lookup_with_no_match_keeps_the_row_with_none_right_columns() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let version = put_right(&engine, "a", 10);
	let mut op = lookup(&table, JoinType::Left, None);
	let mut txn = txn_at(&engine, version);

	let published = only_insert(&run(
		&mut op,
		&mut txn,
		version,
		Diff::insert(rows(&[Some("zz"), None], &[7, 8], at_millis(5))),
	));

	assert_eq!(published.len(), 2, "both rows are kept");
	assert_eq!(cell(&op, &published, "lk", 0), Value::Utf8("zz".to_string()));
	assert!(matches!(cell(&op, &published, "r_v", 0), Value::None { .. }), "right columns are none");
	assert!(matches!(cell(&op, &published, "r_k", 1), Value::None { .. }));
	assert!(stored_read(&mut txn, 7).is_some_and(|read| read.right.is_none()), "no right row to keep for 7");
	assert!(stored_read(&mut txn, 8).is_some_and(|read| read.right.is_none()), "no right row to keep for 8");

	let retracted = only_remove(&run(
		&mut op,
		&mut txn,
		version,
		Diff::remove(rows(&[Some("zz"), None], &[7, 8], at_millis(5))),
	));
	assert_eq!(retracted, published, "the retraction is exactly the published rows");
	assert_eq!(stored_read(&mut txn, 7), None, "the undo deletes the stored read");
}

#[test]
fn a_none_left_key_never_pairs_with_a_right_row_whose_partition_key_is_none() {
	// A none key must never match, even though a right row is stored under the plain none partition.
	let engine = TestEngine::new();
	engine.admin("CREATE NAMESPACE t");
	engine.admin("CREATE TABLE t::r { k: Option(utf8), v: int32 } WITH { partition: { by: { k } } }");
	let catalog = engine.inner().catalog();
	let namespace = catalog.cache().find_namespace_by_name_at("t", CommitVersion(u64::MAX)).expect("namespace t");
	let table = catalog
		.cache()
		.find_table_by_name_at(namespace.id(), "r", CommitVersion(u64::MAX))
		.expect("table t::r");
	engine.command("INSERT t::r [{ k: none, v: 10 }]");
	let version = engine.inner().current_version().expect("current version");
	let stored = stored_partitions(&engine, StorageId::from(table.id));
	assert_eq!(stored.len(), 1, "the right table must hold the one none-keyed row");
	assert_eq!(
		stored[0].0,
		PartitionLayout::of(&table.columns, &table.partition_by)
			.partition_of_constants(&[Value::none()])
			.unwrap(),
		"the right row must sit under the plain none partition"
	);

	let mut inner = lookup(&table, JoinType::Inner, None);
	let mut txn = txn_at(&engine, version);
	let out = run(&mut inner, &mut txn, version, Diff::insert(rows(&[None], &[7], at_millis(5))));
	assert!(out.is_empty(), "an inner lookup must drop a none-keyed left row, got {out:?}");
	assert_eq!(stored_read(&mut txn, 7), None, "an inner lookup must store nothing for a none key");

	let mut left = lookup(&table, JoinType::Left, None);
	let mut txn = txn_at(&engine, version);
	let published =
		only_insert(&run(&mut left, &mut txn, version, Diff::insert(rows(&[None], &[8], at_millis(5)))));
	assert_eq!(published.len(), 1, "a left lookup must keep the none-keyed row");
	assert!(
		matches!(cell(&left, &published, "r_v", 0), Value::None { .. }),
		"the right columns must be none, not 10"
	);
	assert!(stored_read(&mut txn, 8).is_some_and(|read| read.right.is_none()), "no right row is kept for 8");
}

#[test]
fn a_retraction_after_the_right_row_changed_returns_the_published_row() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let first = put_right(&engine, "a", 10);
	let mut op = lookup(&table, JoinType::Inner, None);
	let mut txn = txn_at(&engine, first);
	let published =
		only_insert(&run(&mut op, &mut txn, first, Diff::insert(rows(&[Some("a")], &[7], at_millis(5)))));
	commit(&engine, &mut txn);
	assert_eq!(cell(&op, &published, "r_v", 0), Value::Int32(10));

	let second = put_right(&engine, "a", 11);
	let mut txn = txn_at(&engine, second);
	let fresh = only_insert(&run(&mut op, &mut txn, second, Diff::insert(rows(&[Some("a")], &[8], at_millis(6)))));
	assert_eq!(cell(&op, &fresh, "r_v", 0), Value::Int32(11), "a new left row sees the newest right row");

	let retracted =
		only_remove(&run(&mut op, &mut txn, second, Diff::remove(rows(&[Some("a")], &[7], at_millis(5)))));

	assert_eq!(retracted, published, "the retraction must equal the published row, not the newest");
	assert_eq!(stored_read(&mut txn, 7), None);
	assert!(stores_a_right_row(&mut txn, 8), "only row 8's read remains");
}

#[test]
fn an_update_retracts_the_old_pairing_and_publishes_the_new_one() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	put_right(&engine, "a", 10);
	let version = put_right(&engine, "b", 30);
	let mut op = lookup(&table, JoinType::Inner, None);
	let mut txn = txn_at(&engine, version);
	run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("a")], &[7], at_millis(5))));

	let out = run(
		&mut op,
		&mut txn,
		version,
		Diff::update(rows(&[Some("a")], &[7], at_millis(5)), rows(&[Some("b")], &[7], at_millis(6))),
	);

	assert_eq!(out.len(), 1, "one update, got {out:?}");
	let Diff::Update {
		pre,
		post,
		..
	} = &out[0]
	else {
		panic!("expected an update, got {:?}", out[0]);
	};
	assert_eq!(cell(&op, pre, "r_v", 0), Value::Int32(10));
	assert_eq!(cell(&op, post, "r_v", 0), Value::Int32(30));

	let out = run(
		&mut op,
		&mut txn,
		version,
		Diff::update(rows(&[Some("b")], &[7], at_millis(6)), rows(&[Some("zz")], &[7], at_millis(7))),
	);
	let removed = only_remove(&out);
	assert_eq!(cell(&op, &removed, "r_v", 0), Value::Int32(30), "an inner update to no match is a remove");
	assert_eq!(stored_read(&mut txn, 7), None);
}

#[test]
fn an_in_place_update_keeps_the_left_row_number_as_output_id() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	put_right(&engine, "a", 10);
	let version = put_right(&engine, "b", 30);
	let mut op = lookup(&table, JoinType::Inner, None);
	let mut txn = txn_at(&engine, version);
	let published =
		only_insert(&run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("a")], &[7], at_millis(5)))));
	let minted = row_values(&output(&op), &published, SystemColumn::RowNumbers.name())[0].clone();

	let out = run(
		&mut op,
		&mut txn,
		version,
		Diff::update(rows(&[Some("a")], &[7], at_millis(5)), rows(&[Some("b")], &[7], at_millis(6))),
	);

	let Diff::Update {
		pre,
		post,
		..
	} = &out[0]
	else {
		panic!("expected an update, got {out:?}");
	};
	assert_eq!(
		row_values(&output(&op), pre, SystemColumn::RowNumbers.name()),
		vec![minted.clone()],
		"the pre is the published row"
	);
	assert_eq!(
		row_values(&output(&op), post, SystemColumn::RowNumbers.name()),
		vec![minted],
		"the post reuses the pre's id, no fresh mint"
	);
}

#[test]
fn a_dictionary_miss_is_no_match_and_the_dictionary_does_not_grow() {
	let engine = TestEngine::new();
	let table = right_table(&engine, true);
	let version = put_right(&engine, "a", 10);
	let dictionary = dictionary_of(&engine);
	let mut op = lookup(&table, JoinType::Inner, None);
	let mut txn = txn_at(&engine, version);

	let matched =
		only_insert(&run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("a")], &[6], at_millis(5)))));
	assert_eq!(cell(&op, &matched, "r_k", 0), Value::Utf8("a".to_string()), "dictionary ids decode back");

	let out = run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("nope")], &[7], at_millis(5))));
	assert!(out.is_empty(), "a value missing from the dictionary matches nothing");
	let mut host = TxnHostContext::new(&mut txn, OperatorId(OP));
	assert_eq!(
		host.dictionary_find(dictionary.id, &[Value::Utf8("nope".to_string())]).unwrap().pop().flatten(),
		None,
		"the miss must not have interned the value"
	);
}

fn id_rows(dictionary: DictionaryId, id: DictionaryEntryId, number: u64, at: DateTime) -> (RowLayout, Vec<Row>) {
	let typed = FieldType::from;
	let layout = RowLayout::overlay([
		(
			"lk".to_string(),
			FieldType {
				dictionary_id: Some(dictionary),
				..typed(ValueType::DictionaryId(ScalarType::Utf8))
			},
		),
		(SystemColumn::RowNumbers.name().to_string(), typed(ValueType::Uint64)),
		(SystemColumn::Time.name().to_string(), typed(ValueType::DateTime)),
	])
	.unwrap();
	let values = vec![Value::dictionary_id(id, ScalarType::Utf8), Value::Uint64(number), Value::DateTime(at)];
	(layout, vec![Row::new(Default::default(), values.into())])
}

#[test]
fn a_left_key_in_the_right_dictionary_stays_an_id_and_still_finds_its_row() {
	let engine = TestEngine::new();
	let table = right_table(&engine, true);
	let version = put_right(&engine, "a", 10);
	let dictionary = dictionary_of(&engine);
	let mut txn = txn_at(&engine, version);
	let id = TxnHostContext::new(&mut txn, OperatorId(OP))
		.dictionary_find(dictionary.id, &[Value::Utf8("a".to_string())])
		.unwrap()
		.pop()
		.flatten()
		.expect("the right row interned its key");
	let left = id_rows(dictionary.id, id, 6, at_millis(5));
	let mut op = lookup(&table, JoinType::Inner, None);
	op.left_kept = vec![("lk".to_string(), dictionary.id)];
	op.config.left_user_layout = left.0.clone();
	let (layout, left) = left;
	let mut op = with_left(op, layout);

	let out = only_insert(&run(&mut op, &mut txn, version, Diff::insert(left)));

	assert_eq!(
		cell(&op, &out, "lk", 0),
		Value::dictionary_id(id, ScalarType::Utf8),
		"the left key must reach the output as its id"
	);
	assert_eq!(
		cell(&op, &out, "r_v", 0),
		Value::Int32(10),
		"the id must hash to the partition the row was stored in"
	);
}

#[test]
fn a_left_key_in_another_dictionary_is_decoded_and_hashed_by_its_text() {
	let engine = TestEngine::new();
	let table = right_table(&engine, true);
	let version = put_right(&engine, "a", 10);
	let dictionary = dictionary_of(&engine);
	engine.admin("CREATE DICTIONARY t::other FOR UTF8 AS UINT32");
	let namespace = engine
		.inner()
		.catalog()
		.cache()
		.find_namespace_by_name_at("t", CommitVersion(u64::MAX))
		.expect("namespace t");
	let other = engine
		.inner()
		.catalog()
		.cache()
		.find_dictionary_by_name_at(namespace.id(), "other", CommitVersion(u64::MAX))
		.expect("dictionary t::other");
	let mut txn = txn_at(&engine, version);
	let id = TxnHostContext::new(&mut txn, OperatorId(OP))
		.dictionary_find(dictionary.id, &[Value::Utf8("a".to_string())])
		.unwrap()
		.pop()
		.flatten()
		.expect("the right row interned its key");
	let left = id_rows(other.id, id, 6, at_millis(5));
	let partitions = PartitionLookup::new(&table.columns, &table.partition_by, false);
	let mut host = TxnHostContext::new(&mut txn, OperatorId(OP));
	let (layout, left) = left;
	let column = (Some(layout.columns()[0].field_type.clone()), vec![left[0].value(layout.columns()[0].slot)]);
	let mut memo = DictionaryMemo::default();

	let keys = partitions.keys(&mut host, &mut memo, &[column], 1).unwrap();

	let hashed_as_stored = PartitionLayout::of(&table.columns, &table.partition_by)
		.partition_of_constants(&[Value::dictionary_id(id, ScalarType::Utf8)])
		.unwrap();
	assert!(
		!matches!(&keys[0], RowKey::Found(partition) if *partition == hashed_as_stored),
		"an id from another dictionary must not hash as if it were this dictionary's id"
	);
}

fn resolves_for(op: &mut LookupOperator, txn: &mut DeferredTransaction, source: CommitVersion, diff: Diff) -> usize {
	let change = Change::from_flow(OperatorId(LEFT), ChangeVersion::from(source), vec![diff], DateTime::default());
	let mut host = TxnHostContext::new(txn, OperatorId(OP));
	op.apply(&mut host, change).unwrap();
	host.dictionary_resolves
}

#[test]
fn a_change_reads_the_right_dictionary_once_whatever_its_matched_row_count() {
	for count in [1u64, 4] {
		let engine = TestEngine::new();
		let table = right_table(&engine, true);
		put_right(&engine, "a", 10);
		let version = put_right(&engine, "b", 20);
		let mut op = lookup(&table, JoinType::Inner, None);
		let mut txn = txn_at(&engine, version);
		let numbers: Vec<u64> = (1..=count).collect();
		let pre_keys: Vec<Option<&str>> = numbers.iter().map(|_| Some("a")).collect();
		let post_keys: Vec<Option<&str>> = numbers.iter().map(|_| Some("b")).collect();

		let inserted =
			resolves_for(&mut op, &mut txn, version, Diff::insert(rows(&pre_keys, &numbers, at_millis(5))));
		let updated = resolves_for(
			&mut op,
			&mut txn,
			version,
			Diff::update(rows(&pre_keys, &numbers, at_millis(5)), rows(&post_keys, &numbers, at_millis(6))),
		);

		assert_eq!((inserted, updated), (1, 1), "{count} matched rows");
	}
}

#[test]
fn an_undo_below_the_held_lease_retracts_the_stored_row() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let first = put_right(&engine, "a", 10);
	let mut op = lookup(&table, JoinType::Inner, None);
	let mut txn = txn_at(&engine, first);
	run(&mut op, &mut txn, first, Diff::insert(rows(&[Some("a")], &[7], at_millis(5))));
	commit(&engine, &mut txn);
	let second = put_right(&engine, "a", 11);

	let mut txn = txn_at(&engine, second);
	txn.lookup = Some(LookupContext {
		versions: Arc::new(NoProducer),
		floor: second,
	});
	let retracted =
		only_remove(&run(&mut op, &mut txn, second, Diff::remove(rows(&[Some("a")], &[7], at_millis(5)))));
	assert_eq!(
		cell(&op, &retracted, "r_v", 0),
		Value::Int32(10),
		"the retraction is the published row, not the newest"
	);
}

#[test]
fn a_forgotten_left_row_frees_its_read_version() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let version = put_right(&engine, "a", 10);
	let mut op = lookup(&table, JoinType::Inner, Some(Duration::from_seconds(10).unwrap()));
	let mut txn = txn_at(&engine, version);
	run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("a")], &[7], at_millis(5_000))));
	run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("a")], &[8], at_millis(30_000))));

	let timer = Timer {
		due: at_millis(20_000),
		kind: TimerKind::ForgetPass,
		key: LookupForget::timer_key(),
	};
	txn.disarm_timer(OperatorId(OP), &timer).unwrap();
	let emitted = op.on_timer(&mut TxnHostContext::new(&mut txn, OperatorId(OP)), timer).unwrap();

	assert!(emitted.is_none(), "a forget emits nothing");
	assert_eq!(stored_read(&mut txn, 7), None, "row 7 is past event time + forget and is freed");
	assert!(stores_a_right_row(&mut txn, 8), "row 8 outlives the fire");
	let out = run(&mut op, &mut txn, version, Diff::remove(rows(&[Some("a")], &[7], at_millis(5_000))));
	assert!(out.is_empty(), "a forgotten row has nothing left to retract");
}

fn re_emitting(table: &Table, join_type: JoinType, forget: Option<Duration>) -> LookupOperator {
	let mut op = lookup(table, join_type, forget);
	op.config.right_node = Some(OperatorId(RIGHT));
	op.config.exact = false;
	with_right(op, right_rows_layout())
}

fn right_rows_layout() -> RowLayout {
	layout_of(&[("k", TypeSpec::bare(ValueType::Utf8))])
}

fn right_rows(key: &str) -> Vec<Row> {
	rows_of(&right_rows_layout(), vec![vec![("k", Value::Utf8(key.to_string()))]])
}

fn run_right(op: &mut LookupOperator, txn: &mut DeferredTransaction, source: CommitVersion, diff: Diff) -> Vec<Diff> {
	let change = Change::from_flow(OperatorId(RIGHT), ChangeVersion::from(source), vec![diff], DateTime::default());
	let mut host = TxnHostContext::new(txn, OperatorId(OP));
	op.apply(&mut host, change).unwrap().diffs.iter().cloned().collect()
}

#[test]
fn a_late_right_row_publishes_the_waiting_left_row_once() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let empty = put_right(&engine, "other", 1);
	let mut op = re_emitting(&table, JoinType::Inner, None);
	let mut txn = txn_at(&engine, empty);
	let out = run(&mut op, &mut txn, empty, Diff::insert(rows(&[Some("a")], &[7], at_millis(5))));
	assert!(out.is_empty(), "an inner row with no right row publishes nothing yet");
	commit(&engine, &mut txn);

	let arrived = put_right(&engine, "a", 10);
	let mut txn = txn_at(&engine, arrived);
	let published = only_insert(&run_right(&mut op, &mut txn, arrived, Diff::insert(right_rows("a"))));
	assert_eq!(cell(&op, &published, "lk", 0), Value::Utf8("a".to_string()));
	assert_eq!(cell(&op, &published, "r_v", 0), Value::Int32(10));

	let again = run_right(&mut op, &mut txn, arrived, Diff::insert(right_rows("a")));
	assert!(again.is_empty(), "the read did not change, so nothing may be emitted");
}

#[test]
fn a_right_change_updates_the_held_row_and_a_later_retract_returns_the_new_value() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let first = put_right(&engine, "a", 10);
	let mut op = re_emitting(&table, JoinType::Inner, None);
	let mut txn = txn_at(&engine, first);
	let published =
		only_insert(&run(&mut op, &mut txn, first, Diff::insert(rows(&[Some("a")], &[7], at_millis(5)))));
	commit(&engine, &mut txn);

	let second = put_right(&engine, "a", 11);
	let mut txn = txn_at(&engine, second);
	let out = run_right(&mut op, &mut txn, second, Diff::insert(right_rows("a")));
	let [
		Diff::Update {
			pre,
			post,
			..
		},
	] = out.as_slice()
	else {
		panic!("a changed right row must update the held row, got {out:?}");
	};
	assert_eq!(cell(&op, pre, "r_v", 0), Value::Int32(10));
	assert_eq!(cell(&op, post, "r_v", 0), Value::Int32(11));
	assert_eq!(
		row_values(&output(&op), post, SystemColumn::RowNumbers.name()),
		row_values(&output(&op), &published, SystemColumn::RowNumbers.name()),
		"the output row number must survive a re-emit"
	);

	let retracted =
		only_remove(&run(&mut op, &mut txn, second, Diff::remove(rows(&[Some("a")], &[7], at_millis(5)))));
	assert_eq!(cell(&op, &retracted, "r_v", 0), Value::Int32(11));
	commit(&engine, &mut txn);

	let third = put_right(&engine, "a", 12);
	let mut txn = txn_at(&engine, third);
	let out = run_right(&mut op, &mut txn, third, Diff::insert(right_rows("a")));
	assert!(out.is_empty(), "a removed left row must have left the index");
}

#[test]
fn a_right_row_going_away_retracts_an_inner_row_and_blanks_a_left_row() {
	for (join_type, expect_insert) in [(JoinType::Inner, false), (JoinType::Left, true)] {
		let engine = TestEngine::new();
		let table = right_table(&engine, false);
		let first = put_right(&engine, "a", 10);
		let mut op = re_emitting(&table, join_type, None);
		let mut txn = txn_at(&engine, first);
		only_insert(&run(&mut op, &mut txn, first, Diff::insert(rows(&[Some("a")], &[7], at_millis(5)))));
		commit(&engine, &mut txn);

		engine.command("DELETE t::r FILTER k == 'a'");
		let gone = engine.inner().current_version().expect("current version");
		let mut txn = txn_at(&engine, gone);
		let out = run_right(&mut op, &mut txn, gone, Diff::remove(right_rows("a")));

		assert!(
			matches!(out.first(), Some(Diff::Remove { .. })),
			"the matched row must be retracted, got {out:?}"
		);
		assert_eq!(
			out.iter().any(|diff| matches!(diff, Diff::Insert { .. })),
			expect_insert,
			"only a left lookup keeps the row, with none: {out:?}"
		);
	}
}

#[test]
fn a_forgotten_left_row_leaves_the_index_and_is_never_re_emitted() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let first = put_right(&engine, "a", 10);
	let mut op = re_emitting(&table, JoinType::Inner, Some(Duration::from_seconds(10).unwrap()));
	let mut txn = txn_at(&engine, first);
	run(&mut op, &mut txn, first, Diff::insert(rows(&[Some("a")], &[7], at_millis(5_000))));
	run(&mut op, &mut txn, first, Diff::insert(rows(&[Some("a")], &[8], at_millis(30_000))));
	let timer = Timer {
		due: at_millis(20_000),
		kind: TimerKind::ForgetPass,
		key: LookupForget::timer_key(),
	};
	txn.disarm_timer(OperatorId(OP), &timer).unwrap();
	op.on_timer(&mut TxnHostContext::new(&mut txn, OperatorId(OP)), timer).unwrap();
	commit(&engine, &mut txn);

	let second = put_right(&engine, "a", 11);
	let mut txn = txn_at(&engine, second);
	let out = run_right(&mut op, &mut txn, second, Diff::insert(right_rows("a")));

	let [
		Diff::Update {
			post,
			..
		},
	] = out.as_slice()
	else {
		panic!("only the live row may re-emit, got {out:?}");
	};
	assert_eq!(post.len(), 1);
	assert_eq!(cell(&op, post, "r_v", 0), Value::Int32(11));
}

#[test]
fn a_right_change_that_leaves_a_left_row_unmatched_emits_nothing() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let empty = put_right(&engine, "other", 1);
	let mut op = re_emitting(&table, JoinType::Left, None);
	let mut txn = txn_at(&engine, empty);
	only_insert(&run(&mut op, &mut txn, empty, Diff::insert(rows(&[Some("a")], &[7], at_millis(5)))));
	commit(&engine, &mut txn);

	let mut txn = txn_at(&engine, empty);
	let out = run_right(&mut op, &mut txn, empty, Diff::remove(right_rows("a")));

	assert!(out.is_empty(), "no right row before and none after is no change: {out:?}");
}

fn delayed(table: &Table, delay: Duration) -> LookupOperator {
	let mut op = re_emitting(table, JoinType::Inner, None);
	op.config.emit_after = Some(delay);
	op
}

fn tick(op: &mut LookupOperator, txn: &mut DeferredTransaction) -> Vec<Diff> {
	let mut host = TxnHostContext::new(txn, OperatorId(OP));
	op.on_tick(&mut host).unwrap().map_or_else(Vec::new, |change| change.diffs.iter().cloned().collect())
}

#[test]
fn a_delayed_right_change_sends_nothing_until_its_time_and_then_the_newest_value_once() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let first = put_right(&engine, "a", 10);
	let mut op = delayed(&table, Duration::from_hours(1).unwrap());
	let mut txn = txn_at(&engine, first);
	only_insert(&run(&mut op, &mut txn, first, Diff::insert(rows(&[Some("a")], &[7], at_millis(5)))));
	commit(&engine, &mut txn);

	put_right(&engine, "a", 11);
	let newest = put_right(&engine, "a", 12);
	let mut txn = txn_at(&engine, newest);
	assert!(run_right(&mut op, &mut txn, newest, Diff::insert(right_rows("a"))).is_empty());
	assert!(run_right(&mut op, &mut txn, newest, Diff::insert(right_rows("a"))).is_empty());
	assert_eq!(op.waiting.len(), 1, "one key waits however many changes arrive");
	assert!(tick(&mut op, &mut txn).is_empty(), "nothing is due for an hour");

	let due = op.waiting.keys().cloned().next().expect("the key waits");
	op.waiting.insert(due, at_millis(1));
	let out = tick(&mut op, &mut txn);

	let [
		Diff::Update {
			pre,
			post,
			..
		},
	] = out.as_slice()
	else {
		panic!("one update for the held row, got {out:?}");
	};
	assert_eq!(cell(&op, pre, "r_v", 0), Value::Int32(10));
	assert_eq!(cell(&op, post, "r_v", 0), Value::Int32(12), "the newest value, not the first change");
	assert!(op.waiting.is_empty());
	assert!(tick(&mut op, &mut txn).is_empty(), "a due key emits exactly once");
}

#[test]
fn a_later_change_never_pushes_a_waiting_key_back() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let first = put_right(&engine, "a", 10);
	let mut op = delayed(&table, Duration::from_hours(1).unwrap());
	let mut txn = txn_at(&engine, first);
	only_insert(&run(&mut op, &mut txn, first, Diff::insert(rows(&[Some("a")], &[7], at_millis(5)))));
	commit(&engine, &mut txn);

	let newest = put_right(&engine, "a", 11);
	let mut txn = txn_at(&engine, newest);
	run_right(&mut op, &mut txn, newest, Diff::insert(right_rows("a")));
	let due = op.waiting.keys().cloned().next().expect("the key waits");
	let first_deadline = op.waiting[&due].add_duration(&Duration::from_hours(1).unwrap()).unwrap();
	op.waiting.insert(due.clone(), first_deadline);

	run_right(&mut op, &mut txn, newest, Diff::insert(right_rows("a")));

	assert_eq!(op.waiting[&due], first_deadline, "the first change sets the deadline");
}

#[test]
fn a_due_key_is_also_sent_while_changes_are_arriving() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let first = put_right(&engine, "a", 10);
	let mut op = delayed(&table, Duration::from_hours(1).unwrap());
	let mut txn = txn_at(&engine, first);
	only_insert(&run(&mut op, &mut txn, first, Diff::insert(rows(&[Some("a")], &[7], at_millis(5)))));
	commit(&engine, &mut txn);

	let newest = put_right(&engine, "a", 11);
	let mut txn = txn_at(&engine, newest);
	run_right(&mut op, &mut txn, newest, Diff::insert(right_rows("a")));
	let due = op.waiting.keys().cloned().next().expect("the key waits");
	op.waiting.insert(due, at_millis(1));

	let out = run(&mut op, &mut txn, newest, Diff::insert(rows(&[Some("b")], &[8], at_millis(6))));

	assert!(
		out.iter().any(|diff| matches!(diff, Diff::Update { .. })),
		"an unrelated change must flush what is due: {out:?}"
	);
}

fn waiting_after_a_right_change(
	engine: &TestEngine,
	table: &Table,
	left_rows: &[u64],
) -> (LookupOperator, CommitVersion, CommitVersion) {
	let first = put_right(engine, "a", 10);
	let mut op = delayed(table, Duration::from_hours(1).unwrap());
	let mut txn = txn_at(engine, first);
	for row in left_rows {
		only_insert(&run(&mut op, &mut txn, first, Diff::insert(rows(&[Some("a")], &[*row], at_millis(5)))));
	}
	commit(engine, &mut txn);
	let newest = put_right(engine, "a", 11);
	let mut txn = txn_at(engine, newest);
	assert!(run_right(&mut op, &mut txn, newest, Diff::insert(right_rows("a"))).is_empty());
	commit(engine, &mut txn);
	assert_eq!(op.waiting.len(), 1, "the right change must leave its key waiting");
	(op, first, newest)
}

fn make_due(op: &mut LookupOperator) {
	let due = op.waiting.keys().cloned().next().expect("the key waits");
	op.waiting.insert(due, at_millis(1));
}

fn only_update(diffs: &[Diff]) -> (Arc<[Row]>, Arc<[Row]>) {
	let [
		Diff::Update {
			pre,
			post,
			..
		},
	] = diffs
	else {
		panic!("exactly one update expected, got {diffs:?}");
	};
	(pre.clone(), post.clone())
}

#[test]
fn a_left_update_on_a_waiting_key_sends_the_newest_right_once() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let (mut op, first, newest) = waiting_after_a_right_change(&engine, &table, &[7]);
	let mut txn = txn_at(&engine, newest);

	let out = run(
		&mut op,
		&mut txn,
		first,
		Diff::update(rows(&[Some("a")], &[7], at_millis(5)), rows(&[Some("a")], &[7], at_millis(6))),
	);

	let (_, post) = only_update(&out);
	assert_eq!(
		cell(&op, &post, "r_v", 0),
		Value::Int32(11),
		"a waiting key must read the newest right, not its source"
	);
}

#[test]
fn a_left_row_on_a_waiting_key_never_pairs_with_a_right_row_past_the_flows_position() {
	// A waiting key must not read ahead, otherwise a right row whose delete folds away stays paired forever.
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let (mut op, _, reached) = waiting_after_a_right_change(&engine, &table, &[7]);
	let ahead = put_right(&engine, "a", 12);
	let mut txn = txn_at(&engine, ahead);
	txn.position = reached;

	let out = only_insert(&run(&mut op, &mut txn, reached, Diff::insert(rows(&[Some("a")], &[8], at_millis(6)))));

	assert_eq!(cell(&op, &out, "r_v", 0), Value::Int32(11));
}

#[test]
fn a_due_key_sends_the_right_row_at_the_flows_position() {
	// A due key must not read ahead, otherwise it sends a right row whose delete can fold away unseen.
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let (mut op, _, reached) = waiting_after_a_right_change(&engine, &table, &[7]);
	let ahead = put_right(&engine, "a", 12);
	let mut txn = txn_at(&engine, ahead);
	txn.position = reached;

	make_due(&mut op);
	let (_, post) = only_update(&tick(&mut op, &mut txn));

	assert_eq!(cell(&op, &post, "r_v", 0), Value::Int32(11));
}

#[test]
fn a_flush_after_a_merged_left_update_sends_nothing_for_that_row() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let (mut op, first, newest) = waiting_after_a_right_change(&engine, &table, &[7]);
	let mut txn = txn_at(&engine, newest);
	only_update(&run(
		&mut op,
		&mut txn,
		first,
		Diff::update(rows(&[Some("a")], &[7], at_millis(5)), rows(&[Some("a")], &[7], at_millis(6))),
	));

	make_due(&mut op);
	let out = tick(&mut op, &mut txn);

	assert!(out.is_empty(), "the merged row already holds the newest right: {out:?}");
	assert!(op.waiting.is_empty(), "the due key must still be cleared");
}

#[test]
fn a_ring_push_out_on_a_waiting_key_inserts_the_newest_right_and_the_flush_sends_nothing() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let (mut op, first, newest) = waiting_after_a_right_change(&engine, &table, &[7]);
	let mut txn = txn_at(&engine, newest);

	let removed = only_remove(&run(&mut op, &mut txn, first, Diff::remove(rows(&[Some("a")], &[7], at_millis(5)))));
	let inserted =
		only_insert(&run(&mut op, &mut txn, first, Diff::insert(rows(&[Some("a")], &[8], at_millis(6)))));

	assert_eq!(cell(&op, &removed, "r_v", 0), Value::Int32(10), "the remove must retract what was published");
	assert_eq!(cell(&op, &inserted, "r_v", 0), Value::Int32(11), "the pushed-in row must carry the newest right");
	make_due(&mut op);
	let out = tick(&mut op, &mut txn);
	assert!(out.is_empty(), "neither the removed nor the merged row may re-emit: {out:?}");
}

#[test]
fn a_merged_left_update_leaves_other_rows_of_the_key_to_the_flush() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let (mut op, first, newest) = waiting_after_a_right_change(&engine, &table, &[7, 8]);
	let mut txn = txn_at(&engine, newest);
	only_update(&run(
		&mut op,
		&mut txn,
		first,
		Diff::update(rows(&[Some("a")], &[7], at_millis(5)), rows(&[Some("a")], &[7], at_millis(6))),
	));
	assert_eq!(op.waiting.len(), 1, "a merge must not clear the waiting key");

	make_due(&mut op);
	let (pre, post) = only_update(&tick(&mut op, &mut txn));

	assert_eq!(post.len(), 1, "exactly the untouched row re-emits");
	assert_eq!(cell(&op, &pre, "r_v", 0), Value::Int32(10));
	assert_eq!(cell(&op, &post, "r_v", 0), Value::Int32(11));
}

#[test]
fn a_merged_left_update_retracts_exactly_the_row_last_published() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let first = put_right(&engine, "a", 10);
	let mut op = delayed(&table, Duration::from_hours(1).unwrap());
	let mut txn = txn_at(&engine, first);
	let published =
		only_insert(&run(&mut op, &mut txn, first, Diff::insert(rows(&[Some("a")], &[7], at_millis(5)))));
	commit(&engine, &mut txn);
	let newest = put_right(&engine, "a", 11);
	let mut txn = txn_at(&engine, newest);
	run_right(&mut op, &mut txn, newest, Diff::insert(right_rows("a")));

	let (pre, post) = only_update(&run(
		&mut op,
		&mut txn,
		first,
		Diff::update(rows(&[Some("a")], &[7], at_millis(5)), rows(&[Some("a")], &[7], at_millis(6))),
	));

	assert_eq!(cell(&op, &pre, "r_v", 0), cell(&op, &published, "r_v", 0), "the pre must be the published right");
	assert_eq!(
		row_values(&output(&op), &pre, SystemColumn::RowNumbers.name()),
		row_values(&output(&op), &published, SystemColumn::RowNumbers.name()),
		"the pre must be the published row"
	);
	assert_eq!(
		row_values(&output(&op), &post, SystemColumn::RowNumbers.name()),
		row_values(&output(&op), &published, SystemColumn::RowNumbers.name()),
		"a merge keeps the output id"
	);
}

#[test]
fn a_delayed_lookup_with_nothing_waiting_reads_at_its_step_end() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let first = put_right(&engine, "a", 10);
	let second = put_right(&engine, "a", 11);
	let mut op = delayed(&table, Duration::from_hours(1).unwrap());
	let mut txn = txn_at(&engine, second);

	let out = only_insert(&run(&mut op, &mut txn, first, Diff::insert(rows(&[Some("a")], &[7], at_millis(5)))));

	assert!(op.waiting.is_empty());
	assert_eq!(cell(&op, &out, "r_v", 0), Value::Int32(11), "with nothing waiting the step-end right is read");
}

#[test]
fn a_text_left_key_missing_from_the_right_dictionary_still_waits_for_its_row() {
	let engine = TestEngine::new();
	let table = right_table(&engine, true);
	let empty = put_right(&engine, "other", 1);
	let mut op = re_emitting(&table, JoinType::Inner, None);
	let mut txn = txn_at(&engine, empty);
	let out = run(&mut op, &mut txn, empty, Diff::insert(rows(&[Some("a")], &[7], at_millis(5))));
	assert!(out.is_empty());
	commit(&engine, &mut txn);

	let arrived = put_right(&engine, "a", 10);
	let mut txn = txn_at(&engine, arrived);
	let published = only_insert(&run_right(&mut op, &mut txn, arrived, Diff::insert(right_rows("a"))));

	assert_eq!(cell(&op, &published, "r_v", 0), Value::Int32(10));
}

#[test]
fn a_lookup_without_emit_refuses_a_right_change() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let version = put_right(&engine, "a", 10);
	let mut op = lookup(&table, JoinType::Left, None);
	let mut txn = txn_at(&engine, version);
	let change = Change::from_flow(
		OperatorId(RIGHT),
		ChangeVersion::from(version),
		vec![Diff::insert(right_rows("a"))],
		DateTime::default(),
	);
	let mut host = TxnHostContext::new(&mut txn, OperatorId(OP));
	assert!(op.apply(&mut host, change).is_err());
}

#[test]
fn a_table_lookup_reads_at_the_left_rows_source_not_at_the_step_version() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let first = put_right(&engine, "a", 10);
	let second = put_right(&engine, "a", 11);
	let mut op = lookup(&table, JoinType::Inner, None);
	let mut txn = txn_at(&engine, second);

	let out = only_insert(&run(&mut op, &mut txn, first, Diff::insert(rows(&[Some("a")], &[7], at_millis(5)))));

	assert_eq!(cell(&op, &out, "r_v", 0), Value::Int32(10), "reading at the step version would give 11");
	assert!(stores_a_right_row(&mut txn, 7), "the source version's right row is kept for the undo");
}

#[test]
fn a_table_lookup_below_the_lookup_floor_reads_at_the_lookup_floor() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let first = put_right(&engine, "a", 10);
	let second = put_right(&engine, "a", 11);
	let mut op = lookup(&table, JoinType::Inner, None);
	let mut txn = txn_at(&engine, second);
	txn.lookup = Some(LookupContext {
		versions: Arc::new(NoProducer),
		floor: second,
	});

	let out = only_insert(&run(&mut op, &mut txn, first, Diff::insert(rows(&[Some("a")], &[7], at_millis(5)))));

	assert_eq!(cell(&op, &out, "r_v", 0), Value::Int32(11));
	assert!(stores_a_right_row(&mut txn, 7));
}

#[test]
#[should_panic(expected = "sits below the held lease floor")]
fn a_view_read_for_a_source_below_the_lookup_floor_panics() {
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, CommitVersion(10));
	txn.lookup = Some(LookupContext {
		versions: Arc::new(NoProducer),
		floor: CommitVersion(9),
	});
	let host = TxnHostContext::new(&mut txn, OperatorId(OP));
	host.lookup_view_read(ViewId(1), SourceVersion(8));
}

#[test]
#[should_panic(expected = "found no completion of its producer")]
fn a_view_read_with_no_producer_completion_panics() {
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, CommitVersion(10));
	txn.lookup = Some(LookupContext {
		versions: Arc::new(NoProducer),
		floor: CommitVersion(3),
	});
	let host = TxnHostContext::new(&mut txn, OperatorId(OP));
	host.lookup_view_read(ViewId(1), SourceVersion(8));
}

struct Producer {
	for_source: CommitVersion,
	through_lookup_floor: CommitVersion,
}

impl LookupVersions for Producer {
	fn view_version(&self, _view: ViewId, _source: SourceVersion) -> Option<CommitVersion> {
		Some(self.for_source)
	}

	fn view_commit_through(&self, _view: ViewId, _commit: CommitVersion) -> Option<CommitVersion> {
		Some(self.through_lookup_floor)
	}
}

#[test]
fn a_view_read_below_the_lookup_floor_reads_at_the_lookup_floor_when_the_producer_has_not_committed_since() {
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, CommitVersion(40));
	txn.lookup = Some(LookupContext {
		versions: Arc::new(Producer {
			for_source: CommitVersion(20),
			through_lookup_floor: CommitVersion(20),
		}),
		floor: CommitVersion(32),
	});
	let host = TxnHostContext::new(&mut txn, OperatorId(OP));

	assert_eq!(host.lookup_view_read(ViewId(1), SourceVersion(31)), LookupAt::Commit(CommitVersion(32)));
}

#[test]
#[should_panic(expected = "sits below the held lease floor")]
fn a_view_read_below_the_lookup_floor_panics_when_the_producer_committed_since() {
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, CommitVersion(40));
	txn.lookup = Some(LookupContext {
		versions: Arc::new(Producer {
			for_source: CommitVersion(20),
			through_lookup_floor: CommitVersion(25),
		}),
		floor: CommitVersion(32),
	});
	let host = TxnHostContext::new(&mut txn, OperatorId(OP));
	host.lookup_view_read(ViewId(1), SourceVersion(31));
}

struct FoldedProducer {
	plain: SourceVersion,
	commit: CommitVersion,
	layers_asked: AtomicUsize,
}

impl LookupVersions for FoldedProducer {
	fn view_version(&self, _view: ViewId, _source: SourceVersion) -> Option<CommitVersion> {
		Some(self.commit)
	}

	fn view_commit_through(&self, _view: ViewId, _commit: CommitVersion) -> Option<CommitVersion> {
		Some(self.commit)
	}

	fn view_read(&self, view: ViewId, source: SourceVersion) -> Option<LookupAt> {
		if source == self.plain {
			return Some(LookupAt::Commit(self.commit));
		}
		Some(LookupAt::Layered {
			view,
			base: CommitVersion(self.commit.0 - 1),
			commit: self.commit,
			through: source,
		})
	}

	fn view_layers(&self, _view: ViewId, _commit: CommitVersion) -> Option<Arc<ViewLayers>> {
		self.layers_asked.fetch_add(1, Ordering::SeqCst);
		Some(Arc::new(ViewLayers::default()))
	}
}

#[test]
fn a_re_emitting_lookup_into_a_view_reads_the_commit_its_producer_wrote_for_the_flows_position() {
	// A view row lands after its source commit, so a read at the bare position misses it and publishes none.
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let reached = put_right(&engine, "a", 10);
	let produced = put_right(&engine, "a", 20);
	let ahead = put_right(&engine, "a", 30);
	for mut op in [re_emitting(&table, JoinType::Inner, None), delayed(&table, Duration::from_hours(1).unwrap())] {
		op.config.right = LookupObject::View(ViewId(1));
		let mut txn = txn_at(&engine, ahead);
		txn.position = reached;
		txn.lookup = Some(LookupContext {
			versions: Arc::new(Producer {
				for_source: produced,
				through_lookup_floor: produced,
			}),
			floor: reached,
		});
		let left = Diff::insert(rows(&[Some("a")], &[7], at_millis(5)));
		let out = only_insert(&run(&mut op, &mut txn, reached, left));
		assert_eq!(cell(&op, &out, "r_v", 0), Value::Int32(20));
	}
}

#[test]
fn a_due_key_of_a_view_lookup_sends_the_row_its_producer_wrote_for_the_flows_position() {
	// A due key read at the bare position misses the view row and retracts or blanks a row that still exists.
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let (mut op, _, reached) = waiting_after_a_right_change(&engine, &table, &[7]);
	let produced = put_right(&engine, "a", 12);
	let ahead = put_right(&engine, "a", 13);
	op.config.right = LookupObject::View(ViewId(1));
	let mut txn = txn_at(&engine, ahead);
	txn.position = reached;
	txn.lookup = Some(LookupContext {
		versions: Arc::new(Producer {
			for_source: produced,
			through_lookup_floor: produced,
		}),
		floor: reached,
	});

	make_due(&mut op);
	let (_, post) = only_update(&tick(&mut op, &mut txn));

	assert_eq!(cell(&op, &post, "r_v", 0), Value::Int32(12));
}

#[test]
fn a_due_key_of_a_view_lookup_never_sends_a_row_from_a_later_source_in_the_same_producer_commit() {
	// One producer commit can hold later sources too; reading all of it sends a row the flow has not reached.
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let (mut op, _, reached) = waiting_after_a_right_change(&engine, &table, &[7]);
	let merged = put_right(&engine, "a", 12);
	op.config.right = LookupObject::View(ViewId(1));
	let mut txn = txn_at(&engine, merged);
	txn.position = reached;
	txn.lookup = Some(LookupContext {
		versions: Arc::new(FoldedProducer {
			plain: SourceVersion(merged.0),
			commit: merged,
			layers_asked: AtomicUsize::new(0),
		}),
		floor: reached,
	});

	make_due(&mut op);
	let (_, post) = only_update(&tick(&mut op, &mut txn));

	assert_eq!(cell(&op, &post, "r_v", 0), Value::Int32(11), "the row before the merged commit");
}

#[test]
fn a_layered_read_of_a_partition_its_commit_never_wrote_never_reaches_storage() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	engine.admin("CREATE TABLE t::other { v: int32 }");
	put_right(&engine, "a", 10);
	engine.await_released();
	let mut op = lookup(&table, JoinType::Inner, None);
	op.config.right = LookupObject::View(ViewId(1));
	op.config.writes = engine.inner().write_tracker().register(StorageId::from(table.id));
	engine.command("INSERT t::other [{ v: 1 }]");
	let commit = engine.await_released();
	let producer = Arc::new(FoldedProducer {
		plain: SourceVersion(commit.0 - 1),
		commit,
		layers_asked: AtomicUsize::new(0),
	});
	let mut txn = txn_at(&engine, commit);
	txn.lookup = Some(LookupContext {
		versions: producer.clone(),
		floor: CommitVersion(commit.0 - 1),
	});

	let plain = only_insert(&run(
		&mut op,
		&mut txn,
		CommitVersion(commit.0 - 1),
		Diff::insert(rows(&[Some("a")], &[7], at_millis(5))),
	));
	assert_eq!(cell(&op, &plain, "r_v", 0), Value::Int32(10));
	assert_eq!(producer.layers_asked.load(Ordering::SeqCst), 0);

	let layered =
		only_insert(&run(&mut op, &mut txn, commit, Diff::insert(rows(&[Some("a")], &[8], at_millis(5)))));
	assert_eq!(cell(&op, &layered, "r_v", 0), Value::Int32(10));
	assert_eq!(producer.layers_asked.load(Ordering::SeqCst), 0, "the layered read went to storage");
}

#[test]
fn a_ringbuffer_lookup_reads_the_newest_row_of_its_partition_at_the_source_version() {
	let engine = TestEngine::new();
	engine.admin("CREATE NAMESPACE t");
	engine.admin("CREATE DICTIONARY t::d FOR utf8 AS uint32");
	engine.admin(
		"CREATE RINGBUFFER t::rb { k: utf8 with { dictionary: t::d }, v: int32 } WITH { capacity: 1, partition: { by: { dictionary::id(k) } } }",
	);
	let catalog = engine.inner().catalog();
	let namespace = catalog.cache().find_namespace_by_name_at("t", CommitVersion(u64::MAX)).expect("namespace t");
	let ringbuffer = catalog
		.cache()
		.find_ringbuffer_by_name_at(namespace.id(), "rb", CommitVersion(u64::MAX))
		.expect("ring buffer t::rb");
	let put = |key: &str, value: i32| {
		engine.command(&format!("INSERT t::rb [{{ k: '{key}', v: {value} }}]"));
		engine.inner().current_version().expect("current version")
	};
	let first = put("a", 1);
	put("b", 5);
	let second = put("a", 2);

	let storage = StorageId::RingBuffer(ringbuffer.id);
	let stored = stored_partitions(&engine, storage);
	assert_eq!(stored.len(), 2, "capacity 1 per partition keeps one row for a and one for b");
	assert!(
		stored.iter().all(|(_, row)| read_shape_id(row) == ringbuffer.row_shape),
		"a ring buffer row must carry the ring buffer family shape the lookup decodes with"
	);

	let mut op = ringbuffer_lookup(&ringbuffer);
	let mut txn = txn_at(&engine, second);

	let early = only_insert(&run(&mut op, &mut txn, first, Diff::insert(rows(&[Some("a")], &[7], at_millis(5)))));
	assert_eq!(cell(&op, &early, "r_k", 0), Value::Utf8("a".to_string()), "the dictionary key decodes to its text");
	assert_eq!(cell(&op, &early, "r_v", 0), Value::Int32(1), "a source before the overwrite reads the evicted row");

	let late = only_insert(&run(&mut op, &mut txn, second, Diff::insert(rows(&[Some("a")], &[8], at_millis(6)))));
	assert_eq!(cell(&op, &late, "r_v", 0), Value::Int32(2), "a source after the overwrite reads the newest row");

	let missing =
		only_insert(&run(&mut op, &mut txn, second, Diff::insert(rows(&[Some("zz")], &[9], at_millis(6)))));
	assert!(matches!(cell(&op, &missing, "r_v", 0), Value::None { .. }), "a missing partition gives none columns");

	engine.admin("CREATE RINGBUFFER t::wide { k: utf8, v: int32 } WITH { capacity: 2, partition: { by: { k } } }");
	let wide = catalog
		.cache()
		.find_ringbuffer_by_name_at(namespace.id(), "wide", CommitVersion(u64::MAX))
		.expect("ring buffer t::wide");
	engine.command("INSERT t::wide [{ k: 'a', v: 10 }]");
	engine.command("INSERT t::wide [{ k: 'a', v: 20 }]");
	let both = engine.inner().current_version().expect("current version");
	assert_eq!(
		stored_partitions(&engine, StorageId::RingBuffer(wide.id)).len(),
		2,
		"capacity 2 keeps both rows of partition a"
	);
	let mut op = ringbuffer_lookup(&wide);
	let mut txn = txn_at(&engine, both);
	let newest = only_insert(&run(&mut op, &mut txn, both, Diff::insert(rows(&[Some("a")], &[10], at_millis(7)))));
	assert_eq!(
		cell(&op, &newest, "r_v", 0),
		Value::Int32(20),
		"a partition holding two rows answers with the newer one"
	);
}

fn forget_through(op: &mut LookupOperator, txn: &mut DeferredTransaction, due: DateTime) {
	let timer = Timer {
		due,
		kind: TimerKind::ForgetPass,
		key: LookupForget::timer_key(),
	};
	txn.disarm_timer(OperatorId(OP), &timer).unwrap();
	op.on_timer(&mut TxnHostContext::new(txn, OperatorId(OP)), timer).unwrap();
}

#[test]
fn a_left_insert_past_the_seal_emits_nothing_and_holds_nothing() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let version = put_right(&engine, "a", 10);
	let mut op = lookup(&table, JoinType::Left, Some(Duration::from_seconds(10).unwrap()));
	let mut txn = txn_at(&engine, version);
	txn.set_flow_watermark(at_millis(30_000));

	let out = run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("a")], &[7], at_millis(5_000))));

	assert!(out.is_empty(), "a sealed left insert must emit nothing, got {out:?}");
	assert_eq!(stored_read(&mut txn, 7), None, "and must store no read version");
}

#[test]
fn a_left_update_of_a_forgotten_row_emits_nothing() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let version = put_right(&engine, "a", 10);
	let mut op = lookup(&table, JoinType::Left, Some(Duration::from_seconds(10).unwrap()));
	let mut txn = txn_at(&engine, version);
	let row = rows(&[Some("a")], &[7], at_millis(5_000));
	run(&mut op, &mut txn, version, Diff::insert(row.clone()));
	forget_through(&mut op, &mut txn, at_millis(20_000));
	assert_eq!(stored_read(&mut txn, 7), None, "the forget pass must have forgotten row 7 or this proves nothing");

	let out = run(&mut op, &mut txn, version, Diff::update(row.clone(), row));

	assert!(out.is_empty(), "an update of a forgotten row must be dropped, got {out:?}");
}

#[test]
fn a_left_remove_past_the_seal_is_dropped_even_before_its_forget_runs() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let version = put_right(&engine, "a", 10);
	let mut op = lookup(&table, JoinType::Left, Some(Duration::from_seconds(10).unwrap()));
	let mut txn = txn_at(&engine, version);
	let row = rows(&[Some("a")], &[7], at_millis(5_000));
	only_insert(&run(&mut op, &mut txn, version, Diff::insert(row.clone())));
	txn.set_flow_watermark(at_millis(30_000));

	let out = run(&mut op, &mut txn, version, Diff::remove(row));

	assert!(out.is_empty(), "a remove past the seal must be dropped, got {out:?}");
}

#[test]
fn a_right_change_is_never_dropped_by_the_left_seal() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let first = put_right(&engine, "a", 10);
	let mut op = re_emitting(&table, JoinType::Left, Some(Duration::from_seconds(10).unwrap()));
	let mut txn = txn_at(&engine, first);
	only_insert(&run(&mut op, &mut txn, first, Diff::insert(rows(&[Some("a")], &[7], at_millis(25_000)))));
	commit(&engine, &mut txn);

	let second = put_right(&engine, "a", 11);
	let mut txn = txn_at(&engine, second);
	txn.set_flow_watermark(at_millis(30_000));
	let old_right_layout = layout_of(&[
		("k", TypeSpec::bare(ValueType::Utf8)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	]);
	let old_right = rows_of(
		&old_right_layout,
		vec![vec![
			("k", Value::Utf8("a".to_string())),
			(SystemColumn::Time.name(), Value::DateTime(at_millis(1_000))),
		]],
	);
	let mut op = with_right(op, old_right_layout);
	let out = run_right(&mut op, &mut txn, second, Diff::insert(old_right));

	let [
		Diff::Update {
			post,
			..
		},
	] = out.as_slice()
	else {
		panic!("a right change must re-emit the held left row, got {out:?}");
	};
	assert_eq!(cell(&op, post, "r_v", 0), Value::Int32(11));
}

#[test]
fn a_drop_shorter_than_the_forget_refuses_a_late_left_row_and_keeps_read_versions_until_the_forget() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let version = put_right(&engine, "a", 10);
	let mut op = lookup_with(&table, JoinType::Left, Some(secs(10)), Some(secs(3_600)));
	let mut txn = txn_at(&engine, version);
	only_insert(&run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("a")], &[7], at_millis(1_000_000)))));
	txn.set_flow_watermark(at_millis(1_030_000));

	let late = run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("a")], &[8], at_millis(1_015_000))));
	forget_through(&mut op, &mut txn, at_millis(1_030_000));

	assert!(late.is_empty(), "a row 15s behind the watermark is past the 10s drop, got {late:?}");
	assert_eq!(op.sealed_inserts.total(), 1, "the refused row must be counted");
	assert_eq!(stored_read(&mut txn, 8), None, "and must store no read version");
	assert_eq!(op.seal_span(), Some(secs(10)), "the hold is the drop, never the forget");
	assert!(stores_a_right_row(&mut txn, 7), "a read version inside its forget must be kept");

	forget_through(&mut op, &mut txn, at_millis(4_600_001));

	assert_eq!(stored_read(&mut txn, 7), None, "the read version is freed once its forget is due");
}

#[test]
fn a_lookup_without_a_drop_or_forget_keeps_an_old_left_row() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let version = put_right(&engine, "a", 10);
	let mut op = lookup(&table, JoinType::Left, None);
	let mut txn = txn_at(&engine, version);
	txn.set_flow_watermark(at_millis(300_000));

	let out = run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("a")], &[7], at_millis(1_000))));

	only_insert(&out);
}

#[test]
fn each_seal_reason_counts_only_its_own_kind() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let version = put_right(&engine, "a", 10);
	let mut op = lookup(&table, JoinType::Left, Some(Duration::from_seconds(10).unwrap()));
	let mut txn = txn_at(&engine, version);
	let live = rows(&[Some("a")], &[7], at_millis(5_000));
	only_insert(&run(&mut op, &mut txn, version, Diff::insert(live.clone())));
	txn.set_flow_watermark(at_millis(30_000));

	run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("a"), Some("a")], &[8, 9], at_millis(1_000))));
	run(&mut op, &mut txn, version, Diff::update(live.clone(), live.clone()));
	run(&mut op, &mut txn, version, Diff::remove(live));

	assert_eq!(op.sealed_inserts.total(), 2, "two sealed inserts in one batch");
	assert_eq!(op.sealed_updates.total(), 1, "one sealed update");
	assert_eq!(op.sealed_removes.total(), 1, "one sealed remove");
}

#[test]
fn the_lookup_sample_reports_its_seal_drops_by_reason() {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let version = put_right(&engine, "a", 10);
	let mut op = lookup(&table, JoinType::Left, Some(Duration::from_seconds(10).unwrap()));
	let mut txn = txn_at(&engine, version);
	let live = rows(&[Some("a")], &[7], at_millis(5_000));
	let all = rows(&[Some("a"), Some("a"), Some("a")], &[7, 5, 6], at_millis(5_000));
	only_insert(&run(&mut op, &mut txn, version, Diff::insert(all.clone())));
	txn.set_flow_watermark(at_millis(30_000));

	run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("a"), Some("a")], &[8, 9], at_millis(1_000))));
	run(&mut op, &mut txn, version, Diff::update(live.clone(), live));
	run(&mut op, &mut txn, version, Diff::remove(all));

	assert_eq!(
		op.sample().expect("the operator reports a sample").drops,
		DropCounts {
			inserts_past_seal: Some(2),
			updates_past_seal: Some(1),
			removes_past_seal: Some(3),
			..DropCounts::default()
		},
		"the sample must carry each seal count under its own reason"
	);
}

fn left_rows_under(op: &LookupOperator, txn: &mut DeferredTransaction, key: &str) -> Vec<u64> {
	let partition = partition_of_exact_values(&[Value::Utf8(key.to_string())]).unwrap();
	let group = op.left_store.group_of(&xxh3_128(partition.as_bytes()));
	let mut host = TxnHostContext::new(txn, OperatorId(OP));
	op.left_store
		.rows_for_group(&mut host, group, None, usize::MAX)
		.unwrap()
		.into_iter()
		.map(|(row, _)| row.0)
		.collect()
}

fn armed_forget(txn: &mut DeferredTransaction) -> Option<DateTime> {
	TimerWheel::armed(OperatorId(OP), txn, TimerKind::ForgetPass, &LookupForget::timer_key()).unwrap()
}

#[test]
fn a_due_left_row_is_freed_without_its_stored_read() {
	// A forget pass that finds the group through the stored read must leave the left row behind here.
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let version = put_right(&engine, "a", 10);
	let mut op = re_emitting(&table, JoinType::Inner, Some(Duration::from_seconds(10).unwrap()));
	let mut txn = txn_at(&engine, version);
	run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("a")], &[7], at_millis(5_000))));
	commit(&engine, &mut txn);
	let mut txn = txn_at(&engine, version);
	assert_eq!(left_rows_under(&op, &mut txn, "a"), vec![7], "the row must be held or this proves nothing");
	TxnHostContext::new(&mut txn, OperatorId(OP)).state_remove(from_ref(&read_key(RowNumber(7)))).unwrap();

	forget_through(&mut op, &mut txn, at_millis(15_001));

	assert_eq!(left_rows_under(&op, &mut txn, "a"), Vec::<u64>::new(), "the due entry names the group");
	assert_eq!(armed_forget(&mut txn), None, "nothing is left to forget");
}

#[test]
fn a_left_row_moved_to_another_key_is_freed_from_that_key_at_its_new_instant() {
	// An entry left under the old key fires at the old instant and frees the read of a live row.
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	put_right(&engine, "a", 10);
	let version = put_right(&engine, "b", 20);
	let mut op = re_emitting(&table, JoinType::Inner, Some(Duration::from_seconds(10).unwrap()));
	let mut txn = txn_at(&engine, version);
	let first = rows(&[Some("a")], &[7], at_millis(5_000));
	run(&mut op, &mut txn, version, Diff::insert(first.clone()));
	run(&mut op, &mut txn, version, Diff::update(first, rows(&[Some("b")], &[7], at_millis(9_000))));
	assert_eq!(armed_forget(&mut txn), Some(at_millis(19_001)), "only the new instant is armed");

	forget_through(&mut op, &mut txn, at_millis(15_001));
	assert_eq!(left_rows_under(&op, &mut txn, "b"), vec![7], "the old instant must not free the moved row");
	assert!(stores_a_right_row(&mut txn, 7), "nor its read");

	forget_through(&mut op, &mut txn, at_millis(19_001));
	assert_eq!(left_rows_under(&op, &mut txn, "b"), Vec::<u64>::new(), "the new instant frees it");
	assert_eq!(stored_read(&mut txn, 7), None, "together with its read");
}

#[test]
fn one_row_carried_twice_under_two_keys_is_freed_only_at_its_last_instant() {
	// Each copy names its own group, so arming both leaves an orphan that frees the live row early.
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	put_right(&engine, "a", 10);
	let version = put_right(&engine, "b", 20);
	let mut op = re_emitting(&table, JoinType::Inner, Some(Duration::from_seconds(10).unwrap()));
	let mut txn = txn_at(&engine, version);
	let copy = |key, at| rows(&[Some(key)], &[7], at_millis(at));
	run(&mut op, &mut txn, version, Diff::insert(copy("a", 5_000)));
	let pre = [copy("a", 5_000), copy("b", 6_000)].concat();
	let post = [copy("b", 6_000), copy("a", 9_000)].concat();
	run(&mut op, &mut txn, version, Diff::update(pre, post));

	forget_through(&mut op, &mut txn, at_millis(16_001));
	assert!(stores_a_right_row(&mut txn, 7), "the first copy's instant must not free the row");
	assert_eq!(armed_forget(&mut txn), Some(at_millis(19_001)), "the last copy's instant stays armed");

	forget_through(&mut op, &mut txn, at_millis(19_001));
	assert_eq!(stored_read(&mut txn, 7), None, "the last copy's instant frees it");
	assert_eq!(armed_forget(&mut txn), None, "nothing is left to forget");
}

#[test]
fn a_due_row_without_a_key_frees_its_stored_read() {
	// A row with a none key belongs to no group, so a pass that skips it leaks its read forever.
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let version = put_right(&engine, "a", 10);
	let mut op = re_emitting(&table, JoinType::Left, Some(Duration::from_seconds(10).unwrap()));
	let mut txn = txn_at(&engine, version);
	run(&mut op, &mut txn, version, Diff::insert(rows(&[None], &[7], at_millis(5_000))));
	let held = stored_read(&mut txn, 7).expect("the unmatched row must hold a read or this proves nothing");
	assert_eq!(held.key, None, "and that read must carry no key");

	forget_through(&mut op, &mut txn, at_millis(15_001));

	assert_eq!(stored_read(&mut txn, 7), None, "the read is freed");
	assert_eq!(armed_forget(&mut txn), None, "nothing is left to forget");
}

#[test]
fn one_fire_frees_one_batch_and_re_arms_until_every_due_row_is_gone() {
	// Without the stop a burst empties in one commit; without the re-arm its tail is never freed.
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let version = put_right(&engine, "a", 10);
	let mut op = lookup(&table, JoinType::Inner, Some(Duration::from_seconds(10).unwrap()));
	let mut txn = txn_at(&engine, version);
	let due: Vec<u64> = (1..=FORGET_BATCH as u64 + 1).collect();
	let keys: Vec<Option<&str>> = vec![Some("a"); due.len()];
	run(&mut op, &mut txn, version, Diff::insert(rows(&keys, &due, at_millis(5_000))));
	run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("a")], &[10_000], at_millis(30_000))));
	let held = |txn: &mut DeferredTransaction| due.iter().filter(|row| stored_read(txn, **row).is_some()).count();

	forget_through(&mut op, &mut txn, at_millis(15_001));
	assert_eq!(held(&mut txn), 1, "one fire frees exactly one batch");
	assert_eq!(armed_forget(&mut txn), Some(at_millis(15_001)), "and re-arms at the instant it left unfinished");

	forget_through(&mut op, &mut txn, at_millis(15_001));
	assert_eq!(held(&mut txn), 0, "the next fire frees the tail");
	assert!(stores_a_right_row(&mut txn, 10_000), "the row inside its forget survives");
	assert_eq!(armed_forget(&mut txn), Some(at_millis(40_001)), "and the timer moves on to the next due row");
}

fn right_changes(keys: &[&str]) -> Vec<Row> {
	let rows = keys.iter().map(|key| vec![("k", Value::Utf8(key.to_string()))]).collect();
	rows_of(&right_rows_layout(), rows)
}

fn names(count: usize) -> Vec<String> {
	(0..count).map(|index| format!("key{index}")).collect()
}

fn re_emit_over(emit_after: bool, keys: usize, together: bool) -> (u64, Vec<(Value, Value)>) {
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	let names = names(keys);
	let mut version = CommitVersion(0);
	for (index, name) in names.iter().enumerate() {
		version = put_right(&engine, name, index as i32);
	}
	let mut op = match emit_after {
		true => delayed(&table, Duration::from_hours(1).unwrap()),
		false => re_emitting(&table, JoinType::Inner, None),
	};
	let mut txn = txn_at(&engine, version);
	let left: Vec<Option<&str>> = names.iter().map(|name| Some(name.as_str())).collect();
	let numbers: Vec<u64> = (1..=keys as u64).collect();
	run(&mut op, &mut txn, version, Diff::insert(rows(&left, &numbers, at_millis(5))));
	commit(&engine, &mut txn);
	for (index, name) in names.iter().enumerate() {
		version = put_right(&engine, name, 100 + index as i32);
	}

	let mut txn = txn_at(&engine, version);
	txn.position = version;
	let changed: Vec<&str> = names.iter().map(String::as_str).collect();
	let pages = PageRequests::sample();
	let mut out = Vec::new();
	for changed in changed.chunks(if together {
		keys
	} else {
		1
	}) {
		out.extend(run_right(&mut op, &mut txn, version, Diff::insert(right_changes(changed))));
	}
	if emit_after {
		assert!(out.is_empty(), "a delayed lookup must wait");
		for due in op.waiting.values_mut() {
			*due = at_millis(1);
		}
		out = tick(&mut op, &mut txn);
	}
	let pages = pages.since();
	let mut seen: Vec<(Value, Value)> = out
		.iter()
		.flat_map(|diff| {
			let rows = diff.post().expect("a changed right row must republish").to_vec();
			(0..rows.len())
				.map(|row| (cell(&op, &rows, "lk", row), cell(&op, &rows, "r_v", row)))
				.collect::<Vec<_>>()
		})
		.collect();
	seen.sort_by_key(|(key, _)| format!("{key:?}"));
	(pages, seen)
}

#[test]
fn a_right_change_over_many_keys_re_emits_every_left_row_with_its_own_right() {
	// A block handed to the wrong key pairs a left row with another key's right row.
	for emit_after in [false, true] {
		let expected: Vec<(Value, Value)> = names(9)
			.into_iter()
			.enumerate()
			.map(|(index, name)| (Value::Utf8(name), Value::Int32(100 + index as i32)))
			.collect();
		assert_eq!(re_emit_over(emit_after, 9, true).1, expected);
		assert_eq!(re_emit_over(emit_after, 9, false).1, expected);
	}
}

#[test]
fn a_right_change_over_more_keys_costs_no_more_left_reads() {
	// Every changed key holds its own left rows, so one read per key grows with the change.
	let grown: Vec<String> = [false, true]
		.into_iter()
		.filter_map(|emit_after| {
			let few = re_emit_over(emit_after, 2, true).0;
			let many = re_emit_over(emit_after, 9, true).0;
			(many > few).then(|| format!("emit after {emit_after}: {few} pages for 2 keys, {many} for 9"))
		})
		.collect();
	assert!(grown.is_empty(), "these lookups still read per key:\n{}", grown.join("\n"));
}

#[test]
fn a_second_right_change_sees_left_rows_written_after_the_first() {
	// The left store outlives a change, so rows it still held from the first would hide the new left row.
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	put_right(&engine, "a", 1);
	let mut version = put_right(&engine, "b", 1);
	let mut op = re_emitting(&table, JoinType::Inner, None);
	let mut txn = txn_at(&engine, version);
	run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("a"), Some("b")], &[1, 2], at_millis(5))));
	for round in 0..3u64 {
		put_right(&engine, "a", 10 + round as i32);
		version = put_right(&engine, "b", 20 + round as i32);
		commit(&engine, &mut txn);
		txn = txn_at(&engine, version);
		let out = run_right(&mut op, &mut txn, version, Diff::insert(right_changes(&["a", "b"])));
		let sent: usize = out.iter().map(|diff| diff.post().map_or(0, |rows| rows.len())).sum();
		assert_eq!(sent as u64, 2 + round, "round {round} must re-emit every left row held by then");
		run(&mut op, &mut txn, version, Diff::insert(rows(&[Some("a")], &[10 + round], at_millis(6))));
	}
}

#[test]
fn a_read_of_many_partitions_returns_each_newest_row_in_the_order_asked() {
	// A batched read answers in key order, so without mapping back a partition gets another one's row.
	let engine = TestEngine::new();
	let table = right_table(&engine, false);
	for value in 0..3 {
		for name in ["c", "a", "b"] {
			put_right(&engine, name, value);
		}
	}
	let version = engine.inner().current_version().expect("current version");
	let mut txn = txn_at(&engine, version);
	let partition = |name: &str| partition_of_exact_values(&[Value::Utf8(name.to_string())]).unwrap();
	let asked: Vec<Partition> = ["b", "missing", "c", "a", "b"].into_iter().map(partition).collect();
	let storage = StorageId::from(table.id);
	let mut host = TxnHostContext::new(&mut txn, OperatorId(OP));

	let together = host.lookup_read(storage, version, &asked).unwrap();
	let alone: Vec<_> = asked
		.iter()
		.map(|partition| host.lookup_read(storage, version, from_ref(partition)).unwrap().remove(0))
		.collect();

	assert_eq!(together, alone);
	assert!(together[1].is_none() && together[0].is_some());
	assert_eq!(together[0], together[4]);
	assert_ne!(together[0], together[2]);
}
