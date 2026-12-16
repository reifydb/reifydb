// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, shape::RowFamily, view::Row};
use reifydb_core::{
	actors::pending::PendingWrite,
	common::{ChangeVersion, CommitVersion, TimeSource},
	interface::{
		catalog::{
			column::{Column, ColumnIndex},
			id::{
				buffer::QueueId,
				column::ColumnId,
				object::{NamespaceId, ViewId},
			},
			namespace::Namespace,
			partition::PartitionColumn,
			queue::{QueueDispatch, QueueDone, QueueRetry},
			view::{QueueView, ViewKind},
		},
		resolved::ResolvedNamespace,
	},
	key::{any::TaggedKey, row::RowKey},
	partition::{QueuePlacement, ordered_key_hash, partition_of_exact_values},
	row::row_shape_from_columns,
};
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	spawner::Spawner,
};
use reifydb_test_harness::engine::TestEngine;
use reifydb_testing_flow::rows::{layout_of, rows_of};
use reifydb_value::{
	fragment::Fragment,
	value::{
		constraint::TypeConstraint,
		datetime::DateTime,
		system_columns::SystemColumn,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use super::*;
use crate::{operator::sink::tests::rendered_emits, transaction::tests::FlowTxn};

const QUEUE: QueueId = QueueId(9);

fn column(index: u8, name: &str, ty: ValueType) -> Column {
	Column {
		id: ColumnId(index as u64 + 1),
		name: name.to_string(),
		constraint: TypeConstraint::of(ty),
		properties: vec![],
		index: ColumnIndex(index),
		auto_increment: false,
		dictionary_id: None,
	}
}

#[derive(Default)]
struct Options {
	partition_by: Vec<PartitionColumn>,
	ordered_by: Option<String>,
	durable: bool,
}

fn sink(options: Options) -> SinkQueueViewOperator {
	let mut columns = vec![
		column(0, "id", ValueType::Int32),
		column(1, "tenant", ValueType::Utf8),
		column(2, QueueView::CHANGE_COLUMN, ValueType::Utf8),
	];
	if options.durable {
		columns.push(column(3, QueueView::SOURCE_ROWNUM_COLUMN, ValueType::Uint64));
	}
	let def = View::Queue(QueueView {
		id: ViewId(1),
		namespace: NamespaceId(1),
		name: "q".to_string(),
		kind: ViewKind::Deferred,
		columns: columns.clone(),
		primary_key: None,
		partition_by: options.partition_by.clone(),
		queue: QUEUE,
		sort: vec![],
	});
	let queue = Queue {
		id: QUEUE,
		namespace: NamespaceId(1),
		name: "q".to_string(),
		columns: columns.clone(),
		partition_by: options.partition_by,
		dispatch: QueueDispatch::Fifo {
			ordered_by: options.ordered_by,
		},
		deduplicate: None,
		done: QueueDone::default(),
		retry: QueueRetry::default(),
		time: TimeSource::None,
	};
	let namespace = Namespace::Local {
		id: NamespaceId(1),
		name: "n".to_string(),
		local_name: "n".to_string(),
		parent_id: NamespaceId::ROOT,
	};
	let resolved = ResolvedView::new(
		Fragment::internal("q"),
		ResolvedNamespace::new(Fragment::internal("n"), namespace),
		def,
	);
	let shape = row_shape_from_columns(RowFamily::Queue, &columns);
	SinkQueueViewOperator::new(
		OperatorId(1),
		resolved,
		queue,
		shape,
		RuntimeContext::builder(Spawner::inline()).clock(Clock::Mock(MockClock::from_millis(0))).build(),
	)
	.unwrap()
	.with_input_layout(Some(input_layout()))
}

fn input_layout() -> RowLayout {
	layout_of(&[
		("id", TypeSpec::bare(ValueType::Int32)),
		("tenant", TypeSpec::bare(ValueType::Utf8)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	])
}

fn rows(cells: &[(i32, &str)]) -> Vec<Row> {
	let layout = input_layout();
	let stamp = Value::DateTime(DateTime::from_nanos(1_000));
	let rows = cells
		.iter()
		.enumerate()
		.map(|(n, (id, tenant))| {
			vec![
				("id", Value::Int32(*id)),
				("tenant", Value::Utf8(tenant.to_string())),
				(SystemColumn::RowNumbers.name(), Value::Uint64(100 + n as u64)),
				(SystemColumn::CreatedAt.name(), stamp.clone()),
				(SystemColumn::UpdatedAt.name(), stamp.clone()),
				(SystemColumn::Time.name(), stamp.clone()),
			]
		})
		.collect();
	rows_of(&layout, rows)
}

fn layout_without_row_numbers() -> RowLayout {
	layout_of(&[
		("id", TypeSpec::bare(ValueType::Int32)),
		("tenant", TypeSpec::bare(ValueType::Utf8)),
		(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	])
}

fn rows_without_row_numbers(cells: &[(i32, &str)]) -> Vec<Row> {
	let layout = layout_without_row_numbers();
	let stamp = Value::DateTime(DateTime::from_nanos(1_000));
	let rows = cells
		.iter()
		.map(|(id, tenant)| {
			vec![
				("id", Value::Int32(*id)),
				("tenant", Value::Utf8(tenant.to_string())),
				(SystemColumn::CreatedAt.name(), stamp.clone()),
				(SystemColumn::UpdatedAt.name(), stamp.clone()),
				(SystemColumn::Time.name(), stamp.clone()),
			]
		})
		.collect();
	rows_of(&layout, rows)
}

fn source_row_numbers(sink: &SinkQueueViewOperator, txn: &DeferredTransaction) -> Vec<(u64, String, Value)> {
	txn.pending
		.rows_ordered()
		.filter_map(|(key, write)| {
			let TaggedKey::Row(key) = TaggedKey::decode(key)? else {
				return None;
			};
			let PendingWrite::Set(bytes) = write else {
				panic!("a queue view must never remove a row");
			};
			let Value::Utf8(label) = sink.shape.get_value(bytes.as_slice(), 2) else {
				panic!("an item row must hold its change label");
			};
			Some((key.row.0, label, sink.shape.get_value(bytes.as_slice(), 3)))
		})
		.collect()
}

fn change(diffs: Vec<Diff>) -> Change {
	Change::from_flow(OperatorId(1), ChangeVersion::from(CommitVersion(1)), diffs, DateTime::from_nanos(0))
}

fn stored(sink: &SinkQueueViewOperator, txn: &DeferredTransaction) -> Vec<(u64, i32, String, String)> {
	txn.pending
		.rows_ordered()
		.filter_map(|(key, write)| {
			let TaggedKey::Row(key) = TaggedKey::decode(key)? else {
				return None;
			};
			assert_eq!(key.storage, StorageId::Queue(QUEUE), "an item row must live under the queue");
			let PendingWrite::Set(bytes) = write else {
				panic!("a queue view must never remove a row");
			};
			let cell = |index| sink.shape.get_value(bytes.as_slice(), index);
			let (Value::Int32(id), Value::Utf8(tenant), Value::Utf8(label)) = (cell(0), cell(1), cell(2))
			else {
				panic!("an item row must hold its typed cells");
			};
			Some((key.row.0, id, tenant, label))
		})
		.collect()
}

#[allow(clippy::disallowed_methods)]
fn partition_of_text(value: &str) -> Partition {
	partition_of_exact_values(&[Value::Utf8(value.to_string())]).unwrap()
}

#[test]
fn every_change_kind_appends_exactly_one_item_with_its_label_and_the_right_row() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut sink = sink(Options::default());
	sink.apply(
		&mut txn,
		change(vec![
			Diff::insert(rows(&[(1, "a")])),
			Diff::update(rows(&[(1, "a")]), rows(&[(1, "b")])),
			Diff::remove(rows(&[(1, "b")])),
		]),
	)
	.unwrap();
	assert_eq!(
		stored(&sink, &txn),
		vec![
			(1, 1, "a".to_string(), "insert".to_string()),
			(2, 1, "b".to_string(), "update".to_string()),
			(3, 1, "b".to_string(), "remove".to_string()),
		]
	);
	assert_eq!(txn.pending.queue_items().len(), 3, "every written item must also be admitted");
}

#[test]
fn a_change_batch_keeps_its_row_order_and_row_numbers_keep_counting() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut sink = sink(Options::default());
	sink.apply(&mut txn, change(vec![Diff::insert(rows(&[(7, "a"), (8, "a")]))])).unwrap();
	sink.apply(&mut txn, change(vec![Diff::insert(rows(&[(9, "a")]))])).unwrap();
	let order: Vec<(u64, i32)> = stored(&sink, &txn).into_iter().map(|(row, id, ..)| (row, id)).collect();
	assert_eq!(order, vec![(1, 7), (2, 8), (3, 9)]);
	let admitted: Vec<u64> = txn.pending.queue_items().iter().map(|item| item.row_number.0).collect();
	assert_eq!(admitted, vec![1, 2, 3], "scheduling must name the same rows the writer stored");
}

#[test]
fn an_unpartitioned_unordered_item_is_admitted_to_the_one_fifo_with_no_key() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut sink = sink(Options::default());
	sink.apply(&mut txn, change(vec![Diff::insert(rows(&[(1, "a")]))])).unwrap();
	let item = &txn.pending.queue_items()[0];
	assert_eq!(item.queue, QUEUE);
	assert_eq!(item.partition, Queue::UNPARTITIONED);
	assert_eq!(item.key_hash, None);
}

#[test]
fn the_placement_comes_from_the_row_in_the_item_so_a_moved_value_lands_in_the_new_partition() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut sink = sink(Options {
		partition_by: vec![PartitionColumn::stored("tenant")],
		ordered_by: Some("tenant".to_string()),
		..Options::default()
	});
	sink.apply(
		&mut txn,
		change(vec![Diff::insert(rows(&[(1, "a")])), Diff::update(rows(&[(1, "a")]), rows(&[(1, "b")]))]),
	)
	.unwrap();
	let items = txn.pending.queue_items();
	assert_eq!(items[0].partition, partition_of_text("a"));
	assert_eq!(items[1].partition, partition_of_text("b"));
	assert_eq!(
		items[1].key_hash,
		Some(ordered_key_hash(&Value::Utf8("b".to_string()))),
		"the key must follow the post row too"
	);
	for item in items {
		assert_eq!(
			placement_of(
				&sink.shape,
				EncodedQueueRow::view(&item.encoded),
				sink.partition_layout.indices(),
				sink.ordered_by
			)
			.unwrap(),
			QueuePlacement {
				partition: item.partition.clone(),
				key_hash: item.key_hash,
			},
			"admission must match what hydration recomputes from the stored row"
		);
	}
}

#[test]
fn an_item_row_lives_under_the_queue_and_never_under_the_view() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut sink = sink(Options::default());
	sink.apply(&mut txn, change(vec![Diff::insert(rows(&[(1, "a")]))])).unwrap();
	assert!(txn.pending.write_at(&RowKey::new(QUEUE, RowNumber(1)).encode()).is_some());
	assert!(txn.pending.write_at(&RowKey::new(StorageId::View(ViewId(1)), RowNumber(1)).encode()).is_none());
}

#[test]
fn a_durable_item_carries_the_source_row_number_and_update_and_remove_repeat_the_one_of_the_insert() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut sink = sink(Options {
		durable: true,
		..Options::default()
	});
	sink.apply(
		&mut txn,
		change(vec![
			Diff::insert(rows(&[(1, "a")])),
			Diff::update(rows(&[(1, "a")]), rows(&[(1, "b")])),
			Diff::remove(rows(&[(1, "b")])),
		]),
	)
	.unwrap();
	assert_eq!(
		source_row_numbers(&sink, &txn),
		vec![
			(1, "insert".to_string(), Value::Uint64(100)),
			(2, "update".to_string(), Value::Uint64(100)),
			(3, "remove".to_string(), Value::Uint64(100)),
		],
		"every change of one source row must name that row, never the item number and never a filler"
	);
}

#[test]
fn every_row_of_a_durable_batch_carries_its_own_source_row_number() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut sink = sink(Options {
		durable: true,
		..Options::default()
	});
	sink.apply(&mut txn, change(vec![Diff::insert(rows(&[(7, "a"), (8, "a")]))])).unwrap();
	assert_eq!(
		source_row_numbers(&sink, &txn),
		vec![(1, "insert".to_string(), Value::Uint64(100)), (2, "insert".to_string(), Value::Uint64(101))],
		"a consumer must be able to tell the two source rows of one batch apart"
	);
}

#[test]
fn a_durable_batch_without_row_numbers_fails_and_writes_no_item() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut sink = sink(Options {
		durable: true,
		..Options::default()
	})
	.with_input_layout(Some(layout_without_row_numbers()));
	let error = sink
		.apply(&mut txn, change(vec![Diff::insert(rows_without_row_numbers(&[(1, "a")]))]))
		.err()
		.expect("a durable item with no source row must stop the flow, not be filled in");
	assert_eq!(error.code, "FLOW_002", "got {:?}: {}", error.code, error.message);
	assert!(error.message.contains("#rownum"), "the error must name the missing column: {}", error.message);
	assert_eq!(source_row_numbers(&sink, &txn), vec![], "a failed batch must leave no item behind");
	assert!(txn.pending.queue_items().is_empty(), "a failed batch must admit nothing");
}

#[test]
fn a_plain_queue_view_keeps_its_item_shape_and_never_gains_the_source_row_number() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	txn.capture_emits();
	let mut sink = sink(Options::default());
	sink.apply(&mut txn, change(vec![Diff::insert(rows(&[(1, "a")]))])).unwrap();
	assert_eq!(stored(&sink, &txn), vec![(1, 1, "a".to_string(), "insert".to_string())]);
	assert_eq!(sink.shape.field_count(), 3, "a plain item row must hold the user columns and change only");
	let emitted = txn.take_emits(ViewId(1));
	assert_eq!(emitted.len(), 1);
	let Diff::Insert {
		post,
		..
	} = &emitted[0]
	else {
		panic!("a queue view must emit every item as an insert");
	};
	let layout = view_layout(sink.view.def()).unwrap();
	assert_eq!(post.len(), 1);
	assert_eq!(post[0].overlay().len(), layout.columns().len(), "an emitted row must hold no extra cell");
	let cells: Vec<Value> = layout
		.user_columns()
		.map(|column| post[0].overlay()[layout.position(&column.name).unwrap()].clone())
		.collect();
	assert_eq!(cells, vec![Value::Int32(1), Value::Utf8("a".to_string()), Value::Utf8("insert".to_string())]);
	let names: Vec<&str> = layout.user_columns().map(|column| column.name.as_str()).collect();
	assert_eq!(names, vec!["id", "tenant", QueueView::CHANGE_COLUMN], "a plain queue view must not change shape");
}

#[test]
fn a_plain_queue_view_takes_a_batch_without_row_numbers_and_writes_its_items_as_before() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut sink = sink(Options::default()).with_input_layout(Some(layout_without_row_numbers()));
	sink.apply(
		&mut txn,
		change(vec![
			Diff::insert(rows_without_row_numbers(&[(1, "a")])),
			Diff::update(rows_without_row_numbers(&[(1, "a")]), rows_without_row_numbers(&[(1, "b")])),
			Diff::remove(rows_without_row_numbers(&[(1, "b")])),
		]),
	)
	.unwrap();
	assert_eq!(
		stored(&sink, &txn),
		vec![
			(1, 1, "a".to_string(), "insert".to_string()),
			(2, 1, "b".to_string(), "update".to_string()),
			(3, 1, "b".to_string(), "remove".to_string()),
		],
		"only a durable queue view may demand the source row number"
	);
	assert_eq!(txn.pending.queue_items().len(), 3, "every written item must also be admitted");
}

#[test]
fn ordering_by_the_source_row_number_keys_every_change_of_one_source_row_alike() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut sink = sink(Options {
		ordered_by: Some(QueueView::SOURCE_ROWNUM_COLUMN.to_string()),
		durable: true,
		..Options::default()
	});
	sink.apply(
		&mut txn,
		change(vec![
			Diff::insert(rows(&[(1, "a"), (2, "a")])),
			Diff::update(rows(&[(1, "a")]), rows(&[(1, "b")])),
		]),
	)
	.unwrap();
	let keys: Vec<Option<u64>> = txn.pending.queue_items().iter().map(|item| item.key_hash).collect();
	assert_eq!(keys.len(), 3);
	assert!(keys[0].is_some(), "an ordered item must carry a key");
	assert_eq!(keys[0], keys[2], "the update must queue behind the insert of the same source row");
	assert_ne!(keys[0], keys[1], "two source rows must not block each other");
}

#[test]
fn a_capturing_queue_view_gets_the_emitted_item_of_every_change_kind() {
	// A fused reader must get exactly the items a queue view captured before the emit build became lazy.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	txn.capture_emits();
	let mut sink = sink(Options::default());
	sink.apply(
		&mut txn,
		change(vec![
			Diff::insert(rows(&[(1, "a"), (2, "b")])),
			Diff::update(rows(&[(1, "a")]), rows(&[(1, "c")])),
			Diff::remove(rows(&[(2, "b")])),
		]),
	)
	.unwrap();
	let emitted = txn.take_emits(ViewId(1));
	assert_eq!(
		rendered_emits(sink.view.def(), &emitted),
		vec![
			"insert id=1 tenant=a change=insert #rownum=100 #created_at=1970-01-01T00:00:00.000001000Z #updated_at=1970-01-01T00:00:00.000001000Z #time=1970-01-01T00:00:00.000001000Z #commit_version=none",
			"insert id=2 tenant=b change=insert #rownum=101 #created_at=1970-01-01T00:00:00.000001000Z #updated_at=1970-01-01T00:00:00.000001000Z #time=1970-01-01T00:00:00.000001000Z #commit_version=none",
			"insert id=1 tenant=c change=update #rownum=100 #created_at=1970-01-01T00:00:00.000001000Z #updated_at=1970-01-01T00:00:00.000001000Z #time=1970-01-01T00:00:00.000001000Z #commit_version=none",
			"insert id=2 tenant=b change=remove #rownum=100 #created_at=1970-01-01T00:00:00.000001000Z #updated_at=1970-01-01T00:00:00.000001000Z #time=1970-01-01T00:00:00.000001000Z #commit_version=none",
		]
	);
}

#[test]
fn a_non_capturing_queue_view_still_marks_the_transaction_emitted() {
	// Skipping the item build must not hide the write from the committer, which keys on the emitted flag.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let mut sink = sink(Options::default());
	sink.apply(&mut txn, change(vec![Diff::insert(rows(&[(1, "a")]))])).unwrap();
	assert!(txn.emitted, "an item written by a non-capturing transaction must mark it emitted");
	assert!(txn.captured.is_none());
	assert_eq!(stored(&sink, &txn), vec![(1, 1, "a".to_string(), "insert".to_string())]);
}
