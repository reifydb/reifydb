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
			queue::{QueueDispatch, QueueDone, QueueRetry},
			view::{QueueView, ViewKind},
		},
		resolved::ResolvedNamespace,
	},
	key::{any::TaggedKey, row::RowKey},
	partition::QueuePlacement,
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
use crate::transaction::tests::FlowTxn;

const QUEUE: QueueId = QueueId(9);

fn column(index: u8, name: &str, ty: ValueType) -> Column {
	Column {
		id: ColumnId(index as u64 + 1),
		name: name.to_string(),
		constraint: TypeConstraint::unconstrained(ty),
		properties: vec![],
		index: ColumnIndex(index),
		auto_increment: false,
		dictionary_id: None,
	}
}

#[derive(Default)]
struct Options {
	partition_by: Vec<String>,
	ordered_by: Option<String>,
}

fn sink(options: Options) -> SinkQueueViewOperator {
	let columns = vec![
		column(0, "id", ValueType::Int32),
		column(1, "tenant", ValueType::Utf8),
		column(2, QueueView::CHANGE_COLUMN, ValueType::Utf8),
	];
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
fn hash(value: &str) -> Partition {
	Partition::of(&[Value::Utf8(value.to_string())])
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
		partition_by: vec!["tenant".to_string()],
		ordered_by: Some("tenant".to_string()),
		..Options::default()
	});
	sink.apply(
		&mut txn,
		change(vec![Diff::insert(rows(&[(1, "a")])), Diff::update(rows(&[(1, "a")]), rows(&[(1, "b")]))]),
	)
	.unwrap();
	let items = txn.pending.queue_items();
	assert_eq!(items[0].partition, hash("a"));
	assert_eq!(items[1].partition, hash("b"));
	assert_eq!(items[1].key_hash, Some(hash("b").0 as u64), "the key must follow the post row too");
	for item in items {
		assert_eq!(
			placement_of(
				&sink.shape,
				EncodedQueueRow::view(&item.encoded),
				&sink.partition_indices,
				sink.ordered_by
			),
			QueuePlacement {
				partition: item.partition,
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
