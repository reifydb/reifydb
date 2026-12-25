// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		layout::RowLayout,
		shape::{RowFamily, id::RowShapeId, registered::RegisteredRowShape},
		table::EncodedTableRow,
		view::Row,
	},
};
use reifydb_flow::{
	operator::sink::{
		SinkRows,
		table::{TableSink, dictionary::value_sort_runs},
	},
	txn::Intern,
};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::{
			column::{Column, ColumnIndex, view_layout},
			dictionary::Dictionary,
			flow::OperatorId,
			id::{
				column::ColumnId,
				object::{NamespaceId, ViewId},
			},
			object::ObjectId,
			partition::PartitionColumn,
			view::{TableView, View, ViewKind, ViewSortKey},
		},
		change::{Change, Diff},
	},
	key::{partition::PartitionKey, row::keys::RowKeys, sort_run::SortRun},
	partition::layout::PartitionLayout,
	row::row_shape_from_columns,
	sort::SortDirection,
};
use reifydb_runtime::context::{
	RuntimeContext,
	clock::{Clock, MockClock},
	spawner::Spawner,
};
use reifydb_testing::flow::rows::{layout_of, row_values, rows_of};
use reifydb_value::{
	error::ValueError,
	factory::time::at_millis,
	value::{
		Value,
		constraint::{Constraint, TypeConstraint},
		datetime::DateTime,
		dictionary::DictionaryId,
		row_number::RowNumber,
		system_columns::SystemColumn,
		value_type::{ValueType, interned::TypeRef, type_spec::TypeSpec},
	},
};

use crate::testing::TestingTx;

const VIEW: ViewId = ViewId(4);
const SYMBOLS: DictionaryId = DictionaryId(7);

fn symbols() -> Dictionary {
	Dictionary {
		id: SYMBOLS,
		namespace: NamespaceId(1),
		name: "symbols".to_string(),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint16,
	}
}

fn column(ordinal: u8, name: &str, constraint: TypeConstraint, dictionary_id: Option<DictionaryId>) -> Column {
	Column {
		id: ColumnId(ordinal as u64),
		name: name.to_string(),
		constraint,
		properties: Vec::new(),
		index: ColumnIndex(ordinal),
		auto_increment: false,
		dictionary_id,
	}
}

fn plain_symbol() -> Column {
	column(0, "sym", TypeConstraint::of(ValueType::Utf8), None)
}

fn view(symbol: Column, sort: Vec<ViewSortKey>, partition_by: &[&str]) -> View {
	View::Table(TableView {
		id: VIEW,
		namespace: NamespaceId(1),
		name: "positions".to_string(),
		kind: ViewKind::Transactional,
		columns: vec![symbol, column(1, "qty", TypeConstraint::of(ValueType::Int64), None)],
		row_shape: RowShapeId(1),
		primary_key: None,
		partition_by: partition_by.iter().map(|name| PartitionColumn::stored(*name)).collect(),
		sort,
	})
}

fn by_qty() -> Vec<ViewSortKey> {
	vec![ViewSortKey {
		column: ColumnIndex(1),
		direction: SortDirection::Asc,
	}]
}

fn runtime_context() -> RuntimeContext {
	RuntimeContext::builder(Spawner::inline()).clock(Clock::Mock(MockClock::from_millis(0))).build()
}

fn sink(view: &View) -> TableSink {
	let shape = RegisteredRowShape::new(row_shape_from_columns(RowFamily::Table, view.columns()), RowShapeId(1));
	TableSink::new(OperatorId(1), view.clone(), "ns::view".to_string(), shape, runtime_context())
}

fn positions_layout() -> RowLayout {
	layout_of(&[
		("sym", TypeSpec::bare(ValueType::Utf8)),
		("qty", TypeSpec::bare(ValueType::Int64)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	])
}

fn positions(rows: &[(u64, &str, i64)], time: DateTime) -> Vec<Row> {
	let rows = rows
		.iter()
		.map(|(row, sym, qty)| {
			vec![
				("sym", Value::Utf8(sym.to_string())),
				("qty", Value::Int64(*qty)),
				(SystemColumn::RowNumbers.name(), Value::Uint64(*row)),
				(SystemColumn::Time.name(), Value::DateTime(time)),
			]
		})
		.collect();
	rows_of(&positions_layout(), rows)
}

fn inserted(rows: &[(u64, &str, i64)]) -> Vec<Row> {
	positions(rows, at_millis(10))
}

fn change(diffs: Vec<Diff>) -> Change {
	Change::from_flow(OperatorId(0), ChangeVersion::from(CommitVersion(1)), diffs, at_millis(0))
}

fn stored(txn: &TestingTx, view: &View, key: &EncodedKey) -> Vec<Value> {
	let shape = row_shape_from_columns(RowFamily::Table, view.columns());
	let row = txn.rows.get(key).expect("the view row must be stored under this key");
	(0..view.columns().len()).map(|index| shape.get_value(row, index)).collect()
}

fn emitted(view: &View, rows: &[Row], column: &str) -> Vec<Value> {
	row_values(&view_layout(view).unwrap(), rows, column)
}

fn sort_runs(txn: &mut TestingTx, view: &View, sort: &[ViewSortKey], rows: &[Row]) -> Result<Vec<SortRun>, ValueError> {
	// The expected key must come from the sink's own sort encoding, otherwise a key mismatch goes unseen.
	let layout = positions_layout();
	let slots = view
		.columns()
		.iter()
		.map(|column| layout.columns()[layout.position(&column.name).unwrap()].slot)
		.collect();
	value_sort_runs(txn, sort, view.columns(), &SinkRows::of(rows, slots))
}

fn row_numbers(view: &View, rows: &[Row]) -> Vec<RowNumber> {
	emitted(view, rows, SystemColumn::RowNumbers.name())
		.into_iter()
		.map(|value| match value {
			Value::Uint64(n) => RowNumber(n),
			other => panic!("a row number must be a uint64, got {other:?}"),
		})
		.collect()
}

fn utf8(text: &str) -> Value {
	Value::Utf8(text.to_string())
}

#[test]
fn an_insert_stores_each_source_row_under_its_row_key_and_emits_the_insert_once() {
	let mut txn = TestingTx::default();
	let view = view(plain_symbol(), Vec::new(), &[]);
	let storage = view.storage_id();

	sink(&view)
		.apply(
			&mut txn,
			&positions_layout(),
			change(vec![Diff::insert(inserted(&[(1, "sol", 10), (2, "eth", 20)]))]),
		)
		.unwrap();

	let row_keys = RowKeys::new(storage);
	assert_eq!(txn.rows.len(), 2);
	assert_eq!(stored(&txn, &view, &row_keys.key(None, None, RowNumber(1))), vec![utf8("sol"), Value::Int64(10)]);
	assert_eq!(stored(&txn, &view, &row_keys.key(None, None, RowNumber(2))), vec![utf8("eth"), Value::Int64(20)]);
	assert_eq!(txn.emitted.len(), 1);
	let (
		emitted_view,
		Diff::Insert {
			post,
			..
		},
	) = &txn.emitted[0]
	else {
		panic!("an insert must be emitted as an insert: {:?}", txn.emitted[0]);
	};
	assert_eq!(*emitted_view, VIEW);
	assert_eq!(row_numbers(&view, post), &[RowNumber(1), RowNumber(2)]);
	assert_eq!(emitted(&view, post, "qty"), vec![Value::Int64(10), Value::Int64(20)]);
}

#[test]
fn an_update_moves_the_row_to_its_new_key_and_stores_the_post_rows_time() {
	let mut txn = TestingTx {
		clock: MockClock::from_millis(500),
		..Default::default()
	};
	let view = view(plain_symbol(), by_qty(), &[]);
	let storage = view.storage_id();
	let mut sink = sink(&view);
	let pre = inserted(&[(1, "sol", 10)]);
	let post = positions(&[(1, "sol", 30)], at_millis(77));
	let row_keys = RowKeys::new(storage);
	let pre_key = row_keys.key(None, sort_runs(&mut txn, &view, &by_qty(), &pre).unwrap().first(), RowNumber(1));
	let post_key = row_keys.key(None, sort_runs(&mut txn, &view, &by_qty(), &post).unwrap().first(), RowNumber(1));
	sink.apply(&mut txn, &positions_layout(), change(vec![Diff::insert(pre.clone())])).unwrap();

	sink.apply(&mut txn, &positions_layout(), change(vec![Diff::update(pre, post)])).unwrap();

	assert_ne!(pre_key.as_slice(), post_key.as_slice());
	assert!(!txn.rows.contains_key(&pre_key), "the row must leave its pre key");
	assert_eq!(txn.rows.len(), 1);
	assert_eq!(stored(&txn, &view, &post_key), vec![utf8("sol"), Value::Int64(30)]);
	let row = EncodedTableRow::from(txn.rows[&post_key].clone());
	assert_eq!(row.time(), Some(at_millis(77)), "the view row must store the post row's #time, not the stored one");
	assert_eq!(txn.emitted.len(), 2);
	let (
		emitted_view,
		Diff::Update {
			pre,
			post,
			..
		},
	) = &txn.emitted[1]
	else {
		panic!("an update must be emitted as an update: {:?}", txn.emitted[1]);
	};
	assert_eq!(*emitted_view, VIEW);
	assert_eq!(emitted(&view, pre, "qty"), vec![Value::Int64(10)]);
	assert_eq!(emitted(&view, post, "qty"), vec![Value::Int64(30)]);
}

#[test]
fn a_remove_deletes_only_the_removed_view_row_and_emits_the_remove() {
	let mut txn = TestingTx::default();
	let view = view(plain_symbol(), Vec::new(), &[]);
	let storage = view.storage_id();
	let mut sink = sink(&view);
	sink.apply(
		&mut txn,
		&positions_layout(),
		change(vec![Diff::insert(inserted(&[(1, "sol", 10), (2, "eth", 20)]))]),
	)
	.unwrap();

	sink.apply(&mut txn, &positions_layout(), change(vec![Diff::remove(inserted(&[(1, "sol", 10)]))])).unwrap();

	let row_keys = RowKeys::new(storage);
	assert_eq!(txn.rows.len(), 1);
	assert!(!txn.rows.contains_key(&row_keys.key(None, None, RowNumber(1))));
	assert_eq!(stored(&txn, &view, &row_keys.key(None, None, RowNumber(2))), vec![utf8("eth"), Value::Int64(20)]);
	assert_eq!(txn.emitted.len(), 2);
	let (
		emitted_view,
		Diff::Remove {
			pre,
			..
		},
	) = &txn.emitted[1]
	else {
		panic!("a remove must be emitted as a remove: {:?}", txn.emitted[1]);
	};
	assert_eq!(*emitted_view, VIEW);
	assert_eq!(row_numbers(&view, pre), &[RowNumber(1)]);
}

#[test]
fn a_sorted_view_stores_rows_under_sort_keys_so_key_order_follows_the_sort_column() {
	let mut txn = TestingTx::default();
	let view = view(plain_symbol(), by_qty(), &[]);
	let storage = view.storage_id();
	let rows = inserted(&[(1, "sol", 30), (2, "eth", 10), (3, "btc", 20)]);

	sink(&view).apply(&mut txn, &positions_layout(), change(vec![Diff::insert(rows.clone())])).unwrap();

	assert_eq!(txn.rows.len(), 3);
	for (row_idx, row_number) in [RowNumber(1), RowNumber(2), RowNumber(3)].into_iter().enumerate() {
		let key = RowKeys::new(storage).key(
			None,
			sort_runs(&mut txn, &view, &by_qty(), &rows).unwrap().get(row_idx),
			row_number,
		);
		assert!(txn.rows.contains_key(&key), "row {} must be stored under its sort key", row_number.0);
	}
	let shape = row_shape_from_columns(RowFamily::Table, view.columns());
	assert_eq!(
		txn.rows.values().map(|row| shape.get_value(row, 1)).collect::<Vec<_>>(),
		vec![Value::Int64(10), Value::Int64(20), Value::Int64(30)]
	);
}

#[test]
fn a_partitioned_view_stores_rows_under_their_partition_key_and_registers_the_partition() {
	let mut txn = TestingTx::default();
	let view = view(plain_symbol(), Vec::new(), &["sym"]);
	let storage = view.storage_id();
	let rows = inserted(&[(1, "sol", 10), (2, "eth", 20)]);
	let sol = PartitionLayout::of(view.columns(), view.partition_by())
		.partition_of_constants(&[utf8("sol")])
		.unwrap();
	let eth = PartitionLayout::of(view.columns(), view.partition_by())
		.partition_of_constants(&[utf8("eth")])
		.unwrap();

	sink(&view).apply(&mut txn, &positions_layout(), change(vec![Diff::insert(rows.clone())])).unwrap();

	let row_keys = RowKeys::new(storage);
	let sol_key = row_keys.key(Some(&sol), None, RowNumber(1));
	let eth_key = row_keys.key(Some(&eth), None, RowNumber(2));
	assert_eq!(stored(&txn, &view, &sol_key), vec![utf8("sol"), Value::Int64(10)]);
	assert_eq!(stored(&txn, &view, &eth_key), vec![utf8("eth"), Value::Int64(20)]);
	assert!(!txn.rows.contains_key(&row_keys.key(None, None, RowNumber(1))));
	assert!(txn.rows.contains_key(&PartitionKey::encoded(ObjectId::view(VIEW), sol)));
	assert!(txn.rows.contains_key(&PartitionKey::encoded(ObjectId::view(VIEW), eth)));
	assert_eq!(txn.rows.len(), 4);
}

#[test]
fn an_update_that_changes_a_rows_partition_moves_the_row_to_the_new_partition() {
	let mut txn = TestingTx::default();
	let view = view(plain_symbol(), Vec::new(), &["sym"]);
	let storage = view.storage_id();
	let sol = PartitionLayout::of(view.columns(), view.partition_by())
		.partition_of_constants(&[utf8("sol")])
		.unwrap();
	let eth = PartitionLayout::of(view.columns(), view.partition_by())
		.partition_of_constants(&[utf8("eth")])
		.unwrap();
	let mut sink = sink(&view);
	sink.apply(&mut txn, &positions_layout(), change(vec![Diff::insert(inserted(&[(1, "sol", 10)]))])).unwrap();

	sink.apply(
		&mut txn,
		&positions_layout(),
		change(vec![Diff::update(inserted(&[(1, "sol", 10)]), inserted(&[(1, "eth", 10)]))]),
	)
	.unwrap();

	let row_keys = RowKeys::new(storage);
	assert!(!txn.rows.contains_key(&row_keys.key(Some(&sol), None, RowNumber(1))));
	assert_eq!(
		stored(&txn, &view, &row_keys.key(Some(&eth), None, RowNumber(1))),
		vec![utf8("eth"), Value::Int64(10)]
	);
	assert_eq!(txn.emitted.len(), 2);
}

#[test]
fn a_dictionary_view_column_stores_the_interned_entry_id_and_emits_the_entry_id() {
	let mut txn = TestingTx::default();
	txn.dictionaries.insert(SYMBOLS, symbols());
	txn.intern(&symbols(), &[utf8("eth")]).unwrap();
	let symbol = column(
		0,
		"sym",
		TypeConstraint::with_constraint(ValueType::Utf8, Constraint::Dictionary(SYMBOLS, ValueType::Uint16)),
		Some(SYMBOLS),
	);
	let view = view(symbol, Vec::new(), &[]);
	let storage = view.storage_id();

	sink(&view)
		.apply(
			&mut txn,
			&positions_layout(),
			change(vec![Diff::insert(inserted(&[(1, "sol", 10), (2, "eth", 20)]))]),
		)
		.unwrap();

	let sol = txn.intern(&symbols(), &[utf8("sol")]).unwrap()[0];
	let eth = txn.intern(&symbols(), &[utf8("eth")]).unwrap()[0];
	assert_ne!(sol, eth);
	assert_eq!(txn.dictionary_values[&SYMBOLS], vec![utf8("eth"), utf8("sol")]);
	let row_keys = RowKeys::new(storage);
	assert_eq!(stored(&txn, &view, &row_keys.key(None, None, RowNumber(1)))[0], sol.to_value(TypeRef::UTF8));
	assert_eq!(stored(&txn, &view, &row_keys.key(None, None, RowNumber(2)))[0], eth.to_value(TypeRef::UTF8));
	let (
		_,
		Diff::Insert {
			post,
			..
		},
	) = &txn.emitted[0]
	else {
		panic!("an insert must be emitted as an insert: {:?}", txn.emitted[0]);
	};
	assert_eq!(emitted(&view, post, "sym"), vec![sol.to_value(TypeRef::UTF8), eth.to_value(TypeRef::UTF8)]);
}
