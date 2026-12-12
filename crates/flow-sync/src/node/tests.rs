// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, shape::RowFamily, view::Row};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion, TimeSource},
	interface::{
		catalog::{
			column::{Column, ColumnIndex, columns_layout},
			dictionary::Dictionary,
			flow::OperatorId,
			id::{
				column::ColumnId,
				object::{NamespaceId, TableId},
			},
			object::ObjectId,
			table::Table,
		},
		change::{Change, ChangeOrigin, Diff},
	},
};
use reifydb_flow::{
	operator::{sort::SortOperator, source::SourceOperator},
	txn::Intern,
};
use reifydb_routine_abi::value_call::border_layout;
use reifydb_testing_flow::rows::{row_values, sparse_rows_of};
use reifydb_value::{
	factory::time::at_millis,
	value::{
		Value,
		constraint::TypeConstraint,
		dictionary::{DictionaryEntryId, DictionaryId},
		row_number::RowNumber,
		system_columns::SystemColumn,
		value_type::{ValueType, interned::TypeRef, type_spec::TypeSpec},
	},
};

use super::Node;
use crate::testing::TestingTx;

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

fn trades_table() -> Table {
	Table {
		id: TableId(1),
		namespace: NamespaceId(1),
		name: "trades".to_string(),
		columns: vec![
			column(0, "qty", TypeConstraint::of(ValueType::Int64), None),
			column(
				1,
				"symbol",
				TypeConstraint::dictionary(SYMBOLS, ValueType::Uint16, TypeSpec::bare(ValueType::Utf8)),
				Some(SYMBOLS),
			),
		],
		primary_key: None,
		partition_by: Vec::new(),
		time: TimeSource::None,
	}
}

fn trades(rows: &[(u64, i64, DictionaryEntryId)]) -> Vec<Row> {
	// Lifted rows follow the source layout, otherwise the source has no commit version slot to stamp.
	let layout = border_layout(&columns_layout(&trades_table().columns, RowFamily::Table).unwrap()).unwrap();
	let rows = rows
		.iter()
		.map(|(row, qty, entry)| {
			vec![
				("qty", Value::Int64(*qty)),
				("symbol", entry.to_value(TypeRef::UTF8)),
				(SystemColumn::RowNumbers.name(), Value::Uint64(*row)),
				(SystemColumn::CreatedAt.name(), Value::DateTime(at_millis(10))),
				(SystemColumn::UpdatedAt.name(), Value::DateTime(at_millis(20))),
				(SystemColumn::Time.name(), Value::DateTime(at_millis(30))),
			]
		})
		.collect();
	sparse_rows_of(&layout, rows)
}

fn values(layout: &RowLayout, rows: &[Row], index: usize) -> Vec<Value> {
	row_values(layout, rows, &layout.columns()[index].name)
}

fn utf8(text: &str) -> Value {
	Value::Utf8(text.to_string())
}

fn version() -> ChangeVersion {
	ChangeVersion::from(CommitVersion(3))
}

#[test]
fn a_table_source_hands_downstream_the_entry_ids_it_was_given() {
	let mut txn = TestingTx::default();
	txn.dictionaries.insert(SYMBOLS, symbols());
	let sol = txn.intern(&symbols(), &[utf8("sol")]).unwrap()[0];
	let eth = txn.intern(&symbols(), &[utf8("eth")]).unwrap()[0];
	let mut source = Node::Source(
		SourceOperator::from_columns(OperatorId(1), &trades_table().columns, RowFamily::Table).unwrap(),
	);
	let output = source.output_layout().unwrap().expect("a source declares its layout");

	let out = source
		.apply(
			&mut txn,
			Change::from_object(
				ObjectId::table(TableId(1)),
				version(),
				vec![
					Diff::insert(trades(&[(1, 10, sol), (2, 20, eth)])),
					Diff::update(trades(&[(1, 10, sol)]), trades(&[(1, 15, eth)])),
					Diff::remove(trades(&[(2, 20, eth)])),
				],
				at_millis(5),
			),
		)
		.unwrap();

	assert_eq!(out.origin, ChangeOrigin::Flow(OperatorId(1)));
	assert_eq!(out.diffs.len(), 3);
	let Diff::Insert {
		post,
		..
	} = &out.diffs[0]
	else {
		panic!("the insert must stay an insert: {:?}", out.diffs[0]);
	};
	assert_eq!(
		values(&output, post, 1),
		vec![Value::DictionaryId(sol, TypeRef::UTF8), Value::DictionaryId(eth, TypeRef::UTF8)]
	);
	assert_eq!(row_values(&output, post, "qty"), vec![Value::Int64(10), Value::Int64(20)]);
	assert_eq!(
		row_values(&output, post, SystemColumn::RowNumbers.name())
			.into_iter()
			.map(|value| match value {
				Value::Uint64(n) => RowNumber(n),
				other => panic!("a row number must be a uint64, got {other:?}"),
			})
			.collect::<Vec<_>>(),
		&[RowNumber(1), RowNumber(2)]
	);
	let Diff::Update {
		pre,
		post,
		..
	} = &out.diffs[1]
	else {
		panic!("the update must stay an update: {:?}", out.diffs[1]);
	};
	assert_eq!(values(&output, pre, 1), vec![Value::DictionaryId(sol, TypeRef::UTF8)]);
	assert_eq!(values(&output, post, 1), vec![Value::DictionaryId(eth, TypeRef::UTF8)]);
	let Diff::Remove {
		pre,
		..
	} = &out.diffs[2]
	else {
		panic!("the remove must stay a remove: {:?}", out.diffs[2]);
	};
	assert_eq!(values(&output, pre, 1), vec![Value::DictionaryId(eth, TypeRef::UTF8)]);
	let schema = source
		.output_layout()
		.unwrap()
		.map(|layout| layout.user_layout().unwrap())
		.expect("a source declares its schema");
	assert_eq!(schema.columns()[1].field_type.dictionary_id, Some(SYMBOLS));
}

#[test]
fn a_sort_forwards_every_diff_untouched_under_its_own_origin() {
	let mut txn = TestingTx::default();
	let entry = DictionaryEntryId::U16(0);
	let diffs = vec![
		Diff::insert(trades(&[(1, 10, entry), (2, 20, entry)])),
		Diff::update(trades(&[(3, 30, entry)]), trades(&[(3, 31, entry)])),
		Diff::remove(trades(&[(4, 40, entry)])),
	];
	let mut sort = Node::Sort(SortOperator::new(None, OperatorId(4)));

	let out =
		sort.apply(&mut txn, Change::from_flow(OperatorId(2), version(), diffs.clone(), at_millis(5))).unwrap();

	assert_eq!(out.origin, ChangeOrigin::Flow(OperatorId(4)));
	assert_eq!(out.version, version());
	assert_eq!(out.changed_at, at_millis(5));
	assert_eq!(format!("{:?}", out.diffs.as_slice()), format!("{:?}", diffs));
}
