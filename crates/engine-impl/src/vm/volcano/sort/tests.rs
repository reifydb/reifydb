// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{str::FromStr, vec::IntoIter};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::{
	sort::{SortDirection, SortKey},
	value::rows::{typed_column, typed_rows},
};
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		blob::Blob,
		constraint::{precision::Precision, scale::Scale},
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		dictionary::DictionaryEntryId,
		duration::Duration,
		identity::IdentityId,
		time::Time,
		uuid::parse::{parse_identity_id, parse_uuid4, parse_uuid7},
		value_type::{ValueType, field::FieldType, scalar::ScalarType, type_spec::TypeSpec},
	},
};

use super::SortNode;
use crate::vm::{
	services::Services,
	volcano::{
		query::{Next, QueryContext, QueryNode, query_budget},
		top_k::TopKNode,
	},
};

struct RowsNode {
	layout: RowLayout,
	rows: IntoIter<Row>,
}

impl QueryNode for RowsNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		Ok(self.rows.next().into())
	}

	fn describe(&self) -> (&'static str, String) {
		("RowsNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}

fn source(data: (ValueType, Vec<Value>)) -> Box<dyn QueryNode> {
	// Each row carries its input position in i, so the node output reads back as input indices.
	let row_count = data.1.len() as i32;
	let (field_type, values) = typed_column(
		Some(TypeSpec::bare(data.0)),
		data.1,
		&|| Fragment::internal("none"),
		|row, expected, found| panic!("key row {row} holds a {found} value, the column is {expected}"),
	)
	.expect("a key column");
	let (layout, rows) = typed_rows(vec![
		("k".to_string(), field_type, values),
		("i".to_string(), FieldType::from(ValueType::Int32), (0..row_count).map(Value::Int32).collect()),
	])
	.expect("a key and an index column");
	Box::new(RowsNode {
		layout,
		rows: rows.into_iter(),
	})
}

fn by(direction: SortDirection) -> Vec<SortKey> {
	vec![SortKey {
		column: Fragment::testing("k"),
		direction,
	}]
}

fn drain(mut node: impl QueryNode) -> Vec<usize> {
	let services = Services::testing();
	let mut txn = create_test_admin_transaction();
	let mut ctx = QueryContext {
		services: services.clone(),
		source: None,
		batch_size: 2,
		params: Params::default(),
		symbols: SymbolTable::new(),
		identity: IdentityId::system(),
		memory: query_budget(&services),
		statement: txn.context().statement,
		io: None,
		returning: None,
	};
	let index = node.layout().position("i").expect("the index column survives the node");
	let slot = node.layout().columns()[index].slot;
	let mut order = Vec::new();
	while let Next::Row(row) = node.next(&mut Transaction::Admin(&mut txn), &mut ctx).expect("ranking must succeed")
	{
		match row.value(slot) {
			Value::Int32(position) => order.push(position as usize),
			other => panic!("the index column must read back as int32, got {other:?}"),
		}
	}
	order
}

fn ranked(data: (ValueType, Vec<Value>), direction: SortDirection) -> Vec<usize> {
	drain(SortNode::new(source(data), by(direction)).expect("the sort node builds"))
}

fn top(data: (ValueType, Vec<Value>), direction: SortDirection, limit: usize) -> Vec<usize> {
	drain(TopKNode::new(source(data), by(direction), limit).expect("the top-k node builds"))
}

#[test]
fn a_dictionary_id_key_ranks_widest_first_then_by_its_number() {
	let data = (
		ValueType::DictionaryId(ScalarType::Utf8),
		[DictionaryEntryId::U16(256), DictionaryEntryId::U8(5), DictionaryEntryId::U64(1)]
			.map(|id| id.to_value(ScalarType::Utf8))
			.to_vec(),
	);

	assert_eq!(ranked(data, SortDirection::Asc), vec![2, 0, 1]);
}

#[test]
fn a_decimal_key_ranks_numerically_so_equal_values_of_different_scale_tie() {
	let decimal = |text: &str| Decimal::from_str(text).expect("a decimal literal");
	let data = (
		ValueType::decimal(Precision::new(10), Scale::new(2)),
		[decimal("1.00"), decimal("0.5"), decimal("1.0")].map(Value::Decimal).to_vec(),
	);

	assert_eq!(ranked(data, SortDirection::Asc), vec![1, 0, 2]);
}

#[test]
fn rows_tied_on_every_key_keep_their_input_order() {
	let data = (ValueType::Int32, [7, 7, 7, 7].map(Value::Int32).to_vec());

	assert_eq!(ranked(data.clone(), SortDirection::Asc), vec![0, 1, 2, 3]);
	assert_eq!(ranked(data, SortDirection::Desc), vec![0, 1, 2, 3]);
}

#[test]
fn a_limit_keeps_the_earliest_rows_among_ties() {
	let data = (ValueType::Int32, [5, 5, 5, 5, 5].map(Value::Int32).to_vec());

	let indices = top(data, SortDirection::Asc, 3);

	assert_eq!(indices, vec![0, 1, 2]);
}

fn column_of(ty: ValueType, values: Vec<Value>) -> (ValueType, Vec<Value>) {
	let (_, values) = typed_column(
		Some(TypeSpec::optional(ty.clone())),
		values,
		&|| Fragment::internal("none"),
		|row, expected, found| panic!("key row {row} holds a {found} value, the column is {expected}"),
	)
	.expect("a key column");
	(ty, values)
}

fn float_keys(ty: ValueType) -> (ValueType, Vec<Value>) {
	let cells = [Some(1.5), Some(f64::NAN), Some(-0.0), None, Some(0.0), Some(-2.0), Some(f64::NAN)];
	let values = cells
		.map(|cell| match (cell, &ty) {
			(None, _) => Value::none_of(ty.clone()),
			(Some(v), ValueType::Float32) => Value::float32(v as f32),
			(Some(v), _) => Value::float64(v),
		})
		.to_vec();
	column_of(ty, values)
}

#[test]
fn float_keys_sort_nan_with_the_nones_and_negative_zero_tied_with_zero() {
	for ty in [ValueType::Float32, ValueType::Float64] {
		let data = float_keys(ty.clone());
		assert_eq!(ranked(data.clone(), SortDirection::Asc), vec![5, 2, 4, 0, 1, 3, 6], "{ty:?} asc");
		assert_eq!(ranked(data, SortDirection::Desc), vec![1, 3, 6, 0, 2, 4, 5], "{ty:?} desc");
	}
}

#[test]
fn a_limit_keeps_the_best_rows_of_the_whole_input_in_key_order() {
	let data = (ValueType::Int32, [5, 1, 4, 2, 3, 1].map(Value::Int32).to_vec());

	let asc = top(data.clone(), SortDirection::Asc, 3);
	let desc = top(data.clone(), SortDirection::Desc, 2);
	let past_the_end = top(data.clone(), SortDirection::Asc, 10);

	assert_eq!(asc, vec![1, 5, 3]);
	assert_eq!(desc, vec![0, 2]);
	assert_eq!(past_the_end, ranked(data, SortDirection::Asc));
}

#[test]
fn a_dictionary_id_column_sorts_in_stored_key_order_widest_first_with_nones_last_ascending() {
	let none = Value::none_of;
	let data = column_of(
		ValueType::DictionaryId(ScalarType::Utf8),
		vec![
			DictionaryEntryId::U16(256).to_value(ScalarType::Utf8),
			DictionaryEntryId::U8(5).to_value(ScalarType::Utf8),
			none(ValueType::DictionaryId(ScalarType::Utf8)),
			DictionaryEntryId::U64(1).to_value(ScalarType::Utf8),
			DictionaryEntryId::U8(5).to_value(ScalarType::Utf8),
			DictionaryEntryId::U32(70_000).to_value(ScalarType::Utf8),
		],
	);

	assert_eq!(ranked(data.clone(), SortDirection::Asc), vec![3, 5, 0, 1, 4, 2]);
	assert_eq!(ranked(data, SortDirection::Desc), vec![2, 1, 4, 0, 5, 3]);
}

fn value_order(data: &(ValueType, Vec<Value>), direction: &SortDirection) -> Vec<usize> {
	let values = &data.1;
	let mut indices: Vec<usize> = (0..values.len()).collect();
	indices.sort_by(|&left, &right| {
		let ordering = values[left].cmp(&values[right]);
		match direction {
			SortDirection::Asc => ordering,
			SortDirection::Desc => ordering.reverse(),
		}
	});
	indices
}

#[test]
fn typed_ranking_matches_value_ordering_for_every_type() {
	let none = Value::none_of;
	let uuid4 = |text: &str| Value::Uuid4(parse_uuid4(Fragment::testing(text)).unwrap());
	let uuid7 = |text: &str| Value::Uuid7(parse_uuid7(Fragment::testing(text)).unwrap());
	let identity = |text: &str| Value::IdentityId(parse_identity_id(Fragment::testing(text)).unwrap());
	let decimal = |text: &str| Value::Decimal(Decimal::from_str(text).unwrap());
	let columns = vec![
		column_of(
			ValueType::Bool,
			vec![Value::Bool(true), none(ValueType::Bool), Value::Bool(false), Value::Bool(true)],
		),
		column_of(
			ValueType::Int8,
			vec![Value::Int8(3), Value::Int8(-1), none(ValueType::Int8), Value::Int8(3), Value::Int8(0)],
		),
		column_of(
			ValueType::Int16,
			vec![
				Value::Int16(3),
				Value::Int16(-1),
				none(ValueType::Int16),
				Value::Int16(3),
				Value::Int16(0),
			],
		),
		column_of(
			ValueType::Int32,
			vec![
				Value::Int32(3),
				Value::Int32(-1),
				none(ValueType::Int32),
				Value::Int32(3),
				Value::Int32(0),
			],
		),
		column_of(
			ValueType::Int64,
			vec![
				Value::Int64(3),
				Value::Int64(-1),
				none(ValueType::Int64),
				Value::Int64(3),
				Value::Int64(0),
			],
		),
		column_of(
			ValueType::Int128,
			vec![
				Value::Int128(3),
				Value::Int128(-1),
				none(ValueType::Int128),
				Value::Int128(3),
				Value::Int128(0),
			],
		),
		column_of(
			ValueType::Uint8,
			vec![
				Value::Uint8(3),
				Value::Uint8(1),
				none(ValueType::Uint8),
				Value::Uint8(3),
				Value::Uint8(0),
			],
		),
		column_of(
			ValueType::Uint16,
			vec![
				Value::Uint16(3),
				Value::Uint16(1),
				none(ValueType::Uint16),
				Value::Uint16(3),
				Value::Uint16(0),
			],
		),
		column_of(
			ValueType::Uint32,
			vec![
				Value::Uint32(3),
				Value::Uint32(1),
				none(ValueType::Uint32),
				Value::Uint32(3),
				Value::Uint32(0),
			],
		),
		column_of(
			ValueType::Uint64,
			vec![
				Value::Uint64(3),
				Value::Uint64(1),
				none(ValueType::Uint64),
				Value::Uint64(3),
				Value::Uint64(0),
			],
		),
		column_of(
			ValueType::Uint128,
			vec![
				Value::Uint128(3),
				Value::Uint128(1),
				none(ValueType::Uint128),
				Value::Uint128(3),
				Value::Uint128(0),
			],
		),
		column_of(
			ValueType::Utf8,
			vec![
				Value::Utf8("b".to_string()),
				none(ValueType::Utf8),
				Value::Utf8("a".to_string()),
				Value::Utf8(String::new()),
				Value::Utf8("b".to_string()),
				Value::Utf8("ab".to_string()),
			],
		),
		column_of(
			ValueType::Blob,
			vec![
				Value::Blob(Blob::new(vec![1])),
				Value::Blob(Blob::new(vec![])),
				none(ValueType::Blob),
				Value::Blob(Blob::new(vec![0, 255])),
				Value::Blob(Blob::new(vec![1])),
			],
		),
		column_of(
			ValueType::Date,
			vec![
				Value::Date(Date::new(2024, 1, 2).unwrap()),
				none(ValueType::Date),
				Value::Date(Date::new(1999, 12, 31).unwrap()),
				Value::Date(Date::new(2024, 1, 2).unwrap()),
			],
		),
		column_of(
			ValueType::DateTime,
			vec![
				Value::DateTime(DateTime::from_nanos(5)),
				none(ValueType::DateTime),
				Value::DateTime(DateTime::from_nanos(-5)),
				Value::DateTime(DateTime::from_nanos(5)),
			],
		),
		column_of(
			ValueType::Time,
			vec![
				Value::Time(Time::from_nanos_since_midnight(10).unwrap()),
				none(ValueType::Time),
				Value::Time(Time::from_nanos_since_midnight(5).unwrap()),
			],
		),
		column_of(
			ValueType::Duration,
			vec![
				Value::Duration(Duration::new(0, 1, 0).unwrap()),
				none(ValueType::Duration),
				Value::Duration(Duration::new(1, 0, 0).unwrap()),
				Value::Duration(Duration::new(0, 0, 5).unwrap()),
			],
		),
		column_of(
			ValueType::Uuid4,
			vec![
				uuid4("ffffffff-ffff-4fff-bfff-ffffffffffff"),
				none(ValueType::Uuid4),
				uuid4("550e8400-e29b-41d4-a716-446655440000"),
			],
		),
		column_of(
			ValueType::Uuid7,
			vec![
				uuid7("0199a5d4-0000-7000-8000-000000000000"),
				none(ValueType::Uuid7),
				uuid7("01890a5d-ac96-774b-bcce-b302099a8057"),
			],
		),
		column_of(
			ValueType::IdentityId,
			vec![
				identity("0199a5d4-0000-7000-8000-000000000000"),
				none(ValueType::IdentityId),
				identity("01890a5d-ac96-774b-bcce-b302099a8057"),
			],
		),
		column_of(
			ValueType::decimal(Precision::new(10), Scale::new(2)),
			vec![
				decimal("1.00"),
				none(ValueType::decimal(Precision::new(10), Scale::new(2))),
				decimal("0.5"),
				decimal("-3.25"),
				decimal("1.0"),
			],
		),
	];
	for data in columns {
		for direction in [SortDirection::Asc, SortDirection::Desc] {
			let expected = value_order(&data, &direction);
			let label = format!("{} {direction:?}", data.0);
			assert_eq!(ranked(data.clone(), direction), expected, "{label}");
		}
	}
}
