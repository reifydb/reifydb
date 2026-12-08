// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{str::FromStr, sync::Arc};

use arrow_array::{Array, ArrayRef, Float32Array, Float64Array};
use arrow_schema::FieldRef;
use reifydb_core::{
	sort::SortDirection,
	value::column::{builder::ColumnBuilder, factory},
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		blob::Blob,
		column_view::ColumnView,
		constraint::{precision::Precision, scale::Scale},
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		dictionary::DictionaryEntryId,
		duration::Duration,
		time::Time,
		uuid::parse::{parse_identity_id, parse_uuid4, parse_uuid7},
		value_type::ValueType,
	},
};

use super::{sort_rows, top_rows};

fn view(column: &(FieldRef, ArrayRef)) -> ColumnView<'_> {
	ColumnView::try_from(column).expect("a factory column must form a view")
}

fn ranked(data: (FieldRef, ArrayRef), direction: SortDirection) -> Vec<usize> {
	let row_count = data.1.len();
	sort_rows(&[(view(&data), direction)], row_count).expect("ranking must succeed")
}

#[test]
fn a_dictionary_id_key_ranks_widest_first_then_by_its_number() {
	let data = factory::dictionary_id(
		"k",
		[DictionaryEntryId::U2(256), DictionaryEntryId::U1(5), DictionaryEntryId::U8(1)],
	);

	assert_eq!(ranked(data, SortDirection::Asc), vec![2, 0, 1]);
}

#[test]
fn a_decimal_key_ranks_numerically_so_equal_values_of_different_scale_tie() {
	let decimal = |text: &str| Decimal::from_str(text).expect("a decimal literal");
	let data = factory::decimal(
		"k",
		Precision::new(10),
		Scale::new(2),
		[decimal("1.00"), decimal("0.5"), decimal("1.0")],
	);

	assert_eq!(ranked(data, SortDirection::Asc), vec![1, 0, 2]);
}

#[test]
fn rows_tied_on_every_key_keep_their_input_order() {
	let data = factory::int32("k", [7, 7, 7, 7]);

	assert_eq!(ranked(data.clone(), SortDirection::Asc), vec![0, 1, 2, 3]);
	assert_eq!(ranked(data, SortDirection::Desc), vec![0, 1, 2, 3]);
}

#[test]
fn a_limit_keeps_the_earliest_rows_among_ties() {
	let data = factory::int32("k", [5, 5, 5, 5, 5]);
	let row_count = data.1.len();

	let indices = top_rows(&[(view(&data), SortDirection::Asc)], row_count, 3).expect("ranking");

	assert_eq!(indices, vec![0, 1, 2]);
}

fn column_of(ty: ValueType, values: Vec<Value>) -> (FieldRef, ArrayRef) {
	let mut builder = ColumnBuilder::with_capacity(ValueType::Option(Box::new(ty)), values.len());
	for value in values {
		builder.push_value(value);
	}
	builder.finish("k")
}

fn raw_floats(ty: ValueType) -> (FieldRef, ArrayRef) {
	let cells = [Some(1.5), Some(f64::NAN), Some(-0.0), None, Some(0.0), Some(-2.0), Some(f64::NAN)];
	let (field, _) = ColumnBuilder::with_capacity(ValueType::Option(Box::new(ty.clone())), 0).finish("k");
	let array: ArrayRef = match ty {
		ValueType::Float32 => Arc::new(Float32Array::from_iter(cells.map(|cell| cell.map(|v| v as f32)))),
		_ => Arc::new(Float64Array::from_iter(cells)),
	};
	(field, array)
}

#[test]
fn raw_float_keys_sort_nan_with_the_nones_and_negative_zero_tied_with_zero() {
	for ty in [ValueType::Float32, ValueType::Float64] {
		let data = raw_floats(ty.clone());
		assert_eq!(ranked(data.clone(), SortDirection::Asc), vec![5, 2, 4, 0, 1, 3, 6], "{ty:?} asc");
		assert_eq!(ranked(data, SortDirection::Desc), vec![1, 3, 6, 0, 2, 4, 5], "{ty:?} desc");
	}
}

#[test]
fn a_limit_keeps_the_best_rows_of_the_whole_input_in_key_order() {
	let data = factory::int32("k", [5, 1, 4, 2, 3, 1]);
	let row_count = data.1.len();

	let asc = top_rows(&[(view(&data), SortDirection::Asc)], row_count, 3).expect("ranking");
	let desc = top_rows(&[(view(&data), SortDirection::Desc)], row_count, 2).expect("ranking");
	let past_the_end = top_rows(&[(view(&data), SortDirection::Asc)], row_count, 10).expect("ranking");

	assert_eq!(asc, vec![1, 5, 3]);
	assert_eq!(desc, vec![0, 2]);
	assert_eq!(past_the_end, sort_rows(&[(view(&data), SortDirection::Asc)], row_count).expect("ranking"));
}

#[test]
fn a_dictionary_id_column_sorts_in_stored_key_order_widest_first_with_nones_last_ascending() {
	let none = Value::none_of;
	let data = column_of(
		ValueType::DictionaryId,
		vec![
			Value::DictionaryId(DictionaryEntryId::U2(256)),
			Value::DictionaryId(DictionaryEntryId::U1(5)),
			none(ValueType::DictionaryId),
			Value::DictionaryId(DictionaryEntryId::U8(1)),
			Value::DictionaryId(DictionaryEntryId::U1(5)),
			Value::DictionaryId(DictionaryEntryId::U4(70_000)),
		],
	);

	assert_eq!(ranked(data.clone(), SortDirection::Asc), vec![3, 5, 0, 1, 4, 2]);
	assert_eq!(ranked(data, SortDirection::Desc), vec![2, 1, 4, 0, 5, 3]);
}

fn value_order(data: &(FieldRef, ArrayRef), direction: &SortDirection) -> Vec<usize> {
	let view = view(data);
	let mut indices: Vec<usize> = (0..view.len()).collect();
	indices.sort_by(|&left, &right| {
		let ordering = view.get_value(left).cmp(&view.get_value(right));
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
			let typed = sort_rows(&[(view(&data), direction.clone())], data.1.len()).expect("ranking");
			assert_eq!(typed, value_order(&data, &direction), "{} {direction:?}", data.1.data_type());
		}
	}
}
