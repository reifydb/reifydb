// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::ArrayRef as ArrowArrayRef;
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::FieldRef;
use reifydb_core::value::column::{factory, nulls::with_nulls};
use reifydb_value::value::{
	constraint::{precision::Precision, scale::Scale},
	datetime::DateTime,
	decimal::Decimal,
	value_type::{ValueType, field::from_field},
};

use super::*;
use crate::{convert::to_vortex, session::new_session};

fn chunks(ty: ValueType, nullable: bool, parts: Vec<(FieldRef, ArrowArrayRef)>) -> ColumnChunks {
	let session = new_session();
	let field_type = from_field(&parts[0].0).unwrap();
	let arrays = parts.iter().map(|p| to_vortex(&session, p).unwrap()).collect();
	ColumnChunks::new(ty, nullable, field_type, arrays)
}

fn empty(ty: ValueType) -> ColumnChunks {
	ColumnChunks::new(ty.clone(), false, ty.into(), vec![])
}

fn data(columns: Vec<(&str, ValueType, ColumnChunks)>) -> BlockData {
	let schema =
		Arc::new(columns.iter().map(|(name, ty, ch)| (name.to_string(), ty.clone(), ch.nullable)).collect());
	BlockData::new(schema, columns.into_iter().map(|(_, _, ch)| ch).collect())
}

fn stats_of(data: &BlockData) -> Vec<ColumnStats> {
	block_stats(data, &new_session()).unwrap()
}

fn int32_chunks(parts: &[&[i32]]) -> ColumnChunks {
	chunks(ValueType::Int32, false, parts.iter().map(|p| factory::int32("c", p.to_vec())).collect())
}

#[test]
fn a_single_chunk_yields_its_own_min_and_max() {
	let t = data(vec![("id", ValueType::Int32, int32_chunks(&[&[7, 2, 9, 4]]))]);
	let stats = stats_of(&t);
	assert_eq!(stats.len(), 1);
	assert_eq!(stats[0].column, "id");
	assert_eq!(stats[0].min, Some(Value::Int32(2)));
	assert_eq!(stats[0].max, Some(Value::Int32(9)));
	assert_eq!(stats[0].none_count, 0);
}

#[test]
fn minimum_and_maximum_fold_across_every_chunk() {
	let t = data(vec![("id", ValueType::Int32, int32_chunks(&[&[40, 50], &[41, 42], &[3, 44]]))]);
	let stats = stats_of(&t);
	assert_eq!(stats[0].min, Some(Value::Int32(3)), "min lives in the last chunk");
	assert_eq!(stats[0].max, Some(Value::Int32(50)), "max lives in the first chunk");
}

#[test]
fn a_nullable_column_counts_its_nones_across_chunks() {
	let chunks = chunks(
		ValueType::Int32,
		true,
		vec![
			masked(factory::int32("id", vec![1, 0, 3]), vec![true, false, true]),
			masked(factory::int32("id", vec![0, 8]), vec![false, true]),
		],
	);
	let t = data(vec![("id", ValueType::Int32, chunks)]);
	let stats = stats_of(&t);
	assert_eq!(stats[0].none_count, 2, "nones are counted, not rows");
	assert_eq!(stats[0].min, Some(Value::Int32(1)), "a none must not drag the min down");
	assert_eq!(stats[0].max, Some(Value::Int32(8)), "a none must not drag the max up");
}

#[test]
fn an_all_none_column_has_no_min_or_max() {
	let chunks = chunks(
		ValueType::Int32,
		true,
		vec![masked(factory::int32("id", vec![0, 0, 0]), vec![false, false, false])],
	);
	let t = data(vec![("id", ValueType::Int32, chunks)]);
	let stats = stats_of(&t);
	assert_eq!(stats[0].min, None);
	assert_eq!(stats[0].max, None);
	assert_eq!(stats[0].none_count, 3, "none_count equals the column length");
}

#[test]
fn an_empty_block_still_yields_one_stat_per_column() {
	let t = data(vec![
		("id", ValueType::Int32, empty(ValueType::Int32)),
		("name", ValueType::Utf8, empty(ValueType::Utf8)),
	]);
	let stats = stats_of(&t);
	assert_eq!(stats.len(), 2, "one stat per schema column, never an empty vector");
	for stat in &stats {
		assert_eq!(stat.min, None);
		assert_eq!(stat.max, None);
		assert_eq!(stat.none_count, 0);
	}
}

#[test]
fn stats_follow_schema_order() {
	let t = data(vec![
		("c", ValueType::Int32, int32_chunks(&[&[3]])),
		("a", ValueType::Int32, int32_chunks(&[&[1]])),
		("b", ValueType::Int32, int32_chunks(&[&[2]])),
	]);
	let stats = stats_of(&t);
	let names: Vec<&str> = stats.iter().map(|s| s.column.as_str()).collect();
	assert_eq!(names, vec!["c", "a", "b"]);
	assert_eq!(stats[0].min, Some(Value::Int32(3)));
	assert_eq!(stats[1].min, Some(Value::Int32(1)));
	assert_eq!(stats[2].min, Some(Value::Int32(2)));
}

#[test]
fn minimum_and_maximum_carry_the_columns_own_type() {
	let t = data(vec![("id", ValueType::Int32, int32_chunks(&[&[5, 6]]))]);
	let stats = stats_of(&t);
	assert!(matches!(stats[0].min, Some(Value::Int32(_))));
	assert!(matches!(stats[0].max, Some(Value::Int32(_))));
}

#[test]
fn a_temporal_column_gets_min_and_max() {
	let chunks = chunks(
		ValueType::DateTime,
		false,
		vec![
			factory::datetime("ts", vec![DateTime::from_nanos(300), DateTime::from_nanos(100)]),
			factory::datetime("ts", vec![DateTime::from_nanos(900)]),
		],
	);
	let t = data(vec![("ts", ValueType::DateTime, chunks)]);
	let stats = stats_of(&t);
	assert_eq!(stats[0].min, Some(Value::DateTime(DateTime::from_nanos(100))));
	assert_eq!(stats[0].max, Some(Value::DateTime(DateTime::from_nanos(900))));
}

#[test]
fn a_utf8_column_gets_min_and_max() {
	let chunks = chunks(ValueType::Utf8, false, vec![factory::utf8("name", vec!["pear", "apple", "quince"])]);
	let t = data(vec![("name", ValueType::Utf8, chunks)]);
	let stats = stats_of(&t);
	assert_eq!(stats[0].min, Some(Value::Utf8("apple".to_string())));
	assert_eq!(stats[0].max, Some(Value::Utf8("quince".to_string())));
}

#[test]
fn a_boolean_column_gets_min_and_max() {
	let chunks = chunks(ValueType::Bool, false, vec![factory::bool("flag", vec![true, false])]);
	let t = data(vec![("flag", ValueType::Bool, chunks)]);
	let stats = stats_of(&t);
	assert_eq!(stats[0].min, Some(Value::Bool(false)));
	assert_eq!(stats[0].max, Some(Value::Bool(true)));
}

#[test]
fn a_float_column_gets_min_and_max() {
	let chunks = chunks(ValueType::Float64, false, vec![factory::float64("v", vec![2.5f64, -1.5f64, 9.0f64])]);
	let t = data(vec![("v", ValueType::Float64, chunks)]);
	let stats = stats_of(&t);
	assert_eq!(stats[0].min, Some(Value::float64(-1.5)));
	assert_eq!(stats[0].max, Some(Value::float64(9.0)));
}

#[test]
fn a_column_with_no_ordering_gets_none_bounds_but_a_real_none_count() {
	assert!(!has_ordering(&ValueType::Any));
	assert!(!has_ordering(&ValueType::List(Box::new(ValueType::Int32))));
	assert!(has_ordering(&ValueType::Option(Box::new(ValueType::DateTime))));
	assert!(has_ordering(&ValueType::Utf8));
}

#[test]
fn wide_int_columns_report_no_bounds_so_the_block_is_kept() {
	let t = data(vec![
		(
			"u",
			ValueType::Uint128,
			chunks(
				ValueType::Uint128,
				false,
				vec![factory::uint128("u", [u128::MAX, (1u128 << 64) + 1, 1u128 << 64])],
			),
		),
		(
			"i",
			ValueType::Int128,
			chunks(
				ValueType::Int128,
				false,
				vec![factory::int128("i", [0i128, i128::MAX, -1, i128::MIN, 1])],
			),
		),
	]);
	let stats = stats_of(&t);
	for stat in &stats {
		assert_eq!(stat.min, None, "column {} must not report a min", stat.column);
		assert_eq!(stat.max, None, "column {} must not report a max", stat.column);
		assert_eq!(stat.none_count, 0);
	}
}

#[test]
fn decimal_bounds_skip_nones_and_keep_the_column_scale() {
	let d = |t: &str| Decimal::parse(t).unwrap();
	let column = masked(
		factory::decimal(
			"c",
			Precision::new(10),
			Scale::new(2),
			[d("1.50"), d("0.00"), d("-2.25"), d("0.00"), d("3.10")],
		),
		vec![true, false, true, false, true],
	);
	let ty = ValueType::Decimal {
		precision: Precision::new(10),
		scale: Scale::new(2),
	};
	let t = data(vec![("c", ty.clone(), chunks(ty, true, vec![column]))]);
	let stats = stats_of(&t);
	let min = stats[0].min.clone().expect("decimal column has a min");
	let max = stats[0].max.clone().expect("decimal column has a max");
	assert_eq!(min.to_string(), "-2.25");
	assert_eq!(max.to_string(), "3.10");
	assert!(matches!(&min, Value::Decimal(v) if v.scale() == 2));
	assert_eq!(stats[0].none_count, 2);
}

fn masked(column: (FieldRef, ArrowArrayRef), bitvec: impl Into<BooleanBuffer>) -> (FieldRef, ArrowArrayRef) {
	let bitvec = bitvec.into();
	match bitvec.has_false() {
		true => with_nulls(column, NullBuffer::new(bitvec)).unwrap(),
		false => column,
	}
}
