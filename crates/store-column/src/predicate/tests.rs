// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::ArrayRef as ArrowArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::{builder::ColumnBuilder, factory};
use reifydb_value::value::value_type::{ValueType, field::from_field};

use super::*;
use crate::{convert::to_vortex, session::new_session};

fn chunks(ty: ValueType, nullable: bool, parts: &[(FieldRef, ArrowArrayRef)]) -> ColumnChunks {
	let session = new_session();
	let field_type = from_field(&parts[0].0).unwrap();
	let arrays = parts.iter().map(|p| to_vortex(&session, p).unwrap()).collect();
	ColumnChunks::new(ty, nullable, field_type, arrays)
}

fn run(data: &BlockData, predicate: &Predicate) -> Selection {
	evaluate(data, predicate, &new_session()).unwrap()
}

fn mkblock(rows: [(i32, bool); 5]) -> BlockData {
	let ids = factory::int32("id", rows.map(|(v, _)| v).to_vec());
	let flags = factory::bool("flag", rows.map(|(_, v)| v).to_vec());
	let id_col = chunks(ValueType::Int32, false, &[ids]);
	let flag_col = chunks(ValueType::Bool, false, &[flags]);
	let schema = Arc::new(vec![
		("id".to_string(), ValueType::Int32, false),
		("flag".to_string(), ValueType::Bool, false),
	]);
	BlockData::new(schema, vec![id_col, flag_col])
}

#[test]
fn evaluate_eq_produces_mask() {
	let t = mkblock([(1, true), (2, false), (3, true), (2, true), (5, false)]);
	let p = Predicate::Eq(ColRef::from("id"), Value::Int32(2));
	let Selection::Mask(m) = run(&t, &p) else {
		panic!("expected Mask selection");
	};
	assert_eq!(m.count_set_bits(), 2);
	assert!(m.value(1));
	assert!(m.value(3));
}

#[test]
fn evaluate_all_collapses_to_selection_all() {
	let t = mkblock([(1, true), (2, true), (3, true), (4, true), (5, true)]);
	let p = Predicate::GtEq(ColRef::from("id"), Value::Int32(0));
	assert!(matches!(run(&t, &p), Selection::All));
}

#[test]
fn evaluate_none_collapses_to_selection_none() {
	let t = mkblock([(1, true), (2, false), (3, true), (4, false), (5, true)]);
	let p = Predicate::Lt(ColRef::from("id"), Value::Int32(0));
	assert!(matches!(run(&t, &p), Selection::None_));
}

#[test]
fn evaluate_and_combines_with_intersection() {
	let t = mkblock([(1, true), (2, false), (3, true), (4, false), (5, true)]);
	let p = Predicate::And(vec![
		Predicate::Gt(ColRef::from("id"), Value::Int32(1)),
		Predicate::Eq(ColRef::from("flag"), Value::Bool(true)),
	]);
	let Selection::Mask(m) = run(&t, &p) else {
		panic!("expected Mask selection");
	};
	assert_eq!(m.count_set_bits(), 2);
	assert!(m.value(2));
	assert!(m.value(4));
}

#[test]
fn evaluate_in_matches_any_value() {
	let t = mkblock([(1, true), (2, false), (3, true), (4, false), (5, true)]);
	let p = Predicate::In(ColRef::from("id"), vec![Value::Int32(2), Value::Int32(5)]);
	let Selection::Mask(m) = run(&t, &p) else {
		panic!("expected Mask selection");
	};
	assert_eq!(m.count_set_bits(), 2);
	assert!(m.value(1));
	assert!(m.value(4));
}

#[test]
fn evaluate_is_none_on_nullable_column() {
	let mut nullable_ids = ColumnBuilder::with_capacity(ValueType::Int32, 4);
	nullable_ids.push::<i32>(10);
	nullable_ids.push_none();
	nullable_ids.push::<i32>(30);
	nullable_ids.push_none();
	let nullable_ids = nullable_ids.finish("id");
	let id_col = chunks(ValueType::Int32, true, &[nullable_ids]);
	let schema = Arc::new(vec![("id".to_string(), ValueType::Int32, true)]);
	let t = BlockData::new(schema, vec![id_col]);

	let Selection::Mask(m) = run(&t, &Predicate::IsNone(ColRef::from("id"))) else {
		panic!("expected Mask selection");
	};
	assert_eq!(m.count_set_bits(), 2);
	assert!(m.value(1));
	assert!(m.value(3));
}

fn int32_chunked(parts: &[&[i32]]) -> ColumnChunks {
	let parts: Vec<_> = parts.iter().map(|p| factory::int32("id", p.to_vec())).collect();
	chunks(ValueType::Int32, false, &parts)
}

fn mkblock_chunked(id_parts: &[&[i32]]) -> BlockData {
	let id_col = int32_chunked(id_parts);
	let schema = Arc::new(vec![("id".to_string(), ValueType::Int32, false)]);
	BlockData::new(schema, vec![id_col])
}

#[test]
fn evaluate_eq_over_multi_chunk_column() {
	let t = mkblock_chunked(&[&[1, 2, 3], &[2, 4, 2], &[5, 2]]);
	let p = Predicate::Eq(ColRef::from("id"), Value::Int32(2));
	let Selection::Mask(m) = run(&t, &p) else {
		panic!("expected Mask selection");
	};
	assert_eq!(m.len(), 8);
	assert_eq!(m.count_set_bits(), 4);
	assert!(m.value(1));
	assert!(m.value(3));
	assert!(m.value(5));
	assert!(m.value(7));
}

#[test]
fn evaluate_and_or_across_multi_chunk_columns() {
	let id_col = int32_chunked(&[&[1, 2, 3], &[4, 5, 6]]);
	let other_col = int32_chunked(&[&[10, 20, 10], &[20, 10, 20]]);
	let schema = Arc::new(vec![
		("id".to_string(), ValueType::Int32, false),
		("other".to_string(), ValueType::Int32, false),
	]);
	let t = BlockData::new(schema, vec![id_col, other_col]);

	let p = Predicate::And(vec![
		Predicate::Gt(ColRef::from("id"), Value::Int32(2)),
		Predicate::Eq(ColRef::from("other"), Value::Int32(20)),
	]);
	let Selection::Mask(m) = run(&t, &p) else {
		panic!("expected Mask selection");
	};
	assert_eq!(m.len(), 6);
	assert_eq!(m.count_set_bits(), 2);
	assert!(m.value(3));
	assert!(m.value(5));
}

#[test]
fn evaluate_is_none_across_multi_chunk_nullable() {
	let mut a = ColumnBuilder::with_capacity(ValueType::Int32, 3);
	a.push::<i32>(10);
	a.push_none();
	a.push::<i32>(30);
	let a = a.finish("id");
	let mut b = ColumnBuilder::with_capacity(ValueType::Int32, 3);
	b.push::<i32>(40);
	b.push_none();
	b.push::<i32>(60);
	let b = b.finish("id");
	let id_col = chunks(ValueType::Int32, true, &[a, b]);
	let schema = Arc::new(vec![("id".to_string(), ValueType::Int32, true)]);
	let t = BlockData::new(schema, vec![id_col]);

	let Selection::Mask(m) = run(&t, &Predicate::IsNone(ColRef::from("id"))) else {
		panic!("expected Mask selection");
	};
	assert_eq!(m.len(), 6);
	assert_eq!(m.count_set_bits(), 2);
	assert!(m.value(1));
	assert!(m.value(4));
}

#[test]
fn evaluate_in_across_multi_chunk_column() {
	let t = mkblock_chunked(&[&[1, 2], &[3, 4], &[5, 6]]);
	let p = Predicate::In(ColRef::from("id"), vec![Value::Int32(2), Value::Int32(5)]);
	let Selection::Mask(m) = run(&t, &p) else {
		panic!("expected Mask selection");
	};
	assert_eq!(m.len(), 6);
	assert_eq!(m.count_set_bits(), 2);
	assert!(m.value(1));
	assert!(m.value(4));
}
