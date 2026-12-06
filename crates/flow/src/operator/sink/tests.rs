// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::UInt64Array;
use reifydb_codec::row::{shape::RowShapeField, table::EncodedTableRow};
use reifydb_core::{
	interface::catalog::{column::ColumnIndex, id::column::ColumnId},
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_value::value::{
	Value,
	constraint::TypeConstraint,
	container::temporal_array::datetime_array,
	datetime::DateTime,
	system_columns::{SystemColumn, keep_system_columns, with_system_column},
	value_type::ValueType,
};

use super::*;

fn single_field_shape() -> RowShape {
	RowShape::new(RowFamily::Table, vec![RowShapeField::unconstrained("n".to_string(), ValueType::Int32)])
}

fn columns_with_stamps(created_at: i64, updated_at: i64, time: i64) -> RecordBatch {
	let mut builder = ColumnBuilder::with_capacity(ValueType::Int32, 1);
	builder.push_value(Value::Int32(7));
	let columns = batch(vec![builder.finish("n")]).unwrap();
	let stamps = [
		(SystemColumn::RowNumbers, Arc::new(UInt64Array::from(vec![1u64])) as ArrayRef),
		(SystemColumn::CreatedAt, Arc::new(datetime_array([DateTime::from_nanos(created_at)]))),
		(SystemColumn::UpdatedAt, Arc::new(datetime_array([DateTime::from_nanos(updated_at)]))),
		(SystemColumn::Time, Arc::new(datetime_array([DateTime::from_nanos(time)]))),
	];
	stamps.into_iter().fold(columns, |columns, (column, array)| with_system_column(columns, column, array).unwrap())
}

#[test]
fn a_sink_row_carries_the_time_of_the_row_it_was_built_from() {
	let shape = single_field_shape();
	let columns = columns_with_stamps(100, 200, 300);
	let field_columns = shape_field_columns(&columns, &shape);

	let [encoded] = <[_; 1]>::try_from(
		SourceRowEncoder::new(&columns, &shape, &field_columns).unwrap().encode_all().unwrap(),
	)
	.unwrap();
	let encoded = EncodedTableRow::view(&encoded);

	assert_eq!(
		encoded.time(),
		Some(DateTime::from_nanos(300)),
		"#time must come from the source row's own sidecar"
	);
	assert_eq!(encoded.created_at(), DateTime::from_nanos(100));
	assert_eq!(encoded.updated_at(), DateTime::from_nanos(200));
}

#[test]
fn a_sink_row_without_a_time_sidecar_is_written_without_one() {
	let shape = single_field_shape();
	let columns = keep_system_columns(
		&columns_with_stamps(100, 200, 300),
		&[SystemColumn::RowNumbers, SystemColumn::CreatedAt, SystemColumn::UpdatedAt],
	)
	.unwrap();
	let field_columns = shape_field_columns(&columns, &shape);

	let [encoded] = <[_; 1]>::try_from(
		SourceRowEncoder::new(&columns, &shape, &field_columns).unwrap().encode_all().unwrap(),
	)
	.unwrap();
	let encoded = EncodedTableRow::view(&encoded);

	assert_eq!(encoded.time(), None, "the sink row must carry no #time");
	assert_eq!(encoded.created_at(), DateTime::from_nanos(100), "the wall stamps are still required");
	assert_eq!(encoded.updated_at(), DateTime::from_nanos(200));
}

fn target(name: &str, ty: ValueType) -> CatalogColumn {
	CatalogColumn {
		id: ColumnId(1),
		name: name.to_string(),
		constraint: TypeConstraint::unconstrained(ty),
		properties: vec![],
		index: ColumnIndex(0),
		auto_increment: false,
		dictionary_id: None,
	}
}

fn n_with_an_extra_pool_column() -> RecordBatch {
	let mut n = ColumnBuilder::with_capacity(ValueType::Int32, 2);
	n.push_value(Value::Int32(7));
	n.push_value(Value::Int32(8));
	let mut pool = ColumnBuilder::with_capacity(ValueType::Utf8, 2);
	pool.push_value(Value::Utf8("a".to_string()));
	pool.push_value(Value::Utf8("b".to_string()));
	batch(vec![pool.finish("pool"), n.finish("n")]).unwrap()
}

fn names(columns: &RecordBatch) -> Vec<String> {
	user_columns(columns).map(|(field, _)| field.name().clone()).collect()
}

#[test]
fn a_matching_column_is_reused_not_rebuilt() {
	let columns = n_with_an_extra_pool_column();
	let coerced =
		coerce_columns(&columns, &[target("n", ValueType::Int32)], &RuntimeContext::testing(0, 0)).unwrap();

	assert_eq!(names(&coerced), vec!["n".to_string()], "only the target column survives, the extra is dropped");
	let n = coerced.schema_ref().index_of("n").unwrap();
	let source = columns.schema_ref().index_of("n").unwrap();
	assert!(
		Arc::ptr_eq(coerced.column(n), columns.column(source)),
		"a column already of the target type must be reused, not rebuilt"
	);
	assert_eq!(coerced.num_rows(), 2);
}

#[test]
fn a_column_of_another_type_is_still_cast_to_the_target() {
	let columns = n_with_an_extra_pool_column();
	let coerced =
		coerce_columns(&columns, &[target("n", ValueType::Int64)], &RuntimeContext::testing(0, 0)).unwrap();

	let n = coerced.schema_ref().index_of("n").unwrap();
	let view = ColumnView::try_from((coerced.column(n), coerced.schema_ref().field(n))).unwrap();
	assert_eq!(view.get_type(), ValueType::Int64, "the source must be cast to the target type");
	assert_eq!(view.get_value(0), Value::Int64(7));
	assert_eq!(view.get_value(1), Value::Int64(8));
}
