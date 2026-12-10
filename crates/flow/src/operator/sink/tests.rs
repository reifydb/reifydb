// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{shape::RowShapeField, table::EncodedTableRow};
use reifydb_core::interface::catalog::{column::ColumnIndex, id::column::ColumnId};
use reifydb_testing_flow::rows::{layout_of, rows_of};
use reifydb_value::value::{
	Value, constraint::TypeConstraint, datetime::DateTime, system_columns::SystemColumn, value_type::{ValueType, type_spec::TypeSpec},
};

use super::*;

fn single_field_shape() -> RowShape {
	RowShape::new(RowFamily::Table, vec![RowShapeField::unconstrained("n".to_string(), ValueType::Int32)])
}

fn rows_with_stamps(stamps: &[SystemColumn], created_at: i64, updated_at: i64, time: i64) -> (RowLayout, Vec<Row>) {
	let mut columns = vec![("n", TypeSpec::bare(ValueType::Int32))];
	columns.extend(stamps.iter().map(|stamp| (stamp.name(), TypeSpec::bare(stamp.ty()))));
	let layout = layout_of(&columns);
	let values = [
		(SystemColumn::RowNumbers, Value::Uint64(1)),
		(SystemColumn::CreatedAt, Value::DateTime(DateTime::from_nanos(created_at))),
		(SystemColumn::UpdatedAt, Value::DateTime(DateTime::from_nanos(updated_at))),
		(SystemColumn::Time, Value::DateTime(DateTime::from_nanos(time))),
	];
	let mut row = vec![("n", Value::Int32(7))];
	row.extend(values
		.into_iter()
		.filter(|(stamp, _)| stamps.contains(stamp))
		.map(|(stamp, value)| (stamp.name(), value)));
	let rows = rows_of(&layout, vec![row]);
	(layout, rows)
}

fn encoded(shape: &RowShape, layout: &RowLayout, rows: &[Row]) -> Vec<EncodedBytes> {
	let columns = [target("n", ValueType::Int32)];
	let sink = sink_rows(layout, rows, &columns, &RuntimeContext::testing(0, 0)).unwrap();
	encode_rows(shape, &columns, &sink.values, &sink, None).unwrap()
}

#[test]
fn a_sink_row_carries_the_time_of_the_row_it_was_built_from() {
	let shape = single_field_shape();
	let (layout, rows) = rows_with_stamps(
		&[SystemColumn::RowNumbers, SystemColumn::CreatedAt, SystemColumn::UpdatedAt, SystemColumn::Time],
		100,
		200,
		300,
	);

	let [encoded] = <[_; 1]>::try_from(encoded(&shape, &layout, &rows)).unwrap();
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
	let (layout, rows) = rows_with_stamps(
		&[SystemColumn::RowNumbers, SystemColumn::CreatedAt, SystemColumn::UpdatedAt],
		100,
		200,
		300,
	);

	let [encoded] = <[_; 1]>::try_from(encoded(&shape, &layout, &rows)).unwrap();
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

fn n_rows_with_an_extra_pool_column() -> (RowLayout, Vec<Row>) {
	let layout = layout_of(&[("pool", TypeSpec::bare(ValueType::Utf8)), ("n", TypeSpec::bare(ValueType::Int32))]);
	let rows = rows_of(
		&layout,
		vec![
			vec![("pool", Value::Utf8("a".to_string())), ("n", Value::Int32(7))],
			vec![("pool", Value::Utf8("b".to_string())), ("n", Value::Int32(8))],
		],
	);
	(layout, rows)
}

#[test]
fn a_column_of_another_type_is_still_cast_to_the_target() {
	let (layout, rows) = n_rows_with_an_extra_pool_column();
	let coerced =
		sink_rows(&layout, &rows, &[target("n", ValueType::Int64)], &RuntimeContext::testing(0, 0)).unwrap();

	let n: Vec<Value> = coerced.values.iter().map(|values| values[0].clone()).collect();
	assert!(
		n.iter().all(|value| value.get_type() == ValueType::Int64),
		"the source must be cast to the target type"
	);
	assert_eq!(n[0], Value::Int64(7));
	assert_eq!(n[1], Value::Int64(8));
}
