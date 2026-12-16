// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{shape::RowShapeField, table::EncodedTableRow};
use reifydb_core::interface::catalog::{column::ColumnIndex, id::column::ColumnId};
use reifydb_testing_flow::rows::{layout_of, rows_of};
use reifydb_value::value::{
	Value,
	constraint::TypeConstraint,
	datetime::DateTime,
	system_columns::SystemColumn,
	value_type::{ValueType, type_spec::TypeSpec},
};

use super::*;

fn single_field_shape() -> RowShape {
	RowShape::new(RowFamily::Table, vec![RowShapeField::of("n".to_string(), ValueType::Int32)])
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
	let sink = sink_rows(&mut None, "ns::v", layout, rows, &columns, &RuntimeContext::testing(0, 0)).unwrap();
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
		constraint: TypeConstraint::of(ty),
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
	let coerced = sink_rows(
		&mut None,
		"ns::v",
		&layout,
		&rows,
		&[target("n", ValueType::Int64)],
		&RuntimeContext::testing(0, 0),
	)
	.unwrap();

	let n: Vec<Value> = coerced.values.iter().map(|values| values[0].clone()).collect();
	assert!(
		n.iter().all(|value| value.get_type() == ValueType::Int64),
		"the source must be cast to the target type"
	);
	assert_eq!(n[0], Value::Int64(7));
	assert_eq!(n[1], Value::Int64(8));
}

fn optional_target(name: &str, ty: ValueType) -> CatalogColumn {
	CatalogColumn {
		constraint: TypeConstraint::optional_of(ty.clone()),
		..target(name, ty)
	}
}

fn one_value_rows(declared: TypeSpec, value: Value) -> (RowLayout, Vec<Row>) {
	(layout_of(&[("v", declared)]), vec![Row::new(SmallVec::new(), vec![value].into())])
}

#[test]
fn a_typed_none_into_an_any_column_keeps_its_inner_type() {
	// An Any view column has no narrower type to give, so the none must keep its own inner type.
	let (layout, rows) = one_value_rows(TypeSpec::optional(ValueType::Any), Value::none_of(ValueType::Int32));
	let coerced = sink_rows(
		&mut None,
		"ns::v",
		&layout,
		&rows,
		&[optional_target("v", ValueType::Any)],
		&RuntimeContext::testing(0, 0),
	)
	.unwrap();
	assert_eq!(coerced.values[0][0], Value::none_of(ValueType::Int32));
}

#[test]
fn a_none_of_an_uncastable_type_into_a_view_column_is_refused() {
	// A view must refuse a none of blob in a date column, exactly like an INSERT into a table does.
	let (layout, rows) = one_value_rows(TypeSpec::optional(ValueType::Blob), Value::none_of(ValueType::Blob));
	let err = sink_rows(
		&mut None,
		"ns::v",
		&layout,
		&rows,
		&[optional_target("v", ValueType::Date)],
		&RuntimeContext::testing(0, 0),
	)
	.err()
	.expect("a none of blob must not land in a date column");
	assert_eq!(err.0.code, "CAST_001", "{err:?}");
}

#[test]
fn a_plain_none_into_a_typed_view_column_takes_its_type() {
	// A plain none written to a typed column must become a none of that type.
	let (layout, rows) = one_value_rows(TypeSpec::optional(ValueType::Any), Value::none());
	let coerced = sink_rows(
		&mut None,
		"ns::v",
		&layout,
		&rows,
		&[optional_target("v", ValueType::Int32)],
		&RuntimeContext::testing(0, 0),
	)
	.unwrap();
	assert_eq!(coerced.values[0][0], Value::none_of(ValueType::Int32));
}

#[test]
fn a_none_of_the_column_type_into_a_non_optional_view_column_is_refused() {
	// A typed none of the exact column type must not slip past the type match into a non-optional column.
	let (layout, rows) = one_value_rows(TypeSpec::optional(ValueType::Int32), Value::none_of(ValueType::Int32));
	let err = sink_rows(
		&mut None,
		"ns::v",
		&layout,
		&rows,
		&[target("v", ValueType::Int32)],
		&RuntimeContext::testing(0, 0),
	)
	.err()
	.expect("a none must not land in a non-optional view column");
	assert_eq!(err.0.code, "CONSTRAINT_007", "{err:?}");
}

#[test]
fn a_plain_none_into_a_non_optional_view_column_is_refused() {
	// A view must refuse a none in a non-optional column, exactly like an INSERT into a table does.
	let (layout, rows) = one_value_rows(TypeSpec::optional(ValueType::Any), Value::none());
	let err = sink_rows(
		&mut None,
		"ns::v",
		&layout,
		&rows,
		&[target("v", ValueType::Utf8)],
		&RuntimeContext::testing(0, 0),
	)
	.err()
	.expect("a none must not land in a non-optional view column");
	assert_eq!(err.0.code, "CONSTRAINT_007", "{err:?}");
}

#[test]
fn a_non_optional_view_column_the_query_does_not_produce_is_refused() {
	// A declared column missing from the query output would otherwise be filled with a none it cannot hold.
	let (layout, rows) = n_rows_with_an_extra_pool_column();
	let err = sink_rows(
		&mut None,
		"ns::v",
		&layout,
		&rows,
		&[target("score", ValueType::Int32)],
		&RuntimeContext::testing(0, 0),
	)
	.err()
	.expect("a missing non-optional view column must not be filled with none");
	assert_eq!(err.0.code, "CONSTRAINT_007", "{err:?}");
}

#[test]
fn a_none_refused_by_a_view_names_the_view_and_column() {
	// A refused none must say which view and column it hit, otherwise a flow with many views cannot be debugged.
	let (layout, rows) = n_rows_with_an_extra_pool_column();
	let err = sink_rows(
		&mut None,
		"ns::scores",
		&layout,
		&rows,
		&[target("score", ValueType::Int32)],
		&RuntimeContext::testing(0, 0),
	)
	.err()
	.expect("a missing non-optional view column must not be filled with none");
	assert_eq!(err.0.code, "CONSTRAINT_007", "{err:?}");
	assert!(err.0.message.contains("ns::scores.score"), "{}", err.0.message);
}

#[test]
fn an_optional_view_column_the_query_does_not_produce_is_filled_with_a_typed_none() {
	// The refusal must hit only non-optional columns; an optional one still takes a none of its type.
	let (layout, rows) = n_rows_with_an_extra_pool_column();
	let coerced = sink_rows(
		&mut None,
		"ns::v",
		&layout,
		&rows,
		&[optional_target("score", ValueType::Int32)],
		&RuntimeContext::testing(0, 0),
	)
	.unwrap();
	assert_eq!(coerced.values[0][0], Value::none_of(ValueType::Int32));
}
