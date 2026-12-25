// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ptr;

use reifydb_codec::row::{
	bytes::EncodedBytes,
	layout::LayoutColumn,
	shape::{RowFamily, RowShape, RowShapeField, id::RowShapeId, registered::RegisteredRowShape},
	table::EncodedTableRow,
	view::{RowBase, RowHeader},
};
use reifydb_model::interface::catalog::{column::ColumnIndex, id::column::ColumnId};
use reifydb_testing::flow::rows::{layout_of, rows_of};
use reifydb_value::value::{
	Value,
	constraint::TypeConstraint,
	datetime::DateTime,
	dictionary::{DictionaryEntryId, DictionaryId},
	system_columns::SystemColumn,
	value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
};
use smallvec::smallvec;

use super::{encode::encode_rows, *};

fn single_field_shape() -> RowShape {
	RowShape::new(RowFamily::Table, vec![RowShapeField::of("n".to_string(), ValueType::Int32)])
}

fn rows_with_stamps(stamps: &[SystemColumn], time: i64) -> (RowLayout, Vec<Row>) {
	let mut columns = vec![("n", TypeSpec::bare(ValueType::Int32))];
	columns.extend(stamps.iter().map(|stamp| (stamp.name(), TypeSpec::bare(stamp.ty()))));
	let layout = layout_of(&columns);
	let values = [
		(SystemColumn::RowNumbers, Value::Uint64(1)),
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

fn encoded(shape: &RowShape, layout: &RowLayout, rows: &[Row]) -> Result<Vec<EncodedBytes>, ValueError> {
	let columns = [target("n", ValueType::Int32)];
	let sink = sink_rows(&mut None, "ns::v", layout, rows, &columns, &RuntimeContext::testing(0, 0)).unwrap();
	encode_rows(&RegisteredRowShape::new(shape.clone(), RowShapeId(1)), &columns, &sink)
}

#[test]
fn a_sink_row_carries_the_time_of_the_row_it_was_built_from() {
	let shape = single_field_shape();
	let (layout, rows) = rows_with_stamps(&[SystemColumn::RowNumbers, SystemColumn::Time], 300);

	let [encoded] = <[_; 1]>::try_from(encoded(&shape, &layout, &rows).unwrap()).unwrap();
	let encoded = EncodedTableRow::view(&encoded);

	assert_eq!(
		encoded.time(),
		Some(DateTime::from_nanos(300)),
		"#time must come from the source row's own sidecar"
	);
}

#[test]
fn a_sink_row_without_a_time_sidecar_is_refused() {
	// A stored row must always carry #time, so the sink must fail loud rather than write a timeless row.
	let shape = single_field_shape();
	let (layout, rows) = rows_with_stamps(&[SystemColumn::RowNumbers], 300);

	let err = encoded(&shape, &layout, &rows).err().expect("a row without #time must not be written");

	assert_eq!(err.0.code, "FLOW_036", "{err:?}");
	assert!(err.0.message.contains("'time'"), "{}", err.0.message);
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

	let n: Vec<Value> = (0..coerced.len()).map(|row| coerced.value(row, 0).into_owned()).collect();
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
	assert_eq!(*coerced.value(0, 0), Value::none_of(ValueType::Int32));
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
	assert_eq!(*coerced.value(0, 0), Value::none_of(ValueType::Int32));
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
	assert_eq!(*coerced.value(0, 0), Value::none_of(ValueType::Int32));
}

fn is_borrowed_from(rows: &SinkRows<'_>, row: usize, column: usize, input: &Row, index: usize) -> bool {
	matches!(rows.value(row, column), Cow::Borrowed(value) if ptr::eq(value, &input.overlay()[index]))
}

fn pool_and_n<'r>(layout: &RowLayout, rows: &'r [Row], n: ValueType) -> SinkRows<'r> {
	let columns = [target("pool", ValueType::Utf8), target("n", n)];
	sink_rows(&mut None, "ns::v", layout, rows, &columns, &RuntimeContext::testing(0, 0)).unwrap()
}

#[test]
fn values_that_already_fit_are_read_from_the_input_row() {
	// Every view row passes here, so a copy per value is paid for each row of each view.
	let (layout, input) = n_rows_with_an_extra_pool_column();
	let rows = pool_and_n(&layout, &input, ValueType::Int32);

	for row in 0..2 {
		assert!(is_borrowed_from(&rows, row, 0, &input[row], 0));
		assert!(is_borrowed_from(&rows, row, 1, &input[row], 1));
	}
}

#[test]
fn a_cast_column_leaves_its_neighbour_untouched() {
	// One cast must never make the sink copy the columns that already fit.
	let (layout, input) = n_rows_with_an_extra_pool_column();
	let rows = pool_and_n(&layout, &input, ValueType::Int64);

	assert_eq!(*rows.value(1, 1), Value::Int64(8));
	assert!(is_borrowed_from(&rows, 1, 0, &input[1], 0));
}

#[test]
fn replacing_a_column_keeps_the_rows_it_came_from() {
	// The sort key needs the text after the ids are set, so the first rows must stay as they were.
	let (layout, input) = n_rows_with_an_extra_pool_column();
	let text = pool_and_n(&layout, &input, ValueType::Int32);
	let ids = text.replaced(vec![(0, vec![Value::Uint8(1), Value::Uint8(2)])]);

	assert_eq!(*text.value(1, 0), Value::Utf8("b".to_string()));
	assert_eq!(*ids.value(1, 0), Value::Uint8(2));
	assert_eq!(*ids.value(1, 1), Value::Int32(8));
}

#[test]
fn picked_rows_keep_their_own_replaced_values() {
	// Input and replaced columns must be picked alike, otherwise a row gets the value of another row.
	let (layout, input) = n_rows_with_an_extra_pool_column();
	let rows = pool_and_n(&layout, &input, ValueType::Int64);
	let picked = rows.retain(&[1]);

	assert_eq!(picked.len(), 1);
	assert_eq!(*picked.value(0, 0), Value::Utf8("b".to_string()));
	assert_eq!(*picked.value(0, 1), Value::Int64(8));
}

#[test]
fn a_new_row_number_replaces_the_one_of_the_input() {
	// A ring buffer stores rows under its own numbers, so a reader must never get the number of the source.
	let (layout, input) = rows_with_stamps(&[SystemColumn::RowNumbers, SystemColumn::Time], 300);
	let columns = [target("n", ValueType::Int32)];
	let mut rows =
		sink_rows(&mut None, "ns::v", &layout, &input, &columns, &RuntimeContext::testing(0, 0)).unwrap();
	assert_eq!(rows.row_numbers().unwrap(), vec![RowNumber(1)]);

	rows.set_row_numbers(&[RowNumber(9)]);

	assert_eq!(rows.row_numbers().unwrap(), vec![RowNumber(9)]);
	assert_eq!(rows.datetime(0, SystemColumn::Time), Some(DateTime::from_nanos(300)));
}

#[test]
fn an_added_column_is_stored_next_to_the_input_columns() {
	// A queue view adds its own column, which must line up with the rows it was built for.
	let (layout, input) = n_rows_with_an_extra_pool_column();
	let mut rows = pool_and_n(&layout, &input, ValueType::Int32);
	rows.push_column(vec![Value::Utf8("insert".to_string()), Value::Utf8("remove".to_string())]);

	assert_eq!(*rows.value(1, 2), Value::Utf8("remove".to_string()));
	assert_eq!(*rows.value(1, 1), Value::Int32(8));
}

#[test]
fn a_row_read_from_storage_is_stored_like_one_from_memory() {
	// Both must give the same bytes, otherwise a view depends on where its source rows live.
	let shape = single_field_shape();
	let (layout, input) = rows_with_stamps(&[SystemColumn::RowNumbers, SystemColumn::Time], 300);
	let from_memory = encoded(&shape, &layout, &input).unwrap();
	let base = RowBase::new(from_memory[0].clone(), shape.clone(), RowNumber(1));
	let stored = [Row::new(smallvec![base], SmallVec::new())];
	let stored_layout = RowLayout::new(vec![
		LayoutColumn {
			name: "n".to_string(),
			field_type: FieldType::from(ValueType::Int32),
			slot: RowSlot::Base {
				base: 0,
				index: 0,
			},
		},
		LayoutColumn {
			name: SystemColumn::Time.name().to_string(),
			field_type: FieldType::from(ValueType::DateTime),
			slot: RowSlot::Header {
				base: 0,
				value: RowHeader::Time,
			},
		},
	]);

	assert_eq!(encoded(&shape, &stored_layout, &stored).unwrap(), from_memory);
}

fn unfit(columns: &[CatalogColumn], rows: Vec<Vec<Value>>) -> Vec<usize> {
	let declared: Vec<(&str, TypeSpec)> =
		columns.iter().map(|column| (column.name.as_str(), TypeSpec::optional(ValueType::Any))).collect();
	let rows: Vec<Row> = rows.into_iter().map(|values| Row::new(SmallVec::new(), values.into())).collect();
	SinkPlan::new(layout_of(&declared), columns).unfit(columns, &rows)
}

#[test]
fn a_column_whose_values_all_fit_needs_no_change() {
	// A column named here is copied for every row, although its values could be read in place.
	let columns = [
		target("n", ValueType::Int32),
		optional_target("price", ValueType::Float64),
		CatalogColumn {
			dictionary_id: Some(DictionaryId(1)),
			..target("sym", ValueType::Utf8)
		},
	];
	let id = Value::dictionary_id(DictionaryEntryId::U16(3), TypeSpec::bare(ValueType::Utf8));

	let found = unfit(
		&columns,
		vec![
			vec![Value::Int32(1), Value::none_of(ValueType::Float64), id],
			vec![Value::Int32(2), Value::float64(2.0), Value::Utf8("a".to_string())],
		],
	);

	assert_eq!(found, Vec::<usize>::new());
}

#[test]
fn one_value_that_does_not_fit_names_its_column() {
	// A missed value would be stored under the type of the column and read back as something else.
	let columns = [target("fits", ValueType::Int32), target("n", ValueType::Int64), target("m", ValueType::Int64)];

	let found = unfit(
		&columns,
		vec![
			vec![Value::Int32(1), Value::Int64(1), Value::Int32(1)],
			vec![Value::Int32(2), Value::Int32(2), Value::Int64(2)],
		],
	);

	assert_eq!(found, vec![1, 2]);
}

#[test]
fn a_none_that_must_be_refused_or_retyped_names_its_column() {
	// A none let through here never reaches the check that refuses it or gives it the column type.
	let columns = [
		target("strict", ValueType::Int32),
		optional_target("retyped", ValueType::Int32),
		optional_target("fits", ValueType::Int32),
	];

	let found = unfit(
		&columns,
		vec![vec![Value::none_of(ValueType::Int32), Value::none(), Value::none_of(ValueType::Int32)]],
	);

	assert_eq!(found, vec![0, 1]);
}

#[test]
fn a_column_missing_from_the_input_is_named() {
	// Without it the column has no values and every row of the view reads out of bounds.
	let columns = [target("n", ValueType::Int32), optional_target("score", ValueType::Int32)];
	let (layout, rows) = n_rows_with_an_extra_pool_column();

	assert_eq!(SinkPlan::new(layout, &columns).unfit(&columns, &rows), vec![1]);
}

#[test]
fn the_first_bad_row_is_reported_whatever_its_column() {
	// Checking column by column must never report a later row, otherwise the error names the wrong column.
	let columns = [target("late", ValueType::Int32), target("early", ValueType::Int32)];
	let spec = TypeSpec::optional(ValueType::Int32);
	let layout = layout_of(&[("late", spec.clone()), ("early", spec)]);
	let none = Value::none_of(ValueType::Int32);
	let rows = [vec![Value::Int32(1), none.clone()], vec![none, Value::Int32(2)]]
		.map(|values| Row::new(SmallVec::new(), values.into()));

	let err = sink_rows(&mut None, "ns::v", &layout, &rows, &columns, &RuntimeContext::testing(0, 0))
		.err()
		.expect("a none must not land in a non-optional view column");

	assert!(err.0.message.contains("ns::v.early"), "{}", err.0.message);
}
