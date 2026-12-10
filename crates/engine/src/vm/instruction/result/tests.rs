// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::view::{RowOverlayIndex, RowSlot};
use reifydb_value::value::{Value, value_type::ValueType};

use super::*;

fn value_type(variable: &Variable, column: usize) -> (ValueType, bool) {
	let (layout, _) = variable.as_rows().unwrap();
	let field_type = &layout.columns()[column].field_type;
	(field_type.value_type.clone(), field_type.optional)
}

#[test]
fn a_summary_row_keeps_column_names_order_and_values() {
	// Names or values out of order, or a row that is not stored, would change a statement's result.
	let variable =
		result_rows(&["namespace", "created"], vec![vec![Value::Utf8("app".to_string()), Value::Bool(true)]])
			.unwrap();
	let (layout, rows) = variable.as_rows().unwrap();
	let names: Vec<&str> = layout.columns().iter().map(|column| column.name.as_str()).collect();
	assert_eq!(names, ["namespace", "created"]);
	assert_eq!(layout.columns()[1].slot, overlay_slot(1));
	assert_eq!(rows.len(), 1);
	assert_eq!(layout.values(&rows[0]).to_vec(), [Value::Utf8("app".to_string()), Value::Bool(true)]);
	assert_eq!(value_type(&variable, 0), (ValueType::Utf8, false));
	assert_eq!(value_type(&variable, 1), (ValueType::Bool, false));
}

#[test]
fn a_column_with_a_none_in_any_row_is_optional() {
	// Typing a column from its first row only would drop the option a later none needs.
	let variable =
		result_rows(&["count"], vec![vec![Value::Uint8(1)], vec![Value::none_of(ValueType::Uint8)]]).unwrap();
	assert_eq!(value_type(&variable, 0), (ValueType::Uint8, true));
	assert_eq!(variable.as_rows().unwrap().1.len(), 2);
}

#[test]
fn a_column_of_only_typed_nones_keeps_the_none_type() {
	// An all-none column typed as untyped would lose the type the handler gave its none.
	let variable = result_rows(&["owner"], vec![vec![Value::none_of(ValueType::Utf8)]]).unwrap();
	assert_eq!(value_type(&variable, 0), (ValueType::Utf8, true));
	let untyped = result_rows(&["owner"], vec![vec![Value::none()]]).unwrap();
	assert_eq!(value_type(&untyped, 0), (ValueType::Any, true));
}

#[test]
fn a_row_with_the_wrong_number_of_values_is_an_error() {
	// A short row read by slot would answer a value of another column, or panic.
	assert!(result_rows(&["a", "b"], vec![vec![Value::Bool(true)]]).is_err());
}

fn overlay_slot(index: usize) -> RowSlot {
	RowSlot::Overlay(RowOverlayIndex::try_from(index).unwrap())
}

#[test]
fn a_plain_none_in_a_typed_result_column_becomes_a_none_of_that_type() {
	// A plain none next to a Utf8 value is a different value from none_of(Utf8) and breaks equality on the column.
	let variable =
		result_rows(&["owner"], vec![vec![Value::Utf8("app".to_string())], vec![Value::none()]]).unwrap();
	let (layout, rows) = variable.as_rows().unwrap();
	let values: Vec<Value> = rows.iter().flat_map(|row| layout.values(row)).collect();
	assert_eq!(values, vec![Value::Utf8("app".to_string()), Value::none_of(ValueType::Utf8)]);
	assert_eq!(value_type(&variable, 0), (ValueType::Utf8, true));
}
