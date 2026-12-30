// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_rql_evaluate::tree::row::overlay_row;
use reifydb_value::value::{
	Value,
	value_type::{ValueType, field::FieldType},
};

use super::split_against;

fn optional(value_type: ValueType) -> FieldType {
	FieldType {
		optional: true,
		..FieldType::from(value_type)
	}
}

#[test]
fn a_plain_none_from_an_untyped_column_reads_as_a_none_of_the_declared_type() {
	// The declared column is optional Utf8, so a plain none passed through stays a different value from
	// none_of(Utf8).
	let id = ("id".to_string(), FieldType::from(ValueType::Int32));
	let declared = RowLayout::overlay([id.clone(), ("note".to_string(), optional(ValueType::Utf8))]).unwrap();
	let found = RowLayout::overlay([id, ("note".to_string(), FieldType::optional_any())]).unwrap();
	let rows = vec![overlay_row([Value::Int32(1), Value::none()])];

	let split = split_against(&declared, &found, rows, "virtual table t").unwrap();

	let values: Vec<Value> = split.iter().flat_map(|row| declared.values(row)).collect();
	assert_eq!(values, vec![Value::Int32(1), Value::none_of(ValueType::Utf8)]);
}
