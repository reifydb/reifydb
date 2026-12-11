// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::vtable::Batch;
use reifydb_core::interface::catalog::{
	column::{Column, ColumnIndex},
	id::{column::ColumnId, object::NamespaceId},
	vtable::{VTable, VTableId},
};
use reifydb_value::value::{Value, constraint::TypeConstraint, value_type::ValueType};

fn optional_utf8_vtable() -> VTable {
	VTable {
		id: VTableId(1),
		namespace: NamespaceId(1),
		name: "policies".to_string(),
		columns: vec![Column {
			id: ColumnId(0),
			name: "name".to_string(),
			constraint: TypeConstraint::unconstrained(ValueType::Utf8).optional_if(true),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: false,
			dictionary_id: None,
		}],
	}
}

#[test]
fn a_plain_none_in_a_utf8_vtable_column_reads_as_a_none_of_utf8() {
	// A plain none left in a typed column is a different value from none_of(Utf8) and breaks equality on the
	// column.
	let vtable = optional_utf8_vtable();
	let batch = Batch::new(&vtable, &["name"], vec![vec![Value::none()], vec![Value::utf8("p")]]).unwrap();

	let values: Vec<Value> = batch.rows.iter().flat_map(|row| batch.layout.values(row)).collect();
	assert_eq!(values, vec![Value::none_of(ValueType::Utf8), Value::utf8("p")]);
}
