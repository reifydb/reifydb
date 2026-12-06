// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	column::{Column, ColumnIndex},
	id::column::ColumnId,
};
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

use super::*;
use crate::render::layout::EnumVariant;

fn rows() -> ObjectRows {
	ObjectRows {
		columns: vec!["id".to_string(), "name".to_string()],
		rows: vec![
			vec![Value::Int32(1), Value::Utf8("Alice".to_string())],
			vec![Value::Int32(2), Value::Utf8("Bob".to_string())],
		],
	}
}

fn plain(names: &[&str]) -> Vec<Column> {
	names.iter()
		.enumerate()
		.map(|(i, n)| Column {
			id: ColumnId(i as u64),
			name: n.to_string(),
			constraint: TypeConstraint::unconstrained(ValueType::Utf8),
			properties: vec![],
			index: ColumnIndex(i as u8),
			auto_increment: false,
			dictionary_id: None,
		})
		.collect()
}

fn layout(columns: &[Column]) -> Vec<LayoutColumn<'_>> {
	columns.iter().map(LayoutColumn::Plain).collect()
}

#[test]
fn renders_batched_record_inserts() {
	let cols = plain(&["id", "name"]);
	let out = render_inserts("test::users", &rows(), 500, &layout(&cols)).unwrap();
	assert_eq!(out, "INSERT test::users [\n  { id: 1, name: 'Alice' },\n  { id: 2, name: 'Bob' }\n];\n");
}

#[test]
fn splits_into_batches() {
	let cols = plain(&["id", "name"]);
	let out = render_inserts("test::users", &rows(), 1, &layout(&cols)).unwrap();
	let inserts = out.matches("INSERT test::users").count();
	assert_eq!(inserts, 2);
}

#[test]
fn empty_rows_produce_nothing() {
	let empty = ObjectRows {
		columns: vec!["id".to_string()],
		rows: vec![],
	};
	let cols = plain(&["id"]);
	assert_eq!(render_inserts("test::users", &empty, 500, &layout(&cols)).unwrap(), "");
}

#[test]
fn unrepresentable_value_fails_loud_with_location() {
	let bad = ObjectRows {
		columns: vec!["note".to_string()],
		rows: vec![vec![Value::Utf8("both ' and \"".to_string())]],
	};
	let cols = plain(&["note"]);
	assert_eq!(
		render_inserts("test::notes", &bad, 500, &layout(&cols)),
		Err(ExportError::UnrepresentableText {
			object: "test::notes".to_string(),
			column: "note".to_string()
		})
	);
}

#[test]
fn reconstructs_unit_enum_value_from_tag() {
	let id_cols = plain(&["id"]);
	let enum_col = EnumColumn {
		logical_name: "state".to_string(),
		sumtype_id: 9,
		tag_column: "state_tag".to_string(),
		variants: vec![
			EnumVariant {
				tag: 0,
				name: "active".to_string(),
				fields: vec![],
			},
			EnumVariant {
				tag: 1,
				name: "inactive".to_string(),
				fields: vec![],
			},
		],
	};
	let layout = vec![LayoutColumn::Plain(&id_cols[0]), LayoutColumn::Enum(enum_col)];
	let rows = ObjectRows {
		columns: vec!["id".to_string(), "state_tag".to_string()],
		rows: vec![vec![Value::Int32(1), Value::Uint1(0)], vec![Value::Int32(2), Value::Uint1(1)]],
	};
	let out = render_inserts("shop::items", &rows, 500, &layout).unwrap();
	assert_eq!(out, "INSERT shop::items [\n  { id: 1, state: 'active' },\n  { id: 2, state: 'inactive' }\n];\n");
}

#[test]
fn reconstructs_structured_enum_value_from_tag_and_fields() {
	let id_cols = plain(&["id"]);
	let enum_col = EnumColumn {
		logical_name: "shape".to_string(),
		sumtype_id: 9,
		tag_column: "shape_tag".to_string(),
		variants: vec![
			EnumVariant {
				tag: 0,
				name: "circle".to_string(),
				fields: vec![("radius".to_string(), "shape_circle_radius".to_string())],
			},
			EnumVariant {
				tag: 1,
				name: "rectangle".to_string(),
				fields: vec![
					("width".to_string(), "shape_rectangle_width".to_string()),
					("height".to_string(), "shape_rectangle_height".to_string()),
				],
			},
		],
	};
	let layout = vec![LayoutColumn::Plain(&id_cols[0]), LayoutColumn::Enum(enum_col)];
	let rows = ObjectRows {
		columns: vec![
			"id".to_string(),
			"shape_tag".to_string(),
			"shape_circle_radius".to_string(),
			"shape_rectangle_width".to_string(),
			"shape_rectangle_height".to_string(),
		],
		rows: vec![
			vec![Value::Int32(1), Value::Uint1(0), Value::float64(5.0), Value::none(), Value::none()],
			vec![Value::Int32(2), Value::Uint1(1), Value::none(), Value::float64(3.0), Value::float64(4.0)],
		],
	};
	let out = render_inserts("shop::shapes", &rows, 500, &layout).unwrap();
	assert_eq!(
		out,
		"INSERT shop::shapes [\n  { id: 1, shape: 'circle', shape_circle_radius: 5 },\n  { id: 2, shape: 'rectangle', shape_rectangle_width: 3, shape_rectangle_height: 4 }\n];\n"
	);
}
