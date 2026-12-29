// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	result_set::{ResultSet, rows::Rows},
	row::layout::rows_layout,
};
use reifydb_testing_core::rows::{layout_of, rows_of};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use super::*;

fn result_set_with_op(op: ChangeOp, id: i32) -> ResultSet {
	int32_result_set("id", id).with_op(op)
}

#[test]
fn derives_op_per_result_set_and_keeps_every_user_column() {
	// A batch subscription entry can concatenate result sets of different ops. Each result set must keep its
	// own kind rather than all inheriting the first result set's op, and the op must no longer
	// occupy a column - a user table with a column named `_op` used to collide with it.
	let changes = result_sets_to_changes(vec![
		result_set_with_op(ChangeOp::Insert, 10),
		result_set_with_op(ChangeOp::Update, 11),
		result_set_with_op(ChangeOp::Remove, 12),
	]);

	assert_eq!(changes.len(), 3);
	assert_eq!(changes[0].kind, ChangeKind::Insert);
	assert_eq!(changes[1].kind, ChangeKind::Update);
	assert_eq!(changes[2].kind, ChangeKind::Remove);

	for (change, expected_id) in changes.iter().zip([10, 11, 12]) {
		assert_eq!(
			change.result_set.layout.columns().len(),
			1,
			"the op must ride the result set, so it must not add a column"
		);
		let id = result_set_column(&change.result_set, "id")
			.expect("the id column reads")
			.expect("id column preserved");
		assert_eq!(id[0].clone(), Value::Int32(expected_id));
	}
}

#[test]
fn result_set_without_op_defaults_to_insert() {
	// A result set from outside a subscription carries no op; without a default it could not be read.
	let changes = result_sets_to_changes(vec![int32_result_set("id", 1)]);
	assert_eq!(changes[0].kind, ChangeKind::Insert);
}

fn int32_result_set(name: &str, value: i32) -> ResultSet {
	let layout = layout_of(&[(name, TypeSpec::bare(ValueType::Int32))]);
	let rows = rows_of(&layout, vec![vec![(name, Value::Int32(value))]]);
	ResultSet {
		layout: Arc::new(layout),
		rows: Rows::new(rows),
		op: None,
	}
}

fn result_set_column(result_set: &ResultSet, name: &str) -> Result<Option<Vec<Value>>, ValueError> {
	let layout = rows_layout(&result_set.layout, &result_set.rows)?;
	let Some(column) = layout.columns().iter().find(|column| column.name == name) else {
		return Ok(None);
	};
	Ok(Some(result_set.rows.iter().map(|row| row.value(column.slot)).collect()))
}
