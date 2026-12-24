// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::{ChangeVersion, CommitVersion};
use reifydb_value::value::row_number::RowNumber;

use super::{helpers::*, *};

#[test]
fn test_row_builder() {
	let row = TestRowBuilder::new(42, DateTime::default())
		.add_value(Value::Int64(10i64))
		.add_value(Value::Utf8("test".into()))
		.build();

	assert_eq!(row.number, RowNumber(42));
	assert_eq!(row.shape.field_count(), 2);
}

#[test]
fn test_flow_change_builder() {
	let change = TestChangeBuilder::new()
		.with_version(CommitVersion(5))
		.insert_row(1, vec![Value::Int64(42i64)])
		.update_row(2, vec![Value::Int64(10i64)], vec![Value::Int64(20i64)])
		.remove_row(3, vec![Value::Int64(30i64)])
		.build();

	assert_eq!(change.version, ChangeVersion::from(CommitVersion(5)));
	assert_eq!(change.diffs.len(), 3);
}

#[test]
fn test_helpers() {
	let row = int_row(1, 42, DateTime::default());
	assert_eq!(row.number, RowNumber(1));

	let change = insert_change(row.clone());
	assert_eq!(change.diffs.len(), 1);
}
