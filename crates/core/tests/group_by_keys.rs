// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::value::{
	batch::{from_rows, group::group_by},
	column::view::group_by::{GroupId, GroupKeyDict},
};
use reifydb_value::value::{Value, decimal::Decimal};

fn groups(names: &[&str], rows: &[Vec<Value>]) -> Vec<(GroupId, Vec<usize>)> {
	let batch = from_rows(names, rows).unwrap();
	group_by(&batch, names, &mut GroupKeyDict::new()).unwrap()
}

fn text(value: &str) -> Value {
	Value::Utf8(value.to_string())
}

fn decimal(value: &str) -> Value {
	Value::Decimal(Decimal::parse(value).unwrap())
}

#[test]
fn rows_that_share_the_first_key_column_and_differ_in_the_second_form_two_groups() {
	// a key built from the first column only merges (1, a) and (1, b) into one group.
	let grouped = groups(&["k", "s"], &[vec![Value::Int32(1), text("a")], vec![Value::Int32(1), text("b")]]);
	assert_eq!(grouped, vec![(GroupId(0), vec![0]), (GroupId(1), vec![1])]);
}

#[test]
fn a_repeated_key_joins_the_group_it_first_opened() {
	// a repeat key that maps to group zero instead of its own id moves its rows into the wrong group.
	let grouped = groups(&["k"], &[vec![text("a")], vec![text("b")], vec![text("b")]]);
	assert_eq!(grouped, vec![(GroupId(0), vec![0]), (GroupId(1), vec![1, 2])]);
}

#[test]
fn decimals_equal_by_value_fall_in_one_group_whatever_their_scale() {
	// a key at each batch column's own scale puts 1.0 and a later batch's 1.00 in two groups.
	let mut dict = GroupKeyDict::new();
	let tenths = from_rows(&["k"], &[vec![decimal("1.0")]]).unwrap();
	let hundredths = from_rows(&["k"], &[vec![decimal("1.00")]]).unwrap();
	assert_eq!(group_by(&tenths, &["k"], &mut dict).unwrap(), vec![(GroupId(0), vec![0])]);
	assert_eq!(group_by(&hundredths, &["k"], &mut dict).unwrap(), vec![(GroupId(0), vec![0])]);
	assert_eq!(dict.len(), 1);
}
