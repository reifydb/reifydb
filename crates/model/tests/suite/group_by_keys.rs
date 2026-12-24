// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::serializer::KeySerializer;
use reifydb_model::value::{
	group::{GroupId, GroupKeyDict},
	key::extend_key,
};
use reifydb_value::value::Value;

fn groups(rows: &[Vec<Value>]) -> Vec<(GroupId, Vec<usize>)> {
	let mut dict = GroupKeyDict::new();
	let mut grouped: Vec<(GroupId, Vec<usize>)> = Vec::new();
	for (index, row) in rows.iter().enumerate() {
		let mut encoded = KeySerializer::new();
		for value in row {
			extend_key(&mut encoded, value, &value.get_type()).unwrap();
		}
		let group = dict.intern(encoded.finish(), || row.clone());
		match grouped.get_mut(group.0 as usize) {
			Some((_, members)) => members.push(index),
			None => grouped.push((group, vec![index])),
		}
	}
	grouped
}

fn text(value: &str) -> Value {
	Value::Utf8(value.to_string())
}

#[test]
fn rows_that_share_the_first_key_column_and_differ_in_the_second_form_two_groups() {
	// a key built from the first column only merges (1, a) and (1, b) into one group.
	let grouped = groups(&[vec![Value::Int32(1), text("a")], vec![Value::Int32(1), text("b")]]);
	assert_eq!(grouped, vec![(GroupId(0), vec![0]), (GroupId(1), vec![1])]);
}

#[test]
fn a_repeated_key_joins_the_group_it_first_opened() {
	// a repeat key that maps to group zero instead of its own id moves its rows into the wrong group.
	let grouped = groups(&[vec![text("a")], vec![text("b")], vec![text("b")]]);
	assert_eq!(grouped, vec![(GroupId(0), vec![0]), (GroupId(1), vec![1, 2])]);
}
