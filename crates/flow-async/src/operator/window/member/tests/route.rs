// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
	},
};
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::value::Value;

use super::{
	NODE, STATES, apply, armed, change, group_window, host_of, insert, member_window, members_of, state_rows,
	tumbling, txn_at, update, user_values, window_rows,
};
use crate::operator::HostOperator;

fn sum_and_count(key: i32, sum: i128, count: i64) -> Vec<Value> {
	vec![Value::Int32(key), Value::Int128(sum), Value::Int64(count)]
}

#[test]
fn each_member_of_a_node_emits_its_rows_to_its_own_child_only() {
	// Fails when every member emits to member 0: the first child gets all rows and the others none.
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, 1);
	let mut group = group_window();
	let children = [OperatorId(10), OperatorId(11), OperatorId(12)];
	let batch = change(NODE, 0, vec![insert(1, 1, 500, 10), insert(2, 1, 1_500, 5)]);

	let output = group.apply(&mut host_of(&mut txn, &group), batch).expect("the batch applies");
	let mut pending: HashMap<OperatorId, Vec<Change>> = HashMap::new();
	output.fan_out(NODE, ChangeVersion::from(CommitVersion(1)), &children, children.len(), &mut pending)
		.expect("a member node fans out per member");

	let received = children.map(|child| {
		let diffs: Vec<Diff> = pending
			.get(&child)
			.into_iter()
			.flatten()
			.flat_map(|change| change.diffs.iter().cloned())
			.collect();
		user_values(&group, &diffs)
	});
	assert_eq!(received[0], [sum_and_count(1, 10, 1), sum_and_count(1, 5, 1)], "two one second windows");
	assert_eq!(received[1], [sum_and_count(1, 15, 2)], "one minute window holding both rows");
	assert_eq!(received[2], [sum_and_count(1, 15, 2)], "one hour window holding both rows");
}

#[test]
fn two_members_with_a_window_at_the_same_start_keep_separate_state() {
	// Fails when every member folds under member 0's state id: the second member reads the first one's window.
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, 1);
	let mut group = member_window(members_of(vec![tumbling(1_000), tumbling(60_000)])).expect("the node builds");

	let opened = apply(&mut txn, &mut group, 0, vec![insert(1, 1, 500, 10)]);
	let updated = apply(&mut txn, &mut group, 1, vec![update(1, 1, 500, 10, 12)]);

	for member in 0..2 {
		assert_eq!(user_values(&group, &opened.target(member)), [sum_and_count(1, 10, 1)], "member {member}");
		assert_eq!(user_values(&group, &updated.target(member)), [sum_and_count(1, 12, 1)], "member {member}");
		assert!(!window_rows(&mut txn, STATES[member]).is_empty(), "member {member} stores its own window");
		assert_eq!(
			state_rows(&mut txn, STATES[member]),
			window_rows(&mut txn, STATES[member]),
			"member {member} holds no timer row under its state id"
		);
	}
	assert_eq!(window_rows(&mut txn, NODE).len(), 1, "the node id stores the pair's one cell row and no other");
	assert_eq!(armed(&mut txn, NODE).len(), 2, "both seals are armed under the node id");
}
