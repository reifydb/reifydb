// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::TestEngine;

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { k: int32, owner: utf8 }");
	t.admin("CREATE TABLE test::other { k: int32 }");
	t.admin("INSERT test::other [{ k: 1 }]");
	t.admin("INSERT test::t [{ k: 1, owner: 'alice' }]");
	t
}

fn refused(operation: &str, body: &str) {
	let t = engine();
	let err = t.admin_err(&format!("CREATE TABLE POLICY p ON test::t {{ {operation}: {{ {body} }} }}"));
	assert!(err.contains("POLICY_005"), "a {operation} body reading a stored object was not refused: {err}");
	let policies = t.query("FROM system::policies FILTER { name == 'p' }");
	assert_eq!(TestEngine::row_count(&policies), 0, "a refused policy must not be stored");
}

#[test]
fn a_from_body_may_not_read_a_stored_object() {
	// a scan inside the from body would itself need a policy, and the walk that pastes bodies never reaches it.
	refused("from", "from test::other");
}

#[test]
fn an_update_body_may_not_read_a_stored_object() {
	// write bodies compile to row conditions; a scan there would read another object with no policy at all.
	refused("update", "from test::other");
}

#[test]
fn a_delete_body_may_not_read_a_stored_object() {
	// every operation is checked, otherwise the refusal on from is bypassed through a sibling body.
	refused("delete", "from test::other");
}

#[test]
fn an_insert_body_may_not_read_a_stored_object() {
	// insert bodies run with no input scan, so a stored read there would be the only unwalked scan.
	refused("insert", "from test::other");
}

#[test]
fn a_body_of_row_filters_is_still_accepted() {
	// the refusal must hit only stored reads; a plain row filter on $identity is the normal policy shape.
	let t = engine();
	t.admin(
		"CREATE TABLE POLICY p ON test::t { from: { filter { owner == $identity.name } }, update: { filter { true } } }",
	);
	let policies = t.query("FROM system::policies FILTER { name == 'p' }");
	assert_eq!(TestEngine::row_count(&policies), 1, "a row-filter policy must be stored");
}
