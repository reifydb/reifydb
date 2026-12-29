// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::engine::TestEngine;

#[test]
fn test_read_only_rejects_admin() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::items { id: int64, name: utf8 }");

	t.inner().set_read_only();
	assert!(t.inner().is_read_only());

	let err = t.admin_err("CREATE TABLE test::other { id: int64 }");
	assert!(err.contains("ENG_007"), "expected ENG_007, got: {err}");
}

#[test]
fn test_read_only_rejects_command() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::items { id: int64, name: utf8 }");

	t.inner().set_read_only();

	let err = t.command_err("INSERT test::items [{ id: 1, name: 'hello' }]");
	assert!(err.contains("ENG_007"), "expected ENG_007, got: {err}");
}

#[test]
fn test_read_only_allows_query() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::items { id: int64, name: utf8 }");
	t.command("INSERT test::items [{ id: 1, name: 'hello' }]");

	t.inner().set_read_only();

	// Read-only gates writes only; blocking reads would make the mode useless.
	let result_sets = t.query("FROM test::items");
	assert_eq!(TestEngine::row_count(&result_sets), 1);
}
