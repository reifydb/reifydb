// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::TestEngine;

#[test]
fn distinct_keeps_rows_that_share_the_first_key_column_and_differ_in_the_second() {
	// a key built from the first column only merges (1, a) and (1, b) into one row.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::s { a: int32, b: utf8 }");
	t.command(r#"INSERT test::s [{ a: 1, b: "a" }, { a: 1, b: "b" }]"#);

	let named = t.query("FROM test::s | distinct { a, b }");
	let all = t.query("FROM test::s | distinct {}");

	assert_eq!(named.len(), 1);
	assert_eq!(named[0].row_count(), 2, "named key merged rows that differ in the second column");
	assert_eq!(all.len(), 1);
	assert_eq!(all[0].row_count(), 2, "all-columns key merged rows that differ in the second column");
}
