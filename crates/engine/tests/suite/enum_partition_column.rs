// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::engine::TestEngine;
use reifydb_value::{error::Diagnostic, params::Params};

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE ENUM test::Status { Active, Inactive }");
	t.admin("CREATE TABLE test::src { k: int32, s: test::Status }");
	t
}

fn admin(t: &TestEngine, rql: &str) -> Result<Vec<ResultSet>, Box<Diagnostic>> {
	let result = t.inner().admin_as(TestEngine::identity(), rql, Params::None);
	match result.error {
		Some(e) => Err(e.0),
		None => Ok(result.result_sets),
	}
}

#[test]
fn every_storage_kind_that_takes_an_enum_column_rejects_it_as_a_partition_column_at_create_time() {
	// A kind that let an enum partition through must panic on its first insert, where the column is stored as a
	// tag.
	let cases = [
		"CREATE TABLE test::x { s: test::Status } WITH { partition: { by: { s } } }",
		"CREATE TABLE test::x { n: int32, s: Option(test::Status) } WITH { partition: { by: { n, s } } }",
		"CREATE RINGBUFFER test::x { s: test::Status } WITH { capacity: 2, partition: { by: { s } } }",
	];
	for rql in cases {
		let t = engine();
		let err = admin(&t, rql).expect_err(rql);
		assert_eq!(err.code, "PART_005", "{rql}: {err:?}");
		assert!(err.message.contains("`s`"), "{rql}: {err:?}");
	}
}

#[test]
fn an_enum_column_next_to_a_partition_column_is_still_allowed() {
	// The check must look at the partition columns only, or every partitioned table loses its enum columns.
	let t = engine();
	t.admin("CREATE TABLE test::x { k: int32, s: test::Status } WITH { partition: { by: { k } } }");
	t.command(r#"INSERT test::x [{ k: 1, s: "active" }, { k: 2, s: "inactive" }]"#);
	assert_eq!(TestEngine::row_count(&t.query("FROM test::x")), 2, "both rows must be stored");
}
