// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_value::{
	error::Diagnostic,
	params::Params,
	value::{Value, digest::Digest, value_type::scalar::ScalarType},
};

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { a: int32, b: int32 }");
	t.command("INSERT test::t [{ a: 1, b: 10 }, { a: 2, b: 20 }]");
	t
}

fn digest() -> Digest {
	let mut digest = Digest::new(ScalarType::Float64, 10_000).unwrap();
	for value in [1.0, 2.0, 3.0] {
		digest.add_value(&Value::float64(value)).unwrap();
	}
	digest
}

fn with_digest() -> Params {
	let map: HashMap<String, Value> = HashMap::from([("d".to_string(), Value::Digest(Box::new(digest())))]);
	Params::from(map)
}

fn query(t: &TestEngine, rql: &str) -> Result<Vec<ResultSet>, Box<Diagnostic>> {
	let r = t.inner().query_as(TestEngine::identity(), rql, with_digest());
	match r.error {
		Some(e) => Err(e.0),
		None => Ok(r.result_sets),
	}
}

#[test]
fn inner_join_using_a_digest_key_reports_join_001() {
	// Two digests with equal counts render alike, so matching rows on one would pair unrelated distributions.
	let t = engine();

	let err = query(
		&t,
		"FROM test::t | extend { d: $d } INNER JOIN { FROM test::t | extend { d: $d } } AS s USING (d, s.d)",
	)
	.unwrap_err();

	assert_eq!(err.code, "JOIN_001", "got: {err:?}");
	assert!(err.message.contains("Digest"), "the message must name the digest type, got: {}", err.message);
}

#[test]
fn left_join_using_a_digest_key_reports_join_001() {
	// A left join keeps unmatched rows, so a silently skipped key would still return rows instead of failing.
	let t = engine();

	let err = query(
		&t,
		"FROM test::t | extend { d: $d } LEFT JOIN { FROM test::t | extend { d: $d } } AS s USING (d, s.d)",
	)
	.unwrap_err();

	assert_eq!(err.code, "JOIN_001", "got: {err:?}");
}

#[test]
fn a_digest_key_only_on_the_right_side_reports_join_001() {
	// The build side is keyed before any probe row is read, so it must be checked on its own.
	let t = engine();

	let err = query(
		&t,
		"FROM test::t | extend { d: 1 } INNER JOIN { FROM test::t | extend { d: $d } } AS s USING (d, s.d)",
	)
	.unwrap_err();

	assert_eq!(err.code, "JOIN_001", "got: {err:?}");
}

#[test]
fn a_digest_key_only_on_the_left_side_reports_join_001() {
	// The probe side is keyed per batch, so a digest there must fail even when the build side is scalar.
	let t = engine();

	let err = query(
		&t,
		"FROM test::t | extend { d: $d } INNER JOIN { FROM test::t | extend { d: 1 } } AS s USING (d, s.d)",
	)
	.unwrap_err();

	assert_eq!(err.code, "JOIN_001", "got: {err:?}");
}

#[test]
fn natural_join_sharing_a_digest_column_reports_join_001() {
	// A natural join keys on every shared name, so a shared digest column becomes a key without being named.
	let t = engine();

	let err = query(&t, "FROM test::t | extend { d: $d } NATURAL JOIN { FROM test::t | extend { d: $d } } AS s")
		.unwrap_err();

	assert_eq!(err.code, "JOIN_001", "got: {err:?}");
}

#[test]
fn a_digest_equality_in_a_residual_join_condition_is_an_error_not_a_panic() {
	// Column to column equality is not a hash key, so it runs as a residual whose evaluation error must propagate.
	let t = engine();

	let result =
		query(&t, "FROM test::t | extend { d: $d } INNER JOIN { FROM test::t } AS s USING (a, s.a) AND (d, d)");

	assert!(result.is_err(), "d == d in a residual join condition must fail, got result sets: {result:?}");
}

#[test]
fn a_digest_equality_in_a_nested_loop_join_condition_is_an_error_not_a_panic() {
	// An OR sends the whole condition to the nested loop, which evaluates the digest comparison per row pair.
	let t = engine();

	let result = query(
		&t,
		"FROM test::t | extend { d: $d } INNER JOIN { FROM test::t | extend { d: $d } } AS s USING (d, s.d) OR (a, s.a)",
	);

	assert!(result.is_err(), "d == s.d in a nested loop join condition must fail, got result sets: {result:?}");
}

#[test]
fn joining_on_a_scalar_key_carries_digest_columns_through() {
	// Only keys are rejected, so a digest riding along on either side must reach the joined rows unchanged.
	let t = engine();

	let result_sets = query(
		&t,
		"FROM test::t | extend { d: $d } INNER JOIN { FROM test::t | extend { d: $d } } AS s USING (a, s.a)",
	)
	.unwrap();

	assert_eq!(result_sets.len(), 1, "expected one result set, got {}", result_sets.len());
	let digests: Vec<Value> = typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.filter(|(name, _, _)| name == "d" || name == "s_d")
		.flat_map(|(_, _, values)| values)
		.collect();
	assert_eq!(digests, vec![Value::Digest(Box::new(digest())); 4], "result set:\n{}", result_sets[0]);
}
