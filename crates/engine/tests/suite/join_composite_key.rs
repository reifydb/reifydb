// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::engine::TestEngine;
use reifydb_value::{error::Diagnostic, params::Params, value::Value};

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { a: int32, b: int32 }");
	t.command("INSERT test::t [{ a: 1, b: 10 }, { a: 2, b: 20 }]");
	t
}

fn with_key(value: Value) -> Params {
	let map: HashMap<String, Value> = HashMap::from([("k".to_string(), value)]);
	Params::from(map)
}

fn query(t: &TestEngine, rql: &str, value: Value) -> Result<Vec<ResultSet>, Box<Diagnostic>> {
	let r = t.inner().query_as(TestEngine::identity(), rql, with_key(value));
	match r.error {
		Some(e) => Err(e.0),
		None => Ok(r.result_sets),
	}
}

fn composite_keys() -> Vec<(&'static str, Value)> {
	vec![
		("list", Value::list_literal(vec![Value::Int32(1), Value::Int32(2)])),
		("record", Value::record_literal(vec![("x".to_string(), Value::Int32(1))])),
		("tuple", Value::tuple_literal(vec![Value::Int32(1), Value::Utf8("a".to_string())])),
		("any", Value::Any(Box::new(Value::Int32(1)))),
	]
}

#[test]
fn hash_join_on_a_composite_key_reports_join_001() {
	// The equality key encoder has no rule for these types, so a join on one must fail up front, never match
	// silently.
	let t = engine();
	for (kind, value) in composite_keys() {
		let err = query(
			&t,
			"FROM test::t | extend { k: $k } INNER JOIN { FROM test::t | extend { k: $k } } AS s USING (k, s.k)",
			value,
		)
		.unwrap_err();
		assert_eq!(err.code, "JOIN_001", "{kind}: got {err:?}");
	}
}

#[test]
fn natural_join_sharing_a_composite_column_reports_join_001() {
	// A natural join keys on every shared name, so a shared composite column becomes a key without being named.
	let t = engine();
	for (kind, value) in composite_keys() {
		let err = query(
			&t,
			"FROM test::t | extend { k: $k } NATURAL JOIN { FROM test::t | extend { k: $k } } AS s",
			value,
		)
		.unwrap_err();
		assert_eq!(err.code, "JOIN_001", "{kind}: got {err:?}");
	}
}
