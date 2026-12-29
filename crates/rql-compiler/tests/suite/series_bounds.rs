// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::engine::TestEngine;
use reifydb_value::value::Value;

fn engine() -> TestEngine {
	// Every row stays live, so only the filter itself can drop a row.
	let engine = TestEngine::new();
	engine.admin("CREATE NAMESPACE sb");
	engine.admin("CREATE SERIES sb::s { k: uint64, v: int64 } WITH { key: k }");
	engine.command("INSERT sb::s [{ k: 1, v: 10 }, { k: 2, v: 20 }, { k: 3, v: 30 }, { k: 4, v: 40 }]");
	engine
}

fn keys(engine: &TestEngine, rql: &str) -> Vec<Value> {
	engine.query(rql)
		.iter()
		.flat_map(|result_set| result_set.to_rows())
		.filter_map(|row| row.into_iter().find(|(name, _)| name == "k").map(|(_, value)| value))
		.collect()
}

#[test]
fn a_bounded_conjunct_stays_in_the_filter() {
	// Bounds only prune sealed blocks, so a conjunct dropped from the filter would let live rows through.
	let engine = engine();
	let mut got = keys(&engine, "FROM sb::s FILTER { v > 15 and v <= 30 }");
	got.sort();
	assert_eq!(got, vec![Value::Uint64(2), Value::Uint64(3)]);
	let mut reversed = keys(&engine, "FROM sb::s FILTER { 25 < v and k != 4 }");
	reversed.sort();
	assert_eq!(reversed, vec![Value::Uint64(3)]);
	assert_eq!(keys(&engine, "FROM sb::s FILTER { v == 40 }"), vec![Value::Uint64(4)]);
}
