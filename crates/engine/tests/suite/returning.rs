// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::engine::TestEngine;
use reifydb_value::value::datetime::DateTime;

#[test]
fn test_table_insert_returning() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { id: int32, name: utf8 }");

	let result_sets = t
		.command(r#"INSERT test::t [{ id: 1, name: "Alice" }, { id: 2, name: "Bob" }] RETURNING { id, name }"#);
	let result_set = &result_sets[0];

	let rows: Vec<_> = result_set.rows().collect();
	assert_eq!(rows.len(), 2);
	assert_eq!(rows[0].get::<i32>("id").unwrap().unwrap(), 1);
	assert_eq!(rows[0].get::<String>("name").unwrap().unwrap(), "Alice");
	assert_eq!(rows[1].get::<i32>("id").unwrap().unwrap(), 2);
	assert_eq!(rows[1].get::<String>("name").unwrap().unwrap(), "Bob");
}

#[test]
fn test_table_update_returning() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { id: int32, name: utf8 }");
	t.command(r#"INSERT test::t [{ id: 1, name: "Alice" }, { id: 2, name: "Bob" }]"#);

	let result_sets = t.command(r#"UPDATE test::t { name: "Updated" } FILTER { id == 1 } RETURNING { id, name }"#);
	let result_set = &result_sets[0];

	let rows: Vec<_> = result_set.rows().collect();
	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<i32>("id").unwrap().unwrap(), 1);
	assert_eq!(rows[0].get::<String>("name").unwrap().unwrap(), "Updated");
}

#[test]
fn test_table_delete_returning() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { id: int32, name: utf8 }");
	t.command(r#"INSERT test::t [{ id: 1, name: "Alice" }, { id: 2, name: "Bob" }]"#);

	let result_sets = t.command(r#"DELETE test::t FILTER { id == 1 } RETURNING { id, name }"#);
	let result_set = &result_sets[0];

	let rows: Vec<_> = result_set.rows().collect();
	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<i32>("id").unwrap().unwrap(), 1);
	assert_eq!(rows[0].get::<String>("name").unwrap().unwrap(), "Alice");

	// RETURNING must describe a delete that really happened, not just echo the matched row.
	let result_sets = t.query("FROM test::t");
	let rows: Vec<_> = result_sets[0].rows().collect();
	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<i32>("id").unwrap().unwrap(), 2);
}

#[test]
fn test_ringbuffer_insert_returning() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE RINGBUFFER test::rb { a: int32, b: utf8 } WITH { capacity: 10 }");

	let result_sets = t.command(r#"INSERT test::rb [{ a: 1, b: "x" }] RETURNING { a, b }"#);
	let result_set = &result_sets[0];

	let rows: Vec<_> = result_set.rows().collect();
	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<i32>("a").unwrap().unwrap(), 1);
	assert_eq!(rows[0].get::<String>("b").unwrap().unwrap(), "x");
}

#[test]
fn test_ringbuffer_update_returning() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE RINGBUFFER test::rb { a: int32, b: utf8 } WITH { capacity: 10 }");
	t.command(r#"INSERT test::rb [{ a: 1, b: "x" }]"#);

	let result_sets = t.command(r#"UPDATE test::rb { b: "y" } FILTER { a == 1 } RETURNING { a, b }"#);
	let result_set = &result_sets[0];

	let rows: Vec<_> = result_set.rows().collect();
	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<i32>("a").unwrap().unwrap(), 1);
	assert_eq!(rows[0].get::<String>("b").unwrap().unwrap(), "y");
}

#[test]
fn test_ringbuffer_delete_returning() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE RINGBUFFER test::rb { a: int32, b: utf8 } WITH { capacity: 10 }");
	t.command(r#"INSERT test::rb [{ a: 1, b: "x" }]"#);

	let result_sets = t.command(r#"DELETE test::rb FILTER { a == 1 } RETURNING { a, b }"#);
	let result_set = &result_sets[0];

	let rows: Vec<_> = result_set.rows().collect();
	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<i32>("a").unwrap().unwrap(), 1);
	assert_eq!(rows[0].get::<String>("b").unwrap().unwrap(), "x");
}

#[test]
fn test_table_insert_returning_computed() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { price: int32, qty: int32 }");

	let result_sets = t.command("INSERT test::t [{ price: 10, qty: 3 }] RETURNING { total: price * qty }");
	let result_set = &result_sets[0];

	let rows: Vec<_> = result_set.rows().collect();
	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<i64>("total").unwrap().unwrap(), 30);
}

#[test]
fn test_table_update_returning_empty() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { id: int32, name: utf8 }");
	t.command(r#"INSERT test::t [{ id: 1, name: "Alice" }]"#);

	let result_sets = t.command(r#"UPDATE test::t { name: "X" } FILTER { id == 999 } RETURNING { id }"#);
	let result_set = &result_sets[0];

	let rows: Vec<_> = result_set.rows().collect();
	assert_eq!(rows.len(), 0);
}

#[test]
fn test_table_insert_without_returning() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { id: int32, name: utf8 }");

	let result_sets = t.command(r#"INSERT test::t [{ id: 1, name: "Alice" }]"#);
	let result_set = &result_sets[0];

	let rows: Vec<_> = result_set.rows().collect();
	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<String>("namespace").unwrap().unwrap(), "test");
	assert_eq!(rows[0].get::<String>("table").unwrap().unwrap(), "t");
	assert_eq!(rows[0].get::<u64>("inserted").unwrap().unwrap(), 1);
}

#[test]
fn test_series_insert_returning() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE SERIES test::s { ts: int64, val: int64 } WITH { key: ts }");

	let result_sets = t.command("INSERT test::s [{ ts: 1000, val: 42 }] RETURNING { ts, val }");
	let result_set = &result_sets[0];

	let rows: Vec<_> = result_set.rows().collect();
	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<i64>("ts").unwrap().unwrap(), 1000);
	assert_eq!(rows[0].get::<i64>("val").unwrap().unwrap(), 42);
}

#[test]
fn test_series_update_returning() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE SERIES test::s { ts: int64, val: int64 } WITH { key: ts }");
	t.command("INSERT test::s [{ ts: 1000, val: 42 }]");

	let result_sets = t.command("UPDATE test::s { val: 99 } FILTER { ts == 1000 } RETURNING { ts, val }");
	let result_set = &result_sets[0];

	let rows: Vec<_> = result_set.rows().collect();
	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<i64>("ts").unwrap().unwrap(), 1000);
	assert_eq!(rows[0].get::<i64>("val").unwrap().unwrap(), 99);
}

#[test]
fn test_series_delete_returning() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE SERIES test::s { ts: int64, val: int64 } WITH { key: ts }");
	t.command("INSERT test::s [{ ts: 1000, val: 42 }]");

	let result_sets = t.command("DELETE test::s FILTER { ts == 1000 } RETURNING { ts, val }");
	let result_set = &result_sets[0];

	let rows: Vec<_> = result_set.rows().collect();
	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<i64>("ts").unwrap().unwrap(), 1000);
	assert_eq!(rows[0].get::<i64>("val").unwrap().unwrap(), 42);
}

#[test]
fn test_dictionary_insert_returning() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE DICTIONARY test::d FOR Utf8 AS Uint64");

	let result_sets = t.command(r#"INSERT test::d [{ value: "hello" }] RETURNING { id, value }"#);
	let result_set = &result_sets[0];

	let rows: Vec<_> = result_set.rows().collect();
	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<String>("value").unwrap().unwrap(), "hello");
	assert!(rows[0].get::<u64>("id").unwrap().unwrap() > 0);
}

#[test]
fn test_table_update_returning_decodes_dictionary_column() {
	// RETURNING must yield the dictionary's value, never the internal entry id.
	// Insert decodes it; update must not diverge, or the same clause means two
	// different things depending on which statement produced the row.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE DICTIONARY test::syms FOR utf8 AS uint16");
	t.admin("CREATE TABLE test::t { id: int32, sym: utf8 with { dictionary: test::syms } }");
	t.command(r#"INSERT test::t [{ id: 1, sym: "alpha" }]"#);

	let result_sets = t.command(r#"UPDATE test::t { sym: "beta" } FILTER { id == 1 } RETURNING { id, sym }"#);
	let rows: Vec<_> = result_sets[0].rows().collect();

	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<String>("sym").unwrap().unwrap(), "beta");
}

#[test]
fn test_table_delete_returning_decodes_dictionary_column() {
	// Same contract on the delete path: the removed row is reported in user values,
	// so a caller can act on it without a second lookup against the dictionary.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE DICTIONARY test::syms FOR utf8 AS uint16");
	t.admin("CREATE TABLE test::t { id: int32, sym: utf8 with { dictionary: test::syms } }");
	t.command(r#"INSERT test::t [{ id: 1, sym: "alpha" }]"#);

	let result_sets = t.command(r#"DELETE test::t FILTER { id == 1 } RETURNING { id, sym }"#);
	let rows: Vec<_> = result_sets[0].rows().collect();

	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<String>("sym").unwrap().unwrap(), "alpha");
}

#[test]
fn test_ringbuffer_update_returning_decodes_dictionary_column() {
	// RETURNING must not mean different things per object kind: a ringbuffer update
	// reports the dictionary value, exactly as a table update does.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE DICTIONARY test::syms FOR utf8 AS uint16");
	t.admin(
		"CREATE RINGBUFFER test::rb { a: int32, sym: utf8 with { dictionary: test::syms } } WITH { capacity: 10 }",
	);
	t.command(r#"INSERT test::rb [{ a: 1, sym: "alpha" }]"#);

	let result_sets = t.command(r#"UPDATE test::rb { sym: "beta" } FILTER { a == 1 } RETURNING { a, sym }"#);
	let rows: Vec<_> = result_sets[0].rows().collect();

	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<String>("sym").unwrap().unwrap(), "beta");
}

#[test]
fn test_ringbuffer_delete_returning_decodes_dictionary_column() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE DICTIONARY test::syms FOR utf8 AS uint16");
	t.admin(
		"CREATE RINGBUFFER test::rb { a: int32, sym: utf8 with { dictionary: test::syms } } WITH { capacity: 10 }",
	);
	t.command(r#"INSERT test::rb [{ a: 1, sym: "alpha" }]"#);

	let result_sets = t.command(r#"DELETE test::rb FILTER { a == 1 } RETURNING { a, sym }"#);
	let rows: Vec<_> = result_sets[0].rows().collect();

	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<String>("sym").unwrap().unwrap(), "alpha");
}

#[test]
fn test_series_update_returning_decodes_dictionary_column() {
	// Parity with the table and ringbuffer paths: the dictionary value, not the entry id.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE DICTIONARY test::syms FOR utf8 AS uint16");
	t.admin("CREATE SERIES test::s { ts: int64, sym: utf8 with { dictionary: test::syms } } WITH { key: ts }");
	t.command(r#"INSERT test::s [{ ts: 1000, sym: "alpha" }]"#);

	let result_sets = t.command(r#"UPDATE test::s { sym: "beta" } FILTER { ts == 1000 } RETURNING { ts, sym }"#);
	let rows: Vec<_> = result_sets[0].rows().collect();

	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<String>("sym").unwrap().unwrap(), "beta");

	// The update must route the value through the dictionary, not write raw utf8 into
	// the DictionaryId slot - otherwise the write itself is unrepresentable and aborts.
	let result_sets = t.query("FROM test::s");
	let stored: Vec<_> = result_sets[0].rows().collect();
	assert_eq!(stored[0].get::<String>("sym").unwrap().unwrap(), "beta");
}

#[test]
fn test_series_update_returning_reports_the_stored_row() {
	// RETURNING must describe the stored row's #time, otherwise the series path reports the input pipeline instead.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE SERIES test::s { ts: int64, val: int64 } WITH { key: ts }");
	t.command("INSERT test::s [{ ts: 1000, val: 42 }]");

	t.mock_clock().advance_millis(5_000);

	let result_sets = t.command("UPDATE test::s { val: 99 } FILTER { ts == 1000 } RETURNING { ts, #time }");
	let returned: Vec<_> = result_sets[0].rows().collect();
	assert_eq!(returned.len(), 1);
	let returned_time = returned[0].get::<DateTime>("time").unwrap().unwrap();

	let result_sets = t.query("FROM test::s | map { ts, #time }");
	let stored: Vec<_> = result_sets[0].rows().collect();
	let stored_time = stored[0].get::<DateTime>("time").unwrap().unwrap();

	assert_eq!(returned_time, stored_time);
}

#[test]
fn test_table_update_returning_reports_the_stored_row() {
	// Parity guard for the series test above: the table path decodes the stored row,
	// and must keep doing so.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { id: int32, val: int64 }");
	t.command("INSERT test::t [{ id: 1, val: 42 }]");

	t.mock_clock().advance_millis(5_000);

	let result_sets = t.command("UPDATE test::t { val: 99 } FILTER { id == 1 } RETURNING { id, #time }");
	let returned: Vec<_> = result_sets[0].rows().collect();
	let returned_time = returned[0].get::<DateTime>("time").unwrap().unwrap();

	let result_sets = t.query("FROM test::t | map { id, #time }");
	let stored: Vec<_> = result_sets[0].rows().collect();
	let stored_time = stored[0].get::<DateTime>("time").unwrap().unwrap();

	assert_eq!(returned_time, stored_time);
}

#[test]
fn test_series_delete_filtered_returning_decodes_dictionary_column() {
	// The filtered delete evaluates RETURNING against the input pipeline columns.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE DICTIONARY test::syms FOR utf8 AS uint16");
	t.admin("CREATE SERIES test::s { ts: int64, sym: utf8 with { dictionary: test::syms } } WITH { key: ts }");
	t.command(r#"INSERT test::s [{ ts: 1000, sym: "alpha" }]"#);

	let result_sets = t.command(r#"DELETE test::s FILTER { ts == 1000 } RETURNING { ts, sym }"#);
	let rows: Vec<_> = result_sets[0].rows().collect();

	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<String>("sym").unwrap().unwrap(), "alpha");
}

#[test]
fn test_queue_insert_returning_decodes_dictionary_column() {
	// Queues are insert-only, so this is the whole RETURNING surface for the kind.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE DICTIONARY test::syms FOR utf8 AS uint16");
	t.admin("CREATE QUEUE test::q { id: int32, sym: utf8 with { dictionary: test::syms } } WITH { fifo: {} }");

	let result_sets = t.command(r#"INSERT test::q [{ id: 1, sym: "alpha" }] RETURNING { id, sym }"#);
	let rows: Vec<_> = result_sets[0].rows().collect();

	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<String>("sym").unwrap().unwrap(), "alpha");
}

#[test]
fn test_table_insert_returning_decodes_dictionary_column() {
	// Guards the one path that always had the dictionary decode, so the update and
	// delete fixes cannot drift away from it again.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE DICTIONARY test::syms FOR utf8 AS uint16");
	t.admin("CREATE TABLE test::t { id: int32, sym: utf8 with { dictionary: test::syms } }");

	let result_sets = t.command(r#"INSERT test::t [{ id: 1, sym: "alpha" }] RETURNING { id, sym }"#);
	let rows: Vec<_> = result_sets[0].rows().collect();

	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<String>("sym").unwrap().unwrap(), "alpha");
}

fn pre_prefixed(kind: &str, columns: &str, seed: &str) -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	let create = match kind {
		"table" => format!("CREATE TABLE test::t {{ {columns} }}"),
		"ringbuffer" => format!("CREATE RINGBUFFER test::t {{ {columns} }} WITH {{ capacity: 10 }}"),
		"series" => format!("CREATE SERIES test::t {{ {columns} }} WITH {{ key: k }}"),
		other => panic!("no fixture for {other}"),
	};
	t.admin(&create);
	t.command(&format!("INSERT test::t [{seed}]"));
	t
}

fn returned(t: &TestEngine, rql: &str, columns: &[&str]) -> Vec<Option<String>> {
	let result_sets = t.command(rql);
	let row = result_sets[0].rows().next().unwrap_or_else(|| panic!("`{rql}` returned no row"));
	columns.iter().map(|column| row.get::<String>(column).unwrap()).collect()
}

fn one_pre_column(kind: &str) -> TestEngine {
	pre_prefixed(kind, "k: int64, status: utf8, pre_status: utf8", "{ k: 1, status: 'old', pre_status: 'a' }")
}

fn two_pre_columns(kind: &str) -> TestEngine {
	pre_prefixed(
		kind,
		"k: int64, status: utf8, pre_status: utf8, pre_pre_status: utf8",
		"{ k: 1, status: 'old', pre_status: 'a', pre_pre_status: 'aa' }",
	)
}

fn some(values: &[&str]) -> Vec<Option<String>> {
	values.iter().map(|value| Some(value.to_string())).collect()
}

fn check_update_pre_column(kind: &str) {
	// a real pre_status column must win over the old status, and its own old value must move one level down.
	let t = one_pre_column(kind);
	let rql = "UPDATE test::t { status: 'new', pre_status: 'b' } FILTER { k == 1 } RETURNING { pre_status, pre_pre_status }";
	assert_eq!(returned(&t, rql, &["pre_status", "pre_pre_status"]), some(&["b", "a"]), "{kind}");
}

fn check_update_pre_pre_column(kind: &str) {
	// the shadowing rule must hold at every nesting level, not just the first.
	let t = two_pre_columns(kind);
	let rql = "UPDATE test::t { status: 'new', pre_status: 'b', pre_pre_status: 'bb' } FILTER { k == 1 } \
		RETURNING { pre_status, pre_pre_status, pre_pre_pre_status }";
	assert_eq!(
		returned(&t, rql, &["pre_status", "pre_pre_status", "pre_pre_pre_status"]),
		some(&["b", "bb", "aa"]),
		"{kind}"
	);
}

fn check_delete_pre_column(kind: &str) {
	// a delete's old image is the stored row, so a real pre_status and its old value must agree.
	let t = one_pre_column(kind);
	let rql = "DELETE test::t FILTER { k == 1 } RETURNING { pre_status, pre_pre_status }";
	assert_eq!(returned(&t, rql, &["pre_status", "pre_pre_status"]), some(&["a", "a"]), "{kind}");
}

fn check_delete_pre_pre_column(kind: &str) {
	// nesting must survive a delete as well, otherwise pre_pre_pre_status points at the wrong column.
	let t = two_pre_columns(kind);
	let rql = "DELETE test::t FILTER { k == 1 } RETURNING { pre_pre_status, pre_pre_pre_status }";
	assert_eq!(returned(&t, rql, &["pre_pre_status", "pre_pre_pre_status"]), some(&["aa", "aa"]), "{kind}");
}

fn check_insert_pre_column(kind: &str) {
	// an insert has no old row, so the old value is none while the real pre_status keeps what was written.
	let t = one_pre_column(kind);
	let rql = "INSERT test::t [{ k: 2, status: 's', pre_status: 'p' }] RETURNING { pre_status, pre_pre_status }";
	assert_eq!(returned(&t, rql, &["pre_status", "pre_pre_status"]), vec![Some("p".to_string()), None], "{kind}");
}

fn check_insert_pre_pre_column(kind: &str) {
	// the real pre_pre_status must win on insert too, and only the next level down is the empty old value.
	let t = two_pre_columns(kind);
	let rql = "INSERT test::t [{ k: 2, status: 's', pre_status: 'p', pre_pre_status: 'pp' }] \
		RETURNING { pre_pre_status, pre_pre_pre_status }";
	assert_eq!(
		returned(&t, rql, &["pre_pre_status", "pre_pre_pre_status"]),
		vec![Some("pp".to_string()), None],
		"{kind}"
	);
}

fn check_no_invented_pre_name(kind: &str) {
	// a clash must drop the shadowed old value, never rename it into a column nobody declared.
	let t = one_pre_column(kind);
	let rql = "UPDATE test::t { status: 'new' } FILTER { k == 1 } RETURNING { pre_status_2 }";
	let err = t.command_err(rql);
	assert!(err.contains("pre_status_2"), "{kind}: the error must name the unknown column: {err}");
}

#[test]
fn test_table_update_pre_column() {
	check_update_pre_column("table");
}

#[test]
fn test_table_update_pre_pre_column() {
	check_update_pre_pre_column("table");
}

#[test]
fn test_table_delete_pre_column() {
	check_delete_pre_column("table");
}

#[test]
fn test_table_delete_pre_pre_column() {
	check_delete_pre_pre_column("table");
}

#[test]
fn test_table_insert_pre_column() {
	check_insert_pre_column("table");
}

#[test]
fn test_table_insert_pre_pre_column() {
	check_insert_pre_pre_column("table");
}

#[test]
fn test_table_no_invented_pre_name() {
	check_no_invented_pre_name("table");
}

#[test]
fn test_ringbuffer_update_pre_column() {
	check_update_pre_column("ringbuffer");
}

#[test]
fn test_ringbuffer_update_pre_pre_column() {
	check_update_pre_pre_column("ringbuffer");
}

#[test]
fn test_ringbuffer_delete_pre_column() {
	check_delete_pre_column("ringbuffer");
}

#[test]
fn test_ringbuffer_delete_pre_pre_column() {
	check_delete_pre_pre_column("ringbuffer");
}

#[test]
fn test_ringbuffer_insert_pre_column() {
	check_insert_pre_column("ringbuffer");
}

#[test]
fn test_ringbuffer_insert_pre_pre_column() {
	check_insert_pre_pre_column("ringbuffer");
}

#[test]
fn test_ringbuffer_no_invented_pre_name() {
	check_no_invented_pre_name("ringbuffer");
}

#[test]
fn test_series_update_pre_column() {
	check_update_pre_column("series");
}

#[test]
fn test_series_update_pre_pre_column() {
	check_update_pre_pre_column("series");
}

#[test]
fn test_series_delete_pre_column() {
	check_delete_pre_column("series");
}

#[test]
fn test_series_delete_pre_pre_column() {
	check_delete_pre_pre_column("series");
}

#[test]
fn test_series_insert_pre_column() {
	check_insert_pre_column("series");
}

#[test]
fn test_series_insert_pre_pre_column() {
	check_insert_pre_pre_column("series");
}

#[test]
fn test_series_no_invented_pre_name() {
	check_no_invented_pre_name("series");
}
