// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_value::{error::Diagnostic, params::Params, value::Value};

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE s");
	t.admin("CREATE ENUM s::status { Active, Inactive }");
	t.admin("CREATE ENUM s::shape { Circle { radius: float64 }, Square { side: float64 } }");
	t.admin("CREATE TABLE s::t { a: int64, b: int32 }");
	t.admin("CREATE RINGBUFFER s::r { a: int64, b: int32 } WITH { capacity: 10 }");
	t.admin("CREATE QUEUE s::q { a: int64, b: int32 } WITH { fifo: {} }");
	t.admin("CREATE SERIES s::x { a: int64, b: int32 } WITH { key: a }");
	t.admin("CREATE SERIES s::m { ts: datetime, val: int32 } WITH { key: ts, tag: s::status }");
	t.admin("CREATE DICTIONARY s::d FOR utf8 AS uint32");
	t.admin("CREATE TABLE s::g { id: int32, shape: s::shape }");
	t
}

fn command(t: &TestEngine, rql: &str) -> Result<Vec<ResultSet>, Box<Diagnostic>> {
	let r = t.inner().command_as(TestEngine::identity(), rql, Params::None);
	match r.error {
		Some(e) => Err(e.0),
		None => Ok(r.result_sets),
	}
}

fn column_values(result_sets: &[ResultSet], name: &str) -> Vec<Value> {
	assert_eq!(result_sets.len(), 1, "expected exactly one result set, got {}", result_sets.len());
	let (_, _, values) = typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == name)
		.unwrap_or_else(|| panic!("column {name} missing from {:?}", result_sets[0].layout));
	values
}

fn assert_duplicate_field(t: &TestEngine, rql: &str, field: &str) {
	let err = match command(t, rql) {
		Err(err) => err,
		Ok(result_sets) => panic!("expected a duplicate field error, got {result_sets:?}\nrql: {rql}"),
	};
	let second = rql.rfind(&format!("{field}:")).expect("the statement repeats the field");
	assert_eq!(err.code, "QUERY_009", "{rql}: {err:?}");
	assert_eq!(err.fragment.text(), field, "{rql}: the error must name the duplicate field");
	assert_eq!(*err.fragment.column() as usize, second + 1, "{rql}: the error must point at the second occurrence");
}

#[test]
fn inserting_a_row_that_gives_a_field_twice_is_an_error_in_every_target() {
	// Two values for one field are ambiguous, so no target may keep the last one silently.
	let t = engine();

	for (target, row) in [
		("s::t", "{ a: 1, b: 2, b: 3 }"),
		("s::r", "{ a: 1, b: 2, b: 3 }"),
		("s::q", "{ a: 1, b: 2, b: 3 }"),
		("s::x", "{ a: 1, a: 2, b: 3 }"),
		("s::m", "{ ts: cast('2024-01-01T00:00:00Z', datetime), val: 1, tag: 1, tag: 0 }"),
		("s::d", "{ value: 'a', value: 'b' }"),
	] {
		let field = if target == "s::m" {
			"tag"
		} else if target == "s::d" {
			"value"
		} else if target == "s::x" {
			"a"
		} else {
			"b"
		};
		assert_duplicate_field(&t, &format!("INSERT {target} [{row}]"), field);
		assert_eq!(TestEngine::row_count(&t.query(&format!("FROM {target}"))), 0, "{target}");
	}
}

#[test]
fn a_duplicate_field_in_a_later_row_is_an_error_and_inserts_no_row() {
	// The check must cover every row, not only the first one of the statement.
	let t = engine();

	assert_duplicate_field(&t, "INSERT s::t [{ a: 1, b: 2 }, { a: 3, b: 4, b: 5 }]", "b");

	assert_eq!(TestEngine::row_count(&t.query("FROM s::t")), 0);
}

#[test]
fn the_same_field_in_different_rows_is_not_a_duplicate() {
	// Uniqueness is per row, so repeating a field across rows must still insert every row.
	let t = engine();

	command(&t, "INSERT s::t [{ a: 1, b: 2 }, { a: 3, b: 4 }]").unwrap_or_else(|e| panic!("{e:?}"));

	let mut stored = column_values(&t.query("FROM s::t"), "b");
	stored.sort_by_key(|b| match b {
		Value::Int32(b) => *b,
		other => panic!("b must be int32, got {other:?}"),
	});
	assert_eq!(stored, vec![Value::Int32(2), Value::Int32(4)]);
}

#[test]
fn a_flat_field_given_twice_is_an_error_in_insert_and_update() {
	// Two radius values are ambiguous, so insert and update must both refuse them.
	let t = engine();
	t.command("INSERT s::g [{ id: 1, shape: 'circle', shape_circle_radius: 0.5 }]");

	for rql in [
		"INSERT s::g [{ id: 2, shape: 'circle', shape_circle_radius: 1.0, shape_circle_radius: 2.0 }]",
		"UPDATE s::g { shape: 'circle', shape_circle_radius: 1.0, shape_circle_radius: 2.0 } FILTER { id == 1 }",
	] {
		assert_duplicate_field(&t, rql, "shape_circle_radius");
	}
	assert_eq!(TestEngine::row_count(&t.query("FROM s::g")), 1);
}

#[test]
fn an_update_that_assigns_a_column_twice_is_an_error_and_changes_nothing() {
	// Two assignments to one column are ambiguous, so no target may keep either one silently.
	let t = engine();

	for target in ["s::t", "s::r", "s::x"] {
		t.command(&format!("INSERT {target} [{{ a: 1, b: 2 }}]"));

		assert_duplicate_field(&t, &format!("UPDATE {target} {{ b: 3, b: 4 }} FILTER {{ a == 1 }}"), "b");

		assert_eq!(column_values(&t.query(&format!("FROM {target}")), "b"), vec![Value::Int32(2)], "{target}");
	}
}

#[test]
fn a_map_that_gives_an_alias_twice_is_an_error() {
	// Two columns named a make a later insert of the result set keep one value silently.
	let t = engine();
	let rql = "MAP { a: 1, a: 2 }";

	let err = match command(&t, rql) {
		Err(err) => err,
		Ok(result_sets) => panic!("expected a duplicate alias error, got {result_sets:?}"),
	};

	assert_eq!(err.fragment.text(), "a", "{err:?}");
	assert_eq!(*err.fragment.column() as usize, rql.rfind("a:").unwrap() + 1, "{err:?}");
}
