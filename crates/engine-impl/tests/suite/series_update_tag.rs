// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_value::{
	error::Diagnostic,
	params::Params,
	value::{Value, enum_variant::EnumVariant, value_type::interned::Interned},
};

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE s");
	t.admin("CREATE ENUM s::status { Active, Inactive }");
	t.admin("CREATE SERIES s::m { ts: datetime, val: int32 } WITH { key: ts, tag: s::status }");
	t.command("INSERT s::m [{ ts: cast('2024-01-01T00:00:00Z', datetime), val: 1, tag: 1 }]");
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

fn assert_tag_update_refused(t: &TestEngine, rql: &str, value: &str) {
	let err = match command(t, rql) {
		Err(err) => err,
		Ok(result_sets) => panic!("expected the tag update to be refused, got {result_sets:?}\nrql: {rql}"),
	};
	assert_eq!(err.code, "UPDATE_004", "{rql}: {err:?}");
	assert!(err.message.contains("tag"), "the error must name the tag column: {err:?}");
	assert!(err.message.contains("s::m"), "the error must name the series: {err:?}");
	assert_eq!(err.fragment.text(), value, "{rql}: the error must point at the assigned value");
	assert_eq!(
		column_values(&t.query("FROM s::m"), "tag"),
		vec![Value::Enum(EnumVariant::new(Interned::of("s::status".to_string()), "inactive"))],
		"{rql}"
	);
	assert_eq!(column_values(&t.query("FROM s::m"), "val"), vec![Value::Int32(1)], "{rql}");
}

#[test]
fn updating_the_tag_of_a_series_row_is_an_error_on_the_assigned_value() {
	// The tag is part of the row key, so a changed tag would address no row and update nothing.
	let t = engine();

	assert_tag_update_refused(&t, "UPDATE s::m { tag: 0 } FILTER { val == 1 }", "0");
}

#[test]
fn updating_the_tag_to_its_current_value_is_the_same_error() {
	// The check must not depend on row data, or an update of the same tag still reports updated 0.
	let t = engine();

	assert_tag_update_refused(&t, "UPDATE s::m { tag: 1 } FILTER { val == 1 }", "1");
}

#[test]
fn updating_the_tag_by_name_is_the_tag_error() {
	// A name is how users write a tag, so it must get the tag error instead of a lookup failure.
	let t = engine();

	assert_tag_update_refused(&t, "UPDATE s::m { tag: 'inactive' } FILTER { val == 1 }", "inactive");
}

#[test]
fn updating_the_tag_together_with_another_column_changes_neither() {
	// A refused tag must fail the whole statement, never apply the other assignment.
	let t = engine();

	assert_tag_update_refused(&t, "UPDATE s::m { val: 5, tag: 0 } FILTER { val == 1 }", "0");
}

#[test]
fn updating_another_column_of_a_tagged_series_updates_the_row_and_keeps_its_tag() {
	// Refusing tag updates must not refuse updates of the other columns of a tagged series.
	let t = engine();

	let result_sets = command(&t, "UPDATE s::m { val: 5 } FILTER { val == 1 }").unwrap_or_else(|e| panic!("{e:?}"));

	assert_eq!(column_values(&result_sets, "updated"), vec![Value::Uint64(1)]);
	assert_eq!(column_values(&t.query("FROM s::m"), "val"), vec![Value::Int32(5)]);
	assert_eq!(
		column_values(&t.query("FROM s::m"), "tag"),
		vec![Value::Enum(EnumVariant::new(Interned::of("s::status".to_string()), "inactive"))]
	);
}
