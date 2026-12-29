// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_value::value::Value;

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE s");
	t.admin("CREATE ENUM s::status { Active, Inactive }");
	t.admin("CREATE TABLE s::e { id: int32, status: s::status }");
	t.command("INSERT s::e [{ id: 1, status: 'inactive' }]");
	t
}

fn status_rows(result_sets: &[ResultSet]) -> Vec<Vec<(String, Value)>> {
	assert_eq!(result_sets.len(), 1, "expected exactly one result set, got {}", result_sets.len());
	let columns: Vec<_> = typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.filter(|(name, _, _)| name.starts_with("status"))
		.collect();
	assert!(!columns.is_empty(), "the status column is missing from {:?}", result_sets[0].layout);
	(0..columns[0].2.len())
		.map(|row| columns.iter().map(|(name, _, values)| (name.clone(), values[row].clone())).collect())
		.collect()
}

#[test]
fn an_optional_enum_column_stores_and_reads_back_a_variant_and_a_none() {
	// Option(s::status) must resolve the enum as s::status does and hold a none, never fail as type not found.
	let t = engine();
	t.admin("CREATE TABLE s::o { id: int32, status: Option(s::status) }");
	t.command("INSERT s::o [{ id: 1, status: 'inactive' }, { id: 2, status: none }]");

	let rows = status_rows(&t.query("FROM s::o | sort { id: ASC }"));

	assert_eq!(rows.len(), 2, "both rows must be stored, got {rows:?}");
	assert_eq!(
		rows[0],
		status_rows(&t.query("FROM s::e"))[0],
		"the variant must read back as it does from a non-optional enum column"
	);
	assert!(
		rows[1].iter().all(|(_, value)| matches!(value, Value::None { .. })),
		"the none row must read back as none in every status column, got {:?}",
		rows[1]
	);
}

#[test]
fn a_none_in_a_non_optional_enum_column_is_rejected_as_a_none_not_a_missing_column() {
	// the tag column is physical, so a none must be refused for being non-optional, never reported as a typo.
	let t = engine();

	let error = t.command_err("INSERT s::e [{ id: 2, status: none }]");

	assert!(!error.contains("column not found"), "a none must not be reported as an unknown column, got {error}");
	assert!(error.contains("non-optional"), "the error must say the column is not optional, got {error}");
}
