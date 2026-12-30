// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_model::interface::catalog::config::ConfigKey;
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

fn column_type(result_sets: &[ResultSet], name: &str) -> TypeSpec {
	assert_eq!(result_sets.len(), 1, "expected exactly one result set, got {}", result_sets.len());
	let (_, value_type, _) = typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == name)
		.unwrap_or_else(|| panic!("column {name} missing from {:?}", result_sets[0].layout));
	TypeSpec {
		value_type: value_type.value_type,
		optional: value_type.optional,
	}
}

fn rows(result_sets: &[ResultSet], names: &[&str]) -> Vec<Vec<Value>> {
	let mut out = Vec::new();
	for result_set in result_sets {
		let typed = typed_columns(&result_set.layout, &result_set.rows);
		let columns: Vec<&Vec<Value>> = names
			.iter()
			.map(|name| {
				let (_, _, values) = typed
					.iter()
					.find(|(column, _, _)| column == name)
					.unwrap_or_else(|| panic!("no column {name} in\n{result_set}"));
				values
			})
			.collect();
		let row_count = columns.first().map(|c| c.len()).unwrap_or(0);
		out.extend((0..row_count).map(|row| columns.iter().map(|c| c[row].clone()).collect()));
	}
	out
}

fn optional_int32() -> TypeSpec {
	TypeSpec::optional(ValueType::Int32)
}

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::l { k: int32, v: int32 }");
	t.admin("CREATE TABLE test::r { k: int32, w: int32 }");
	t
}

#[test]
fn a_left_join_that_matches_nothing_keeps_the_declared_type_of_the_right_columns() {
	// Every right cell is none, so a type read off the values reports Option(bool) instead of int32.
	let t = engine();
	t.command("INSERT test::l [{ k: 1, v: 10 }, { k: 2, v: 20 }]");
	t.command("INSERT test::r [{ k: 8, w: 80 }]");

	let result_sets = t.query("FROM test::l LEFT JOIN { FROM test::r } AS r USING (k, r.k)");

	assert_eq!(rows(&result_sets, &["v"]).len(), 2, "a left join keeps every left row:\n{}", result_sets[0]);
	assert_eq!(column_type(&result_sets, "r_k"), optional_int32());
	assert_eq!(column_type(&result_sets, "r_w"), optional_int32());
	assert_eq!(column_type(&result_sets, "k"), TypeSpec::bare(ValueType::Int32));
	assert_eq!(column_type(&result_sets, "v"), TypeSpec::bare(ValueType::Int32));
}

#[test]
fn a_left_join_types_the_missing_right_cell_as_an_int32_none() {
	// A left join that loses the right column type would hand back an untyped none for the unmatched row.
	let t = engine();
	t.command("INSERT test::l [{ k: 1, v: 10 }, { k: 2, v: 20 }]");
	t.command("INSERT test::r [{ k: 2, w: 80 }]");

	let result_sets = t.query("FROM test::l LEFT JOIN { FROM test::r } AS r USING (k, r.k)");

	assert_eq!(
		column_type(&result_sets, "r_w"),
		optional_int32(),
		"an unmatched left row makes the right column optional"
	);
	let (_, _, values) = typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == "r_w")
		.expect("r_w is in the join output");
	let nones = values
		.iter()
		.filter(|value| {
			matches!(
				value,
				Value::None {
					inner: ValueType::Int32
				}
			)
		})
		.count();
	assert_eq!(nones, 1, "exactly one left row has no match:\n{}", result_sets[0]);
}

#[test]
fn a_join_keeps_an_all_valid_optional_column_optional() {
	// Every bit is valid, so a type read off the values narrows Option(int32) to int32 and drops none.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::l { k: int32, v: Option(int32) }");
	t.admin("CREATE TABLE test::r { k: int32, w: Option(int32) }");
	t.command("INSERT test::l [{ k: 1, v: 10 }]");
	t.command("INSERT test::r [{ k: 1, w: 70 }]");

	let result_sets = t.query("FROM test::l INNER JOIN { FROM test::r } AS r USING (k, r.k)");

	assert_eq!(rows(&result_sets, &["v", "r_w"]), vec![vec![Value::Int32(10), Value::Int32(70)]]);
	assert_eq!(column_type(&result_sets, "v"), optional_int32(), "the left side is carried, not rebuilt");
	assert_eq!(column_type(&result_sets, "r_w"), optional_int32(), "the right side is carried, not rebuilt");
}

#[test]
fn a_hash_join_output_spanning_several_probe_batches_keeps_every_matched_row() {
	// An output batch fills from several probe batches, so reading only the last one loses earlier rows.
	let t = engine();
	t.set_config(ConfigKey::QueryRowBatchSize, Value::Uint16(2));
	t.command(
		"INSERT test::l [{ k: 1, v: 10 }, { k: 2, v: 20 }, { k: 3, v: 30 }, { k: 4, v: 40 }, { k: 5, v: \
		 50 }, { k: 6, v: 60 }]",
	);
	t.command("INSERT test::r [{ k: 2, w: 200 }, { k: 4, w: 400 }, { k: 6, w: 600 }]");

	let result_sets = t.query("FROM test::l INNER JOIN { FROM test::r } AS r USING (k, r.k)");

	let mut matched = rows(&result_sets, &["k", "v", "r_w"]);
	matched.sort_by_key(|row| format!("{:?}", row[0]));
	assert_eq!(
		matched,
		vec![
			vec![Value::Int32(2), Value::Int32(20), Value::Int32(200)],
			vec![Value::Int32(4), Value::Int32(40), Value::Int32(400)],
			vec![Value::Int32(6), Value::Int32(60), Value::Int32(600)],
		]
	);
}

#[test]
fn a_natural_left_join_that_matches_nothing_keeps_the_declared_type_of_the_right_columns() {
	// The natural join builds its output on its own path, so it can lose a type the hash join keeps.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::nl { s: int32, a: int32 }");
	t.admin("CREATE TABLE test::nr { s: int32, b: int32 }");
	t.command("INSERT test::nl [{ s: 1, a: 10 }]");
	t.command("INSERT test::nr [{ s: 8, b: 80 }]");

	let result_sets = t.query("FROM test::nl NATURAL LEFT JOIN { FROM test::nr } AS r");

	assert_eq!(rows(&result_sets, &["a"]).len(), 1, "a left join keeps every left row:\n{}", result_sets[0]);
	assert_eq!(column_type(&result_sets, "r_b"), optional_int32());
	assert_eq!(column_type(&result_sets, "a"), TypeSpec::bare(ValueType::Int32));
}
