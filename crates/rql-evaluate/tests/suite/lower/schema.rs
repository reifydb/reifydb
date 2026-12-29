// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_rql_expression::identifier::ColumnObject;
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::lower::common::{Env, Recorded, access, batch, col, column, frag, result_set, rows, strings};

#[test]
fn a_duplicate_column_name_reads_the_first_match() {
	// Reading a later duplicate would silently filter on the wrong column after a join or extend.
	let mut recorded = Recorded::inline(&[
		"\"a\" FieldType { value_type: Int32, optional: false, bytes_max: None, dictionary_id: None, sumtype: None } [\"1\", \"2\"]",
	]);
	let env = Env::new();
	let input = batch(vec![
		col("a", ValueType::Int32, vec![Value::Int32(1), Value::Int32(2)]),
		col("a", ValueType::Int32, vec![Value::Int32(10), Value::Int32(20)]),
	]);

	let lowered = env.lowered(&column("a"), input.clone()).unwrap();
	let old = recorded.old(&env, &column("a"), input).unwrap();

	assert_eq!(strings(&lowered), vec!["1", "2"]);
	assert_eq!(lowered, old);
}

#[test]
fn a_system_column_is_read_with_its_hash_and_named_without_it() {
	// The result must carry the plain name, otherwise every client sees a renamed column.
	let mut recorded = Recorded::inline(&[
		"\"rownum\" FieldType { value_type: Uint64, optional: false, bytes_max: None, dictionary_id: None, sumtype: None } [\"7\", \"8\"]",
	]);
	let env = Env::new();
	let input = batch(vec![
		col("#rownum", ValueType::Uint64, vec![Value::Uint64(7), Value::Uint64(8)]),
		col("a", ValueType::Int32, vec![Value::Int32(1), Value::Int32(2)]),
	]);

	let lowered = env.lowered(&column("#rownum"), input.clone()).unwrap();
	let old = recorded.old(&env, &column("#rownum"), input).unwrap();

	assert_eq!(strings(&lowered), vec!["7", "8"]);
	assert_eq!(lowered.0, "rownum");
	assert_eq!(lowered, old);
}

#[test]
fn a_column_name_that_names_a_one_row_result_set_variable_is_not_found() {
	// Rows are not a value, so a one-row result set must not stand in for a missing column.
	let mut recorded = Recorded::inline(&["QUERY_001 \"x\" column not found []"]);
	let mut symbols = SymbolTable::new();
	symbols.set(
		"x".to_string(),
		result_set(&[("x", TypeSpec::bare(ValueType::Int32))], vec![vec![Value::int32(7)]]),
		false,
	)
	.unwrap();
	let env = Env::with_symbols(symbols);

	let lowered = env.lowered(&column("x"), rows(3)).unwrap_err();
	let old = recorded.old(&env, &column("x"), rows(3)).unwrap_err();

	assert_eq!(lowered.code, "QUERY_001");
	assert_eq!(lowered.code, old.code);
	assert_eq!(lowered.fragment.text(), old.fragment.text());
}

#[test]
fn a_column_name_that_names_a_result_set_of_two_rows_is_not_found() {
	// A result set with more than one row is no value, so it must not stand in for a missing column.
	let mut recorded = Recorded::inline(&["QUERY_001 \"x\" column not found []"]);
	let mut symbols = SymbolTable::new();
	symbols.set(
		"x".to_string(),
		result_set(
			&[("x", TypeSpec::bare(ValueType::Int32))],
			vec![vec![Value::int32(7)], vec![Value::int32(8)]],
		),
		false,
	)
	.unwrap();
	let env = Env::with_symbols(symbols);

	let lowered = env.lowered(&column("x"), rows(3)).unwrap_err();
	let old = recorded.old(&env, &column("x"), rows(3)).unwrap_err();

	assert_eq!(lowered.code, "QUERY_001");
	assert_eq!(lowered.code, old.code);
	assert_eq!(lowered.fragment.text(), old.fragment.text());
}

#[test]
fn a_qualified_access_reads_the_dotted_name_or_the_bare_name() {
	// The bare name rule is what lets t.a find a column the scan named plain a.
	let mut recorded = Recorded::inline(&[
		"\"a\" FieldType { value_type: Int32, optional: false, bytes_max: None, dictionary_id: None, sumtype: None } [\"6\"]",
	]);
	let env = Env::new();
	let qualified = || ColumnObject::Qualified {
		namespace: frag("ns"),
		name: frag("t"),
	};

	let dotted = batch(vec![
		col("t.a", ValueType::Int32, vec![Value::Int32(1)]),
		col("a", ValueType::Int32, vec![Value::Int32(2)]),
	]);
	assert_eq!(strings(&env.lowered(&access(qualified(), "a"), dotted).unwrap()), vec!["1"]);

	let bare = batch(vec![
		col("b", ValueType::Int32, vec![Value::Int32(5)]),
		col("a", ValueType::Int32, vec![Value::Int32(6)]),
	]);
	let lowered = env.lowered(&access(qualified(), "a"), bare.clone()).unwrap();
	assert_eq!(strings(&lowered), vec!["6"]);
	assert_eq!(lowered, recorded.old(&env, &access(qualified(), "a"), bare).unwrap());
}

#[test]
fn a_qualified_access_skips_system_columns_but_keeps_their_index() {
	// The index must count the system columns it skips, or the lowered column points one slot early.
	let mut recorded = Recorded::inline(&[
		"\"t.a\" FieldType { value_type: Int32, optional: false, bytes_max: None, dictionary_id: None, sumtype: None } [\"3\"]",
	]);
	let env = Env::new();
	let input = batch(vec![
		col("#rownum", ValueType::Uint64, vec![Value::Uint64(9)]),
		col("t.a", ValueType::Int32, vec![Value::Int32(3)]),
	]);
	let expr = access(ColumnObject::Alias(frag("t")), "a");

	let lowered = env.lowered(&expr, input.clone()).unwrap();

	assert_eq!(strings(&lowered), vec!["3"]);
	assert_eq!(lowered, recorded.old(&env, &expr, input).unwrap());
}

#[test]
fn a_missed_access_reports_column_not_found_with_the_dotted_text() {
	// The error must name t.a, not a, or the user cannot tell which source was searched.
	let mut recorded = Recorded::inline(&["QUERY_001 \"t.a\" column not found []"]);
	let env = Env::new();
	let expr = access(ColumnObject::Alias(frag("t")), "a");

	let lowered = env.lowered(&expr, batch(vec![col("a", ValueType::Int32, vec![Value::Int32(1)])])).unwrap_err();
	let old =
		recorded.old(&env, &expr, batch(vec![col("a", ValueType::Int32, vec![Value::Int32(1)])])).unwrap_err();

	assert_eq!(lowered.code, "QUERY_001");
	assert_eq!(lowered.fragment.text(), "t.a");
	assert_eq!(lowered.code, old.code);
	assert_eq!(lowered.fragment.text(), old.fragment.text());
}

#[test]
fn test_column_not_found_returns_correct_row_count() {
	// A missing column must be an error, otherwise a typo silently evaluates to none in every row.
	let env = Env::new();
	let input = batch(vec![col(
		"existing_col",
		ValueType::Int32,
		vec![Value::Int32(1), Value::Int32(2), Value::Int32(3), Value::Int32(4), Value::Int32(5)],
	)]);

	let Err(err) = env.lowered(&column("nonexistent_col"), input) else {
		panic!("a missing column must be an error, not a column of none");
	};

	assert_eq!(err.code, "QUERY_001", "a missing column must report column not found: {err:?}");
	assert_eq!(err.fragment.text(), "nonexistent_col", "the error must name the missing column: {err:?}");
}
