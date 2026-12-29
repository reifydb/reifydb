// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::value::value::datetime::DateTime;
use reifydb_codec::{
	result_set::{ResultSet, decode::decode_result_sets, encode::encode_result_sets, options::EncodeOptions},
	row::layout::rows_layout,
};
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_value::value::{Value, system_columns::SystemColumn};

fn new_db() -> TestDb {
	TestDb::builder().mock_time(DateTime::from_millis(0)).seeded(0).memory()
}

fn assert_col_data_eq(idx: usize, name: &str, a: &[Value], b: &[Value]) {
	assert_eq!(
		a.len(),
		b.len(),
		"result_set[{idx}] column '{name}': length mismatch (orig={}, decoded={})",
		a.len(),
		b.len()
	);
	for i in 0..a.len() {
		let va = a[i].clone();
		let vb = b[i].clone();
		assert_eq!(va, vb, "result_set[{idx}] column '{name}' row {i}: {:?} != {:?}", va, vb);
	}
}

fn assert_result_set_eq(idx: usize, a: &ResultSet, b: &ResultSet) {
	let (a_columns, b_columns) = (result_set_columns(a), result_set_columns(b));
	let a_row_numbers = system_column(&a_columns, SystemColumn::RowNumbers);
	let b_row_numbers = system_column(&b_columns, SystemColumn::RowNumbers);
	assert_eq!(
		a_row_numbers.len(),
		b_row_numbers.len(),
		"result_set[{idx}]: row_numbers length mismatch (orig={}, decoded={})",
		a_row_numbers.len(),
		b_row_numbers.len()
	);
	for (i, (ra, rb)) in a_row_numbers.iter().zip(b_row_numbers).enumerate() {
		assert_eq!(ra, rb, "result_set[{idx}]: row_number[{i}] mismatch");
	}
	assert_eq!(a_columns.len(), b_columns.len(), "result_set[{idx}]: column count mismatch");
	for ((name_a, ca), (name_b, cb)) in a_columns.iter().zip(&b_columns) {
		assert_eq!(name_a, name_b, "result_set[{idx}]: column name mismatch");
		assert_col_data_eq(idx, name_a, ca, cb);
	}
}

fn result_set_columns(result_set: &ResultSet) -> Vec<(String, Vec<Value>)> {
	let layout = rows_layout(&result_set.layout, &result_set.rows).expect("the result set layout reads");
	layout.columns()
		.iter()
		.map(|column| (column.name.clone(), result_set.rows.iter().map(|row| row.value(column.slot)).collect()))
		.collect()
}

fn system_column(columns: &[(String, Vec<Value>)], system: SystemColumn) -> &[Value] {
	columns.iter().find(|(name, _)| name == system.name()).map(|(_, values)| values.as_slice()).unwrap_or(&[])
}

fn assert_rbcf_round_trip(result_sets: &[ResultSet]) {
	let encoded = encode_result_sets(result_sets, &EncodeOptions::default()).expect("encode failed");
	let decoded = decode_result_sets(&encoded).expect("decode failed");
	assert_eq!(decoded.len(), result_sets.len(), "result set count mismatch");
	for (i, (orig, dec)) in result_sets.iter().zip(decoded.iter()).enumerate() {
		assert_result_set_eq(i, orig, dec);
	}
}

fn seed_table(db: &TestDb) {
	db.admin("CREATE NAMESPACE wf");
	db.admin("CREATE TABLE wf::t { id: int32, name: utf8, v: int32 }");
	db.command(
		r#"INSERT wf::t [
			{ id: 1, name: 'alpha',   v: 100 },
			{ id: 2, name: 'bravo',   v: 200 },
			{ id: 3, name: 'charlie', v: 300 },
			{ id: 4, name: 'delta',   v: 400 },
			{ id: 5, name: 'echo',    v: 500 }
		]"#,
	);
}

#[test]
fn single_statement_sort_take_round_trips() {
	let db = new_db();
	seed_table(&db);
	let result_sets = db.query("FROM wf::t | SORT { id: DESC } | TAKE 1");
	assert_eq!(result_sets.len(), 1);
	assert_rbcf_round_trip(&result_sets);
}

/// The in-process SDK's `query` returns only the first statement's result set, so the multi-result set buffer
/// the gRPC path yields for a multi-statement RQL is spliced by hand here.
fn collect_result_sets(db: &TestDb, statements: &[&str]) -> Vec<ResultSet> {
	let mut out = Vec::with_capacity(statements.len());
	for rql in statements {
		let mut result_sets = db.query(rql);
		assert!(!result_sets.is_empty(), "statement returned no result set: {rql}");
		out.push(result_sets.swap_remove(0));
	}
	out
}

#[test]
fn multi_statement_two_sort_take_round_trips() {
	let db = new_db();
	seed_table(&db);
	let result_sets = collect_result_sets(
		&db,
		&["FROM wf::t | SORT { id: DESC } | TAKE 1", "FROM wf::t | SORT { id: ASC } | TAKE 1"],
	);
	assert_eq!(result_sets.len(), 2);
	assert_rbcf_round_trip(&result_sets);
}

#[test]
fn multi_statement_sort_take_then_aggregate_round_trips() {
	let db = new_db();
	seed_table(&db);
	let result_sets = collect_result_sets(
		&db,
		&[
			"FROM wf::t | SORT { id: DESC } | TAKE 1",
			"FROM wf::t | AGGREGATE { c: math::count(id) } BY { name }",
		],
	);
	assert_eq!(result_sets.len(), 2);
	assert_rbcf_round_trip(&result_sets);
}

#[test]
fn multi_statement_aggregate_then_sort_take_round_trips() {
	let db = new_db();
	seed_table(&db);
	let result_sets = collect_result_sets(
		&db,
		&[
			"FROM wf::t | AGGREGATE { c: math::count(id) } BY { name }",
			"FROM wf::t | SORT { id: DESC } | TAKE 1",
		],
	);
	assert_eq!(result_sets.len(), 2);
	assert_rbcf_round_trip(&result_sets);
}

#[test]
fn multi_statement_take_take_round_trips() {
	// The no-sort baseline, so a regression in the take-only path is caught too.
	let db = new_db();
	seed_table(&db);
	let result_sets = collect_result_sets(&db, &["FROM wf::t | TAKE 1", "FROM wf::t | TAKE 1"]);
	assert_eq!(result_sets.len(), 2);
	assert_rbcf_round_trip(&result_sets);
}

#[test]
fn multi_statement_filter_take_filter_take_round_trips() {
	let db = new_db();
	seed_table(&db);
	let result_sets = collect_result_sets(
		&db,
		&["FROM wf::t | FILTER { id > 0 } | TAKE 1", "FROM wf::t | FILTER { id > 0 } | TAKE 1"],
	);
	assert_eq!(result_sets.len(), 2);
	assert_rbcf_round_trip(&result_sets);
}

#[test]
fn handler_shape_three_result_sets_round_trips() {
	let db = new_db();
	seed_table(&db);
	let result_sets = collect_result_sets(
		&db,
		&[
			"FROM wf::t | SORT { id: DESC } | TAKE 1",
			"FROM wf::t | AGGREGATE { c: math::count(id) } BY { name }",
			"FROM wf::t | SORT { id: ASC } | TAKE 1",
		],
	);
	assert_eq!(result_sets.len(), 3);
	assert_rbcf_round_trip(&result_sets);
}
