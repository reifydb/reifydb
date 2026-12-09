// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{RuntimeConfig, embedded as db_embedded, testing::db::TestDb};
use reifydb_codec::frame::Frame;
use reifydb_codec::frame::{decode::decode_frames, encode::encode_frames, options::EncodeOptions};
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_value::value::{Value, system_columns::SystemColumn};

fn new_db() -> TestDb {
	TestDb::from(
		db_embedded::memory().with_runtime_config(RuntimeConfig::default().seeded(0)).build().expect("build"),
	)
}

fn assert_col_data_eq(idx: usize, name: &str, a: &[Value], b: &[Value]) {
	assert_eq!(
		a.len(),
		b.len(),
		"frame[{idx}] column '{name}': length mismatch (orig={}, decoded={})",
		a.len(),
		b.len()
	);
	for i in 0..a.len() {
		let va = a[i].clone();
		let vb = b[i].clone();
		assert_eq!(va, vb, "frame[{idx}] column '{name}' row {i}: {:?} != {:?}", va, vb);
	}
}

fn assert_frame_eq(idx: usize, a: &Frame, b: &Frame) {
	let (a_columns, b_columns) = (frame_columns(a), frame_columns(b));
	let a_row_numbers = system_column(&a_columns, SystemColumn::RowNumbers);
	let b_row_numbers = system_column(&b_columns, SystemColumn::RowNumbers);
	assert_eq!(
		a_row_numbers.len(),
		b_row_numbers.len(),
		"frame[{idx}]: row_numbers length mismatch (orig={}, decoded={})",
		a_row_numbers.len(),
		b_row_numbers.len()
	);
	for (i, (ra, rb)) in a_row_numbers.iter().zip(b_row_numbers).enumerate() {
		assert_eq!(ra, rb, "frame[{idx}]: row_number[{i}] mismatch");
	}
	assert_eq!(
		system_column(&a_columns, SystemColumn::CreatedAt).len(),
		system_column(&b_columns, SystemColumn::CreatedAt).len(),
		"frame[{idx}]: created_at length mismatch"
	);
	assert_eq!(
		system_column(&a_columns, SystemColumn::UpdatedAt).len(),
		system_column(&b_columns, SystemColumn::UpdatedAt).len(),
		"frame[{idx}]: updated_at length mismatch"
	);
	assert_eq!(a_columns.len(), b_columns.len(), "frame[{idx}]: column count mismatch");
	for ((name_a, ca), (name_b, cb)) in a_columns.iter().zip(&b_columns) {
		assert_eq!(name_a, name_b, "frame[{idx}]: column name mismatch");
		assert_col_data_eq(idx, name_a, ca, cb);
	}
}

fn frame_columns(frame: &Frame) -> Vec<(String, Vec<Value>)> {
	let layout = rows_layout(&frame.layout, &frame.rows).expect("the frame layout reads");
	layout.columns()
		.iter()
		.map(|column| (column.name.clone(), frame.rows.iter().map(|row| row.value(column.slot)).collect()))
		.collect()
}

fn system_column(columns: &[(String, Vec<Value>)], system: SystemColumn) -> &[Value] {
	columns.iter().find(|(name, _)| name == system.name()).map(|(_, values)| values.as_slice()).unwrap_or(&[])
}

fn assert_rbcf_round_trip(frames: &[Frame]) {
	let encoded = encode_frames(frames, &EncodeOptions::default()).expect("encode failed");
	let decoded = decode_frames(&encoded).expect("decode failed");
	assert_eq!(decoded.len(), frames.len(), "frame count mismatch");
	for (i, (orig, dec)) in frames.iter().zip(decoded.iter()).enumerate() {
		assert_frame_eq(i, orig, dec);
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
	let frames = db.query("FROM wf::t | SORT { id: DESC } | TAKE 1");
	assert_eq!(frames.len(), 1);
	assert_rbcf_round_trip(&frames);
}

/// The in-process SDK's `query` returns only the first statement's frame, so the multi-frame buffer
/// the gRPC path yields for a multi-statement RQL is spliced by hand here.
fn collect_frames(db: &TestDb, statements: &[&str]) -> Vec<Frame> {
	let mut out = Vec::with_capacity(statements.len());
	for rql in statements {
		let mut frames = db.query(rql);
		assert!(!frames.is_empty(), "statement returned no frame: {rql}");
		out.push(frames.swap_remove(0));
	}
	out
}

#[test]
fn multi_statement_two_sort_take_round_trips() {
	let db = new_db();
	seed_table(&db);
	let frames = collect_frames(
		&db,
		&["FROM wf::t | SORT { id: DESC } | TAKE 1", "FROM wf::t | SORT { id: ASC } | TAKE 1"],
	);
	assert_eq!(frames.len(), 2);
	assert_rbcf_round_trip(&frames);
}

#[test]
fn multi_statement_sort_take_then_aggregate_round_trips() {
	let db = new_db();
	seed_table(&db);
	let frames = collect_frames(
		&db,
		&[
			"FROM wf::t | SORT { id: DESC } | TAKE 1",
			"FROM wf::t | AGGREGATE { c: math::count(id) } BY { name }",
		],
	);
	assert_eq!(frames.len(), 2);
	assert_rbcf_round_trip(&frames);
}

#[test]
fn multi_statement_aggregate_then_sort_take_round_trips() {
	let db = new_db();
	seed_table(&db);
	let frames = collect_frames(
		&db,
		&[
			"FROM wf::t | AGGREGATE { c: math::count(id) } BY { name }",
			"FROM wf::t | SORT { id: DESC } | TAKE 1",
		],
	);
	assert_eq!(frames.len(), 2);
	assert_rbcf_round_trip(&frames);
}

#[test]
fn multi_statement_take_take_round_trips() {
	// The no-sort baseline, so a regression in the take-only path is caught too.
	let db = new_db();
	seed_table(&db);
	let frames = collect_frames(&db, &["FROM wf::t | TAKE 1", "FROM wf::t | TAKE 1"]);
	assert_eq!(frames.len(), 2);
	assert_rbcf_round_trip(&frames);
}

#[test]
fn multi_statement_filter_take_filter_take_round_trips() {
	let db = new_db();
	seed_table(&db);
	let frames = collect_frames(
		&db,
		&["FROM wf::t | FILTER { id > 0 } | TAKE 1", "FROM wf::t | FILTER { id > 0 } | TAKE 1"],
	);
	assert_eq!(frames.len(), 2);
	assert_rbcf_round_trip(&frames);
}

#[test]
fn handler_shape_three_frames_round_trips() {
	let db = new_db();
	seed_table(&db);
	let frames = collect_frames(
		&db,
		&[
			"FROM wf::t | SORT { id: DESC } | TAKE 1",
			"FROM wf::t | AGGREGATE { c: math::count(id) } BY { name }",
			"FROM wf::t | SORT { id: ASC } | TAKE 1",
		],
	);
	assert_eq!(frames.len(), 3);
	assert_rbcf_round_trip(&frames);
}
