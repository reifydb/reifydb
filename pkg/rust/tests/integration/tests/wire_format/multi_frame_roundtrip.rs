// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::value_call::collect_batch;
use arrow_array::RecordBatch;
use reifydb::{RuntimeConfig, embedded as db_embedded, testing::db::TestDb};
use reifydb_codec::frame::Frame;
use reifydb_codec::frame::{decode::decode_frames, encode::encode_frames, options::EncodeOptions};
use reifydb_value::value::{
	column_view::ColumnView,
	system_columns::{created_at, row_numbers, updated_at},
};

fn new_db() -> TestDb {
	TestDb::from(
		db_embedded::memory().with_runtime_config(RuntimeConfig::default().seeded(0)).build().expect("build"),
	)
}

fn assert_col_data_eq(idx: usize, name: &str, a: &ColumnView, b: &ColumnView) {
	assert_eq!(
		a.len(),
		b.len(),
		"frame[{idx}] column '{name}': length mismatch (orig={}, decoded={})",
		a.len(),
		b.len()
	);
	for i in 0..a.len() {
		let va = a.get_value(i);
		let vb = b.get_value(i);
		assert_eq!(va, vb, "frame[{idx}] column '{name}' row {i}: {:?} != {:?}", va, vb);
	}
}

fn assert_frame_eq(idx: usize, a: &Frame, b: &Frame) {
	let a_row_numbers = row_numbers(&*Box::leak(Box::new(batch_from_frame(&a)))).expect("#rownum reads");
	let b_row_numbers = row_numbers(&*Box::leak(Box::new(batch_from_frame(&b)))).expect("#rownum reads");
	assert_eq!(
		a_row_numbers.len(),
		b_row_numbers.len(),
		"frame[{idx}]: row_numbers length mismatch (orig={}, decoded={})",
		a_row_numbers.len(),
		b_row_numbers.len()
	);
	for (i, (ra, rb)) in a_row_numbers.iter().zip(b_row_numbers).enumerate() {
		assert_eq!(ra.value(), rb.value(), "frame[{idx}]: row_number[{i}] mismatch");
	}
	assert_eq!(
		created_at(&*Box::leak(Box::new(batch_from_frame(&a)))).expect("#created_at reads").len(),
		created_at(&*Box::leak(Box::new(batch_from_frame(&b)))).expect("#created_at reads").len(),
		"frame[{idx}]: created_at length mismatch"
	);
	assert_eq!(
		updated_at(&*Box::leak(Box::new(batch_from_frame(&a)))).expect("#updated_at reads").len(),
		updated_at(&*Box::leak(Box::new(batch_from_frame(&b)))).expect("#updated_at reads").len(),
		"frame[{idx}]: updated_at length mismatch"
	);
	assert_eq!(Box::leak(Box::new(batch_from_frame(&a))).num_columns(), Box::leak(Box::new(batch_from_frame(&b))).num_columns(), "frame[{idx}]: column count mismatch");
	let (a_schema, b_schema) = (Box::leak(Box::new(batch_from_frame(&a))).schema(), Box::leak(Box::new(batch_from_frame(&b))).schema());
	for (i, (fa, fb)) in a_schema.fields().iter().zip(b_schema.fields()).enumerate() {
		assert_eq!(fa.name(), fb.name(), "frame[{idx}]: column name mismatch");
		let ca = ColumnView::try_from((Box::leak(Box::new(batch_from_frame(&a))).column(i), fa.as_ref())).expect("the original column reads");
		let cb = ColumnView::try_from((Box::leak(Box::new(batch_from_frame(&b))).column(i), fb.as_ref())).expect("the decoded column reads");
		assert_col_data_eq(idx, fa.name(), &ca, &cb);
	}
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

fn batch_from_frame(frame: &Frame) -> RecordBatch {
	collect_batch(&frame.layout, &frame.rows).unwrap()
}
