// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! `#time` is a per-row stamp carried beside the rows, so every node that permutes or truncates
//! rows must move it in lockstep, and nothing in the type system enforces that. It breaks two ways:
//! a length that no longer matches the row count (loud), and a right length with shuffled entries.

use reifydb_value::value::system_columns::column_view;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use reifydb_routine_abi::value_call::collect_batch;
use arrow_array::RecordBatch;
use reifydb::{RuntimeConfig, embedded as db_embedded, testing::db::TestDb};
use reifydb_codec::frame::Frame;
use reifydb_value::{
	params::Params,
	value::{Value, identity::IdentityId, system_columns::time},
};

fn seeded_db() -> TestDb {
	let db = TestDb::from(
		db_embedded::memory().with_runtime_config(RuntimeConfig::default().seeded(0)).build().expect("build"),
	);
	db.admin("CREATE NAMESPACE st");
	db.admin("CREATE TABLE st::t { id: int32, at: datetime } with { time: event(at) }");
	// Inserted in neither id nor at order, so every ordering below is a real permutation. Rows that
	// arrive already sorted would let an unpermuted #time vector pass by coincidence.
	db.command(
		r#"INSERT st::t [
			{ id: 5, at: "2026-01-01T00:00:05Z" },
			{ id: 3, at: "2026-01-01T00:00:03Z" },
			{ id: 1, at: "2026-01-01T00:00:01Z" },
			{ id: 4, at: "2026-01-01T00:00:04Z" },
			{ id: 2, at: "2026-01-01T00:00:02Z" }
		]"#,
	);
	db
}

fn query_internal(db: &TestDb, rql: &str) -> Vec<Frame> {
	let result = db.engine().begin_query(IdentityId::root()).expect("begin query").rql(rql, Params::None);
	if let Some(e) = result.error {
		panic!("internal query failed: {e:?}\nrql: {rql}")
	}
	result.frames
}

/// `#time` is populated from `at`, so the two must agree row for row no matter how the rows were
/// reordered or trimmed on the way out.
fn assert_time_tracks_its_row(db: &TestDb, rql: &str, expected_rows: usize) {
	let frames = query_internal(db, rql);
	let frame = frames.first().unwrap_or_else(|| panic!("{rql}: no frame"));
	let at = frame_column(&frame, "at").expect("the column reads").unwrap_or_else(|| panic!("{rql}: no `at` column"));
	let stamps = time(&*Box::leak(Box::new(batch_from_frame(&frame)))).expect("#time reads");

	assert_eq!(at.len(), expected_rows, "{rql}: unexpected row count");
	assert_eq!(
		stamps.len(),
		expected_rows,
		"{rql}: #time holds {} stamps for {expected_rows} rows - it was not trimmed with the rows",
		stamps.len()
	);
	for (i, &stamp) in stamps.iter().enumerate().take(expected_rows) {
		assert_eq!(
			Value::DateTime(stamp),
			at.get_value(i),
			"{rql}: #time[{i}] carries another row's stamp - it was not permuted with the rows",
		);
	}
}

#[test]
fn a_sort_carries_time_with_its_row() {
	// A sort with no limit permutes in place; leave #time in input order and every column moves
	// under it, so row 0 reports the stamp of whichever row was scanned first.
	let db = seeded_db();
	assert_time_tracks_its_row(&db, "FROM st::t | SORT { at: DESC }", 5);
	assert_time_tracks_its_row(&db, "FROM st::t | SORT { id: ASC }", 5);
}

#[test]
fn a_sorted_take_trims_and_permutes_time_with_its_rows() {
	// Sort followed by take both trims and reorders; an untrimmed #time keeps all five stamps for
	// a three row frame, which surfaces downstream as a codec decode failure rather than as
	// anything legible.
	let db = seeded_db();
	assert_time_tracks_its_row(&db, "FROM st::t | SORT { at: DESC } | TAKE 3", 3);
	assert_time_tracks_its_row(&db, "FROM st::t | SORT { id: ASC } | TAKE 2", 2);
	// Taking everything routes through top-k's other arm (row_count <= limit), which sorts in
	// place instead of going through the heap and is a separate copy of the same reorder.
	assert_time_tracks_its_row(&db, "FROM st::t | SORT { at: ASC } | TAKE 5", 5);
}

fn batch_from_frame(frame: &Frame) -> RecordBatch {
	collect_batch(&frame.layout, &frame.rows).unwrap()
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
