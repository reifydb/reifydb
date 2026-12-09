// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::system_columns::column_view;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use arrow_array::RecordBatch;
use reifydb_codec::frame::Frame;
use reifydb::{RuntimeConfig, embedded as db_embedded, testing::db::TestDb};
use reifydb_value::value::Value;

fn db() -> TestDb {
	let db = TestDb::from(
		db_embedded::memory().with_runtime_config(RuntimeConfig::default().seeded(0)).build().expect("build"),
	);
	db.admin("CREATE NAMESPACE st");
	db
}

#[track_caller]
fn single(db: &TestDb, rql: &str, column: &str) -> Value {
	let frames = db.query(rql);
	let frame = frames.first().unwrap_or_else(|| panic!("{rql}: no frame"));
	let col = frame_column(&frame, column).expect("the column reads").unwrap_or_else(|| panic!("{rql}: no `{column}`"));
	assert_eq!(col.len(), 1, "{rql}: expected exactly one row");
	col.get_value(0)
}

#[test]
fn an_update_on_a_processing_time_object_carries_time_forward() {
	let db = db();
	db.admin("CREATE TABLE st::t { id: int32, n: int32 } with { time: processing }");
	db.command("INSERT st::t [{ id: 1, n: 10 }]");

	let before = single(&db, "FROM st::t | MAP { #time }", "time");
	let created_before = single(&db, "FROM st::t | MAP { #created_at }", "created_at");

	db.command("UPDATE st::t { n: 20 } FILTER { id == 1 }");

	assert_eq!(single(&db, "FROM st::t | MAP { n }", "n"), Value::Int32(20), "the update must have applied");
	assert_eq!(
		single(&db, "FROM st::t | MAP { #time }", "time"),
		before,
		"#time records when the event arrived; rewriting a row in place is not a new arrival"
	);
	assert_eq!(
		single(&db, "FROM st::t | MAP { #created_at }", "created_at"),
		created_before,
		"created_at must still be preserved across the update"
	);
}

#[test]
fn an_update_that_leaves_the_populator_alone_leaves_time_alone() {
	let db = db();
	db.admin("CREATE TABLE st::e { id: int32, at: datetime, n: int32 } with { time: event(at) }");
	db.command(r#"INSERT st::e [{ id: 1, at: "2026-01-01T00:00:01Z", n: 10 }]"#);

	let before = single(&db, "FROM st::e | MAP { #time }", "time");
	db.command("UPDATE st::e { n: 20 } FILTER { id == 1 }");

	assert_eq!(single(&db, "FROM st::e | MAP { #time }", "time"), before);
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
