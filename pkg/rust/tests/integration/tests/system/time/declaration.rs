// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::system_columns::column_view;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use arrow_array::RecordBatch;
use reifydb_codec::frame::Frame;
use reifydb::{RuntimeConfig, embedded as db_embedded, testing::db::TestDb};

fn db() -> TestDb {
	let db = TestDb::from(
		db_embedded::memory().with_runtime_config(RuntimeConfig::default().seeded(0)).build().expect("build"),
	);
	db.admin("CREATE NAMESPACE st");
	db
}

#[track_caller]
fn admin_err(db: &TestDb, rql: &str) -> String {
	match db.try_admin(rql) {
		Ok(_) => panic!("{rql}: expected rejection, but it succeeded"),
		Err(err) => format!("{:?}", err),
	}
}

#[test]
fn a_populator_naming_no_column_is_rejected_at_definition_time() {
	let db = db();
	let err = admin_err(&db, "CREATE TABLE st::t { id: int32 } with { time: event(nope) }");
	assert!(err.contains("TIME_003"), "expected TIME_003, got: {err}");
	assert!(err.contains("nope"), "diagnostic must name the missing column: {err}");
}

#[test]
fn a_populator_that_is_not_a_datetime_is_rejected_at_definition_time() {
	let db = db();
	let err = admin_err(&db, "CREATE TABLE st::t { id: int32 } with { time: event(id) }");
	assert!(err.contains("TIME_004"), "expected TIME_004, got: {err}");
}

#[test]
fn a_datetime_populator_is_accepted() {
	let db = db();
	db.admin("CREATE TABLE st::t { id: int32, at: datetime } with { time: event(at) }");
	db.command(r#"INSERT st::t [{ id: 1, at: "2026-01-01T00:00:01Z" }]"#);
	let frames = db.query("FROM st::t | MAP { #time, at }");
	let frame = frames.first().expect("no frame");
	let time = frame_column(&frame, "time").expect("the column reads").expect("no #time");
	let at = frame_column(&frame, "at").expect("the column reads").expect("no at");
	assert_eq!(time.get_value(0), at.get_value(0));
}

#[test]
fn every_source_object_kind_validates_its_populator() {
	let db = db();
	for rql in [
		"CREATE TABLE st::a { id: int32 } with { time: event(nope) }",
		"CREATE SERIES st::b { k: int64, id: int32 } with { key: k, time: event(nope) }",
		"CREATE RINGBUFFER st::c { id: int32 } with { capacity: 8, time: event(nope) }",
		"CREATE QUEUE st::d { id: int32 } with { fifo: {}, time: event(nope) }",
	] {
		let err = admin_err(&db, rql);
		assert!(err.contains("TIME_003"), "{rql}: expected TIME_003, got: {err}");
	}
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
