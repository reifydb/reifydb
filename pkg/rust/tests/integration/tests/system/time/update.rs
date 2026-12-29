// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::value::value::datetime::DateTime;
use reifydb_codec::{result_set::ResultSet, row::layout::rows_layout};
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_value::{error::ValueError, value::Value};

fn db() -> TestDb {
	let db = TestDb::builder().mock_time(DateTime::from_millis(0)).seeded(0).memory();
	db.admin("CREATE NAMESPACE st");
	db
}

#[track_caller]
fn single(db: &TestDb, rql: &str, column: &str) -> Value {
	let result_sets = db.query(rql);
	let result_set = result_sets.first().unwrap_or_else(|| panic!("{rql}: no result set"));
	let col = result_set_column(&result_set, column)
		.expect("the column reads")
		.unwrap_or_else(|| panic!("{rql}: no `{column}`"));
	assert_eq!(col.len(), 1, "{rql}: expected exactly one row");
	col[0].clone()
}

#[test]
fn an_update_on_a_processing_time_object_stamps_the_update_time() {
	let db = db();
	db.admin("CREATE TABLE st::t { id: int32, n: int32 } with { time: processing }");
	db.command("INSERT st::t [{ id: 1, n: 10 }]");

	let before = single(&db, "FROM st::t | MAP { #time }", "time");

	db.mock_clock().advance_millis(60_000);
	db.command("UPDATE st::t { n: 20 } FILTER { id == 1 }");

	assert_eq!(single(&db, "FROM st::t | MAP { n }", "n"), Value::Int32(20), "the update must have applied");
	let after = single(&db, "FROM st::t | MAP { #time }", "time");
	assert_ne!(after, before, "a processing-time update is a new arrival and must move #time");
	assert_eq!(
		after,
		Value::DateTime(DateTime::from_millis(60_000)),
		"#time must be exactly the update clock, never the insert time or a later one"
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

fn result_set_column(result_set: &ResultSet, name: &str) -> Result<Option<Vec<Value>>, ValueError> {
	let layout = rows_layout(&result_set.layout, &result_set.rows)?;
	let Some(column) = layout.columns().iter().find(|column| column.name == name) else {
		return Ok(None);
	};
	Ok(Some(result_set.rows.iter().map(|row| row.value(column.slot)).collect()))
}
