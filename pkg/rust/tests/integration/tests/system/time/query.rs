// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::value::value::datetime::DateTime;
use reifydb_codec::{result_set::ResultSet, row::layout::rows_layout};
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_value::{error::ValueError, value::Value};

fn seeded_db() -> TestDb {
	let db = TestDb::builder().mock_time(DateTime::from_millis(0)).seeded(0).memory();
	db.admin("CREATE NAMESPACE st");
	db.admin("CREATE TABLE st::t { id: int32, at: datetime } with { time: event(at) }");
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

#[test]
fn a_projected_time_column_carries_the_declared_populator() {
	let db = seeded_db();
	let result_sets = db.query("FROM st::t | MAP { id, #time, at }");
	let result_set = result_sets.first().expect("no result set");

	let time = result_set_column(&result_set, "time")
		.expect("the column reads")
		.expect("#time did not project as a column");
	let at = result_set_column(&result_set, "at").expect("the column reads").expect("no `at` column");

	assert_eq!(time.len(), 5);
	for i in 0..5 {
		assert_eq!(time[i].clone(), at[i].clone(), "#time[{i}] must equal the declared ts column");
	}
}

#[test]
fn time_is_sortable() {
	let db = seeded_db();
	let result_sets = db.query("FROM st::t | SORT { #time: DESC } | MAP { id }");
	let result_set = result_sets.first().expect("no result set");
	let id = result_set_column(&result_set, "id").expect("the column reads").expect("no `id` column");

	let ids: Vec<Value> = (0..id.len()).map(|i| id[i].clone()).collect();
	assert_eq!(
		ids,
		vec![Value::Int32(5), Value::Int32(4), Value::Int32(3), Value::Int32(2), Value::Int32(1)],
		"SORT {{ #time: DESC }} must order by the event stamp"
	);
}

#[test]
fn the_other_system_columns_remain_reachable() {
	let db = seeded_db();
	let result_sets = db.query("FROM st::t | MAP { #rownum, #time }");
	let result_set = result_sets.first().expect("no result set");

	for name in ["rownum", "time"] {
		let col = result_set_column(&result_set, name)
			.expect("the column reads")
			.unwrap_or_else(|| panic!("{name} missing"));
		assert_eq!(col.len(), 5, "{name} must carry one entry per row");
	}
}

fn result_set_column(result_set: &ResultSet, name: &str) -> Result<Option<Vec<Value>>, ValueError> {
	let layout = rows_layout(&result_set.layout, &result_set.rows)?;
	let Some(column) = layout.columns().iter().find(|column| column.name == name) else {
		return Ok(None);
	};
	Ok(Some(result_set.rows.iter().map(|row| row.value(column.slot)).collect()))
}
