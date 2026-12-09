// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

// A view column declared `utf8 with { dictionary: ns::d }` must be a full peer of a table dictionary
// column. The source table carries no dictionary, so the sink is the only thing that can intern:
// resolving existing ids instead would materialize nothing, and no decode would return integers.

use reifydb_value::value::system_columns::column_view;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use arrow_array::RecordBatch;
use reifydb_codec::frame::Frame;
use std::thread;

use reifydb::{WithSubsystem, embedded, testing::db::TestDb};
use reifydb_runtime::context::clock::Clock;
use reifydb_value::value::{Value, duration::Duration};

fn make_db() -> TestDb {
	let db = TestDb::from(embedded::memory().with_flow(|f| f).build().expect("build memory db"));
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE DICTIONARY app::syms FOR utf8 AS uint32");
	db.admin("CREATE TABLE app::src { id: int32, sym: utf8 }");
	db.admin(
		"CREATE DEFERRED VIEW app::v { id: int32, sym: utf8 with { dictionary: app::syms } } AS { FROM app::src | map { id, sym } }",
	);
	db
}

fn read_syms(db: &TestDb) -> Vec<(i32, String)> {
	let Ok(frames) = db.try_query("FROM app::v") else {
		return vec![];
	};
	let Some(frame) = frames.first() else {
		return vec![];
	};
	let Some(id_col) = frame_column(&frame, "id").expect("id reads") else {
		return vec![];
	};
	let Some(sym_col) = frame_column(&frame, "sym").expect("sym reads") else {
		return vec![];
	};

	let mut out = Vec::new();
	for i in 0..id_col.len() {
		let id = match id_col.get_value(i) {
			Value::Int32(v) => v,
			other => panic!("expected Int32 id, got {:?}", other),
		};
		let sym = match sym_col.get_value(i) {
			Value::Utf8(s) => s.to_string(),
			other => panic!(
				"view dictionary column must decode the stored id back to its Utf8 value; got {:?}",
				other
			),
		};
		out.push((id, sym));
	}
	out.sort();
	out
}

fn await_syms(db: &TestDb, expected_rows: usize) -> Vec<(i32, String)> {
	let deadline = Clock::Real.instant() + Duration::from_seconds(10).unwrap().to_std();
	loop {
		let rows = read_syms(db);
		if rows.len() >= expected_rows {
			return rows;
		}
		if Clock::Real.instant() >= deadline {
			return rows;
		}
		thread::sleep(Duration::from_milliseconds(20).unwrap().to_std());
	}
}

#[test]
fn deferred_view_dictionary_column_interns_and_decodes() {
	let db = make_db();

	db.command("INSERT app::src [{ id: 1, sym: 'sol' }, { id: 2, sym: 'usdc' }, { id: 3, sym: 'usdc' }]");

	let rows = await_syms(&db, 3);
	assert_eq!(
		rows,
		vec![(1, "sol".to_string()), (2, "usdc".to_string()), (3, "usdc".to_string())],
		"deferred view with a `utf8 with {{ dictionary }}` column must materialize all rows (sink interns \
		 the values) and decode the stored ids back to strings on query; got {:?}",
		rows
	);
}

#[test]
fn view_interned_value_shares_id_with_table_on_same_dictionary() {
	let db = make_db();

	db.command("INSERT app::src [{ id: 1, sym: 'usdc' }]");
	let view_rows = await_syms(&db, 1);
	assert_eq!(
		view_rows,
		vec![(1, "usdc".to_string())],
		"view must materialize the interned value; got {:?}",
		view_rows
	);

	// The id space is shared across every column referencing the dictionary, so a table column must
	// reuse the id the view already assigned for 'usdc'.
	db.admin("CREATE TABLE app::t { sym: utf8 with { dictionary: app::syms } }");
	db.command("INSERT app::t [{ sym: 'usdc' }]");

	let frames = db.query("FROM app::t");
	let frame = frames.first().expect("table frame");
	let sym_col = frame_column(&frame, "sym").expect("sym reads").expect("sym column");
	assert_eq!(
		sym_col.get_value(0),
		Value::Utf8("usdc".into()),
		"a table dictionary column must decode to the same string the view stored, proving the view and \
		 table share one interned id space"
	);
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
