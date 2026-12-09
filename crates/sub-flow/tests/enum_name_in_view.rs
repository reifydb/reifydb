// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::system_columns::column_view;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use reifydb_routine_abi::value_call::collect_batch;
use arrow_array::RecordBatch;
use reifydb::{WithSubsystem, embedded, testing::db::TestDb};
use reifydb_codec::frame::Frame;
use reifydb_value::value::{Value, duration::Duration};

const TIMEOUT: Duration = Duration::from_seconds_const(10);

fn column_values(frames: &[Frame], name: &str) -> Vec<Value> {
	assert_eq!(frames.len(), 1, "expected exactly one frame, got {}", frames.len());
	let column = frame_column(&frames[0], name)
		.expect("the column reads")
		.unwrap_or_else(|| panic!("the {name} column is missing from {:?}", Box::leak(Box::new(batch_from_frame(&frames[0]))).schema()));
	(0..column.len()).map(|row| column.get_value(row)).collect()
}

fn setup() -> TestDb {
	let db = TestDb::from(embedded::memory().with_flow(|f| f).build().expect("build memory db with flow"));
	db.admin("CREATE NAMESPACE s");
	db.admin("CREATE ENUM s::status { Active, Inactive }");
	db.admin("CREATE TABLE s::t { a: int32 }");
	db.admin("CREATE TABLE s::e { id: int32, status: s::status }");
	db
}

#[test]
fn a_deferred_view_filtering_an_enum_column_by_variant_equality_serves_that_variants_rows() {
	// A query keeps only the Active row for this filter, so the view over the same query must serve that row too.
	let db = setup();
	let view =
		"CREATE DEFERRED VIEW s::v { id: int32 } AS { FROM s::e | filter { status == 'active' } | map { id } }";

	if let Err(err) = db.try_admin(view) {
		let diagnostic = err.diagnostic();
		assert!(
			diagnostic.fragment.text().contains("Active"),
			"the error must point at the variant: {diagnostic:?}"
		);
		return;
	}
	db.command("INSERT s::e [{ id: 1, status: 'active' }, { id: 2, status: 'inactive' }]");

	assert_eq!(db.await_row_count("FROM s::v", 1, TIMEOUT), 1, "the Active row must reach the view");
}

#[test]
fn a_deferred_view_filtering_by_variant_equality_is_created_and_serves_only_that_variants_rows() {
	// The query runs this filter, so refusing the view or letting an Inactive row through breaks the view.
	let db = setup();
	db.admin(
		"CREATE DEFERRED VIEW s::v { id: int32 } AS { FROM s::e | filter { status == 'active' } | map { id } }",
	);
	db.command(
		"INSERT s::e [{ id: 1, status: 'active' }, { id: 2, status: 'inactive' }, { id: 3, status: 'active' }]",
	);

	assert_eq!(db.await_row_count("FROM s::v", 2, TIMEOUT), 2, "exactly the two Active rows must reach the view");
	assert_eq!(
		column_values(&db.query("FROM s::v | sort { id: ASC }"), "id"),
		vec![Value::Int32(1), Value::Int32(3)],
		"only the Active rows may reach the view"
	);
}

#[test]
fn a_deferred_view_testing_a_name_in_a_map_serves_the_result_for_each_row() {
	// The flow map must resolve the name itself, otherwise every row reads false.
	let db = setup();
	db.admin(
		"CREATE DEFERRED VIEW s::v { id: int32, active: bool } AS { FROM s::e | map { id, active: status == 'active' } }",
	);
	db.command("INSERT s::e [{ id: 1, status: 'active' }, { id: 2, status: 'inactive' }]");

	assert_eq!(db.await_row_count("FROM s::v", 2, TIMEOUT), 2, "both rows must reach the view");
	assert_eq!(
		column_values(&db.query("FROM s::v | sort { id: ASC }"), "active"),
		vec![Value::Bool(true), Value::Bool(false)],
		"each row must say whether it holds the Active variant"
	);
}

#[test]
fn a_deferred_view_naming_an_unknown_name_is_rejected_with_the_error_its_query_reports() {
	// A view and its query must resolve a name the same way, or the view error points at the wrong fix.
	for (query, view) in [
		(
			"FROM s::e | filter { status == 'missing' } | map { id }",
			"CREATE DEFERRED VIEW s::v { id: int32 } AS { FROM s::e | filter { status == 'missing' } | map { id } }",
		),
		(
			"FROM s::e | map { id, active: status == 'missing' }",
			"CREATE DEFERRED VIEW s::v { id: int32, active: bool } AS { FROM s::e | map { id, active: status == 'missing' } }",
		),
	] {
		let db = setup();
		db.command("INSERT s::e [{ id: 1, status: 'active' }]");
		db.command("INSERT s::t [{ a: 1 }]");

		let Err(query_error) = db.try_query(query) else {
			panic!("{query}: the query must refuse the unknown variant");
		};
		let query_error = query_error.diagnostic();
		let Err(view_error) = db.try_admin(view) else {
			panic!("{view}: creating the view must refuse the unknown variant");
		};
		let view_error = view_error.diagnostic();
		assert_eq!(
			(view_error.code.as_str(), view_error.fragment.text()),
			(query_error.code.as_str(), query_error.fragment.text()),
			"{view}: the view must report the query's error: view {view_error:?} query {query_error:?}"
		);
	}
}

fn batch_from_frame(frame: &Frame) -> RecordBatch {
	collect_batch(&frame.layout, &frame.rows).unwrap()
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
