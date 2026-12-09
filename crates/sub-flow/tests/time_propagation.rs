// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

// #time is stamped once, at the source, and every downstream view inherits it verbatim. Nothing
// between the source and the sink may re-stamp it.
//
// This is the invariant the production stall violated: a flow re-stamped #time to arrival on
// entry, so rows carrying July event timestamps reached the windowed operators claiming to be from
// August. The window coordinate and the seal instant then disagreed about which clock they were on
// and every bucket was discarded. A declaration check could not see that; only reading the value
// back at the end of the chain can.

use reifydb::{WithSubsystem, embedded, testing::db::TestDb};
use reifydb_codec::frame::Frame;
use reifydb_testing_flow::rows::row_values;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		Value, datetime::DateTime, duration::Duration, identity::IdentityId, system_columns::SystemColumn,
	},
};

const TIMEOUT: Duration = Duration::from_seconds_const(5);
const BLOCK_TIME: &str = "2020-01-01T00:00:00Z";

fn setup() -> TestDb {
	TestDb::from(embedded::memory().with_flow(|f| f).build().expect("build memory db with flow"))
}

fn query_internal(db: &TestDb, rql: &str) -> Vec<Frame> {
	let result = db.engine().begin_query(IdentityId::root()).expect("begin query").rql(rql, Params::None);
	if let Some(e) = result.error {
		panic!("internal query failed: {e:?}\nrql: {rql}")
	}
	result.frames
}

fn only_time(db: &TestDb, rql: &str) -> reifydb_value::value::datetime::DateTime {
	let frames = query_internal(db, rql);
	let stamps = time(&frames[0]).expect("#time");
	assert_eq!(stamps.len(), 1, "expected exactly one row from `{rql}`");
	stamps[0]
}

#[test]
fn an_event_time_source_propagates_its_stamp_through_a_chain_of_views() {
	// Two views deep the row must still report when it HAPPENED, not when it was ingested. If any
	// hop re-stamps, this reads back as "now" and every windowed rollup downstream silently
	// buckets by wall clock while looking perfectly healthy.
	let db = setup();
	db.admin("CREATE NAMESPACE cv");
	db.admin("CREATE TABLE cv::src { id: int32, at: datetime } with { time: event(at) }");
	db.admin("CREATE DEFERRED VIEW cv::upstream { id: int32, at: datetime } AS { FROM cv::src }");
	db.admin("CREATE DEFERRED VIEW cv::downstream { id: int32, at: datetime } AS { FROM cv::upstream }");

	db.command(&format!(r#"INSERT cv::src [{{ id: 1, at: "{BLOCK_TIME}" }}]"#));
	db.await_row_count("FROM cv::downstream", 1, TIMEOUT);

	let source = only_time(&db, "FROM cv::src");
	assert_eq!(only_time(&db, "FROM cv::upstream"), source, "one view deep must carry the source's own stamp");
	assert_eq!(
		only_time(&db, "FROM cv::downstream"),
		source,
		"two views deep too; a re-stamp anywhere in the chain shows up here"
	);
}

#[test]
fn a_processing_time_source_propagates_its_arrival_stamp_unchanged() {
	// Processing time stays the default and is perfectly legal. What matters is that its rows
	// carry ONE time all the way down rather than being re-stamped per hop, so a window
	// coordinate and a flow watermark taken from the same row can never disagree.
	let db = setup();
	db.admin("CREATE NAMESPACE cv");
	db.admin("CREATE TABLE cv::src { id: int32, at: datetime } with { time: processing }");
	db.admin("CREATE DEFERRED VIEW cv::upstream { id: int32, at: datetime } AS { FROM cv::src }");
	db.admin("CREATE DEFERRED VIEW cv::downstream { id: int32, at: datetime } AS { FROM cv::upstream }");

	db.command(&format!(r#"INSERT cv::src [{{ id: 1, at: "{BLOCK_TIME}" }}]"#));
	db.await_row_count("FROM cv::downstream", 1, TIMEOUT);

	let arrival = only_time(&db, "FROM cv::src");
	assert_ne!(
		arrival,
		reifydb_value::value::datetime::DateTime::from_ymd_hms(2020, 1, 1, 0, 0, 0).unwrap(),
		"precondition: an undeclared source ignores the data column and stamps arrival"
	);
	assert_eq!(only_time(&db, "FROM cv::upstream"), arrival, "one view deep keeps the arrival stamp");
	assert_eq!(only_time(&db, "FROM cv::downstream"), arrival, "two views deep keeps the same stamp");
}

fn time(frame: &Frame) -> Result<Vec<DateTime>, ValueError> {
	let name = SystemColumn::Time.name();
	if frame.layout.position(name).is_none() {
		return Ok(Vec::new());
	}
	let values = row_values(&frame.layout, &frame.rows, name);
	if values.iter().all(|value| matches!(value, Value::None { .. })) {
		return Ok(Vec::new());
	}
	Ok(values
		.into_iter()
		.map(|value| match value {
			Value::DateTime(at) => at,
			Value::None {
				..
			} => DateTime::default(),
			other => panic!("#time holds {other:?}"),
		})
		.collect())
}
