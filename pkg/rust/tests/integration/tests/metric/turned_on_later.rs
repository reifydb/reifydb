// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use reifydb::{
	ConfigKey, Value,
	core::event::{
		EventBus,
		metric::{Request, RequestExecutedEvent},
	},
	model::fingerprint::RequestFingerprint,
	value::value::{datetime::DateTime, duration::Duration},
};
use reifydb_testing::{assert::column_values, db::TestDb, prelude::*, tempdir::temp_dir};

const SETTLE: Duration = Duration::from_seconds_const(10);
const SAMPLE: Duration = Duration::from_milliseconds_const(20);
const SNAPSHOT: Duration = Duration::from_milliseconds_const(40);
const FLUSH: Duration = Duration::from_milliseconds_const(10);
const REQUESTS: &str = "from system::metric::request_history";
const SNAPSHOTS: &str = "from system::metric::runtime::mvcc::snapshots";

const CATALOG: [(&str, &[&str]); 4] = [
	("system::namespaces", &["id", "name", "parent_id"]),
	("system::ringbuffers", &["id", "namespace_id", "name", "capacity", "durability"]),
	("system::series", &["id", "namespace_id", "name", "key_column", "key_kind", "durability"]),
	("system::columns", &["id", "object_id", "object_kind", "name", "type", "ordinal"]),
];

fn without_metrics(path: &Path) -> TestDb {
	TestDb::builder().running_clock().sqlite_at(path)
}

fn with_metrics(path: &Path) -> TestDb {
	TestDb::builder()
		.running_clock()
		.with_metrics()
		.with_config(ConfigKey::MetricsFlushInterval, Value::Duration(FLUSH))
		.with_config(ConfigKey::MetricsSampleInterval, Value::Duration(SAMPLE))
		.with_config(ConfigKey::MetricsSnapshotInterval, Value::Duration(SNAPSHOT))
		.sqlite_at(path)
}

fn create_tables(db: &TestDb) {
	db.admin("create namespace n");
	for table in ["first", "second", "third"] {
		db.admin(&format!("create table n::{table} {{ id: int32 }}"));
		db.command(&format!("insert n::{table} [{{ id: 1 }}, {{ id: 2 }}]"));
	}
}

fn assert_rows_kept(db: &TestDb) {
	for table in ["first", "second", "third"] {
		assert_eq!(
			db.row_count(&format!("from n::{table}")),
			2,
			"a switch of metrics must never cost n::{table} a row"
		);
	}
}

fn catalog_of(db: &TestDb) -> Vec<String> {
	let mut entries = Vec::new();
	for (table, columns) in CATALOG {
		let result_sets = db.query(&format!("from {table}"));
		let result_set = result_sets.first().expect("a system table answers one result set");
		let values: Vec<Vec<Value>> = columns.iter().map(|column| column_values(result_set, column)).collect();
		for row in 0..result_set.row_count() {
			let cells: Vec<String> = values.iter().map(|column| format!("{:?}", column[row])).collect();
			entries.push(format!("{table}: {}", cells.join(", ")));
		}
	}
	entries.sort();
	entries
}

fn assert_same_catalog_as_new(db: &TestDb, dir: &Path) {
	// Ids are compared too: metrics write by id, so an object under another id never gets its rows.
	let mut new = with_metrics(&dir.join("new.reifydb"));
	create_tables(&new);
	let (expected, actual) = (catalog_of(&new), catalog_of(db));
	new.stop();
	let missing: Vec<_> = expected.iter().filter(|entry| !actual.contains(entry)).collect();
	let extra: Vec<_> = actual.iter().filter(|entry| !expected.contains(entry)).collect();
	assert!(expected.iter().any(|entry| entry.contains("request_history")), "precondition: metrics create objects");
	assert!(missing.is_empty() && extra.is_empty(), "missing: {missing:#?}\nextra: {extra:#?}");
}

fn send_request(db: &TestDb) {
	// Only a server reports requests, so without this message the request history stays empty here.
	let bus = db.engine().ioc().resolve::<EventBus>().expect("a database has an event bus");
	let request = Request::Query {
		fingerprint: RequestFingerprint::default(),
		statements: Vec::new(),
	};
	bus.emit(RequestExecutedEvent::new(request, FLUSH, FLUSH, true, DateTime::from_nanos(0)));
}

fn assert_records_more_than(db: &TestDb, requests: usize, snapshots: usize) {
	send_request(db);
	for (rql, before) in [(REQUESTS, requests), (SNAPSHOTS, snapshots)] {
		let rows = db.await_row_count_advancing(rql, before + 1, SETTLE);
		assert!(
			rows > before,
			"metrics must be recorded after they are turned on, {rql} still has {rows} rows"
		);
	}
}

#[test]
fn metrics_can_be_turned_on_for_an_existing_database() {
	// A start that does not add the missing metric objects stops a database with real data from opening.
	temp_dir(|dir| {
		let path = dir.join("db.reifydb");
		let mut db = without_metrics(&path);
		create_tables(&db);
		assert!(
			!catalog_of(&db).iter().any(|entry| entry.contains("request_history")),
			"precondition: without metrics there are no metric objects"
		);
		db.stop();

		let mut db = with_metrics(&path);
		assert_rows_kept(&db);
		assert_same_catalog_as_new(&db, dir);
		assert_records_more_than(&db, 0, 0);
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn metrics_can_be_turned_off_and_on_again() {
	// Objects left over from the first run must be used again, otherwise the third start fails or loses the
	// history.
	temp_dir(|dir| {
		let path = dir.join("db.reifydb");
		let mut db = with_metrics(&path);
		create_tables(&db);
		assert_records_more_than(&db, 0, 0);
		db.stop();

		let mut db = without_metrics(&path);
		assert_rows_kept(&db);
		let snapshots = db.row_count(SNAPSHOTS);
		assert!(snapshots > 0, "the snapshots must stay readable while metrics are off");
		send_request(&db);
		assert_eq!(
			db.row_count(REQUESTS),
			1,
			"the one recorded request must stay readable while metrics are off"
		);
		db.stop();

		let mut db = with_metrics(&path);
		assert_rows_kept(&db);
		assert_same_catalog_as_new(&db, dir);
		assert_eq!(db.row_count(REQUESTS), 1, "only the request from the first run may be on record");
		assert!(db.row_count(SNAPSHOTS) >= snapshots, "the snapshots must survive both switches");
		assert_records_more_than(&db, 1, snapshots);
		db.stop();
		Ok(())
	})
	.unwrap();
}
