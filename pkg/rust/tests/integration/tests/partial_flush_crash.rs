// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::Any,
	fs,
	ops::RangeInclusive,
	panic::{self, AssertUnwindSafe},
	path::Path,
	thread,
	time::{Duration as StdDuration, Instant},
};

use reifydb::{
	ConfigKey, SqliteConfig, Value, WalMode,
	sub::api::subsystem::HealthStatus,
	transaction_impl::{multi::transaction::api::MultiStorage, single::SingleStorage},
	value::value::duration::Duration,
};
use reifydb_testing::{assert::column_values, db::TestDb, prelude::*, tempdir::temp_dir};

const SETTLE: Duration = Duration::from_seconds_const(30);
const NEVER: Duration = Duration::from_seconds_const(3_600);

const MAP_VIEW: &str = "from test::v_map";
const MAP_MODEL: &str = "from test::a | map { id, g, v }";
const SUM_VIEW: &str = "from test::v_sum";
const SUM_MODEL: &str = "from test::a | aggregate { total: math::sum(v), n: math::count(id) } by { g }";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Flushed {
	Nothing,
	Multi,
	Operator,
	MultiAndOperator,
}

fn copy_tree(from: &Path, to: &Path) {
	fs::create_dir_all(to).unwrap();
	for entry in fs::read_dir(from).unwrap() {
		let entry = entry.unwrap();
		let target = to.join(entry.file_name());
		if entry.file_type().unwrap().is_dir() {
			copy_tree(&entry.path(), &target);
		} else {
			fs::copy(entry.path(), &target).unwrap();
		}
	}
}

fn panic_text(payload: Box<dyn Any + Send>) -> String {
	payload.downcast_ref::<String>()
		.cloned()
		.or_else(|| payload.downcast_ref::<&str>().map(|text| text.to_string()))
		.unwrap_or_default()
}

fn open(root: &Path) -> TestDb {
	// The raptor ingestor shape with the default log; the flushes run only when a test asks.
	TestDb::builder()
		.running_clock()
		.with_wal(|wal| wal.mode(WalMode::default()))
		.with_configs([
			(ConfigKey::MultiFlushInterval, Value::Duration(NEVER)),
			(ConfigKey::OperatorBufferFlushEvery, Value::Duration(NEVER)),
		])
		.with_flow(|f| f)
		.sqlite(SqliteConfig::new(root.join("db.reifydb")))
}

fn rows(db: &TestDb, rql: &str, columns: &[&str]) -> Vec<String> {
	let result_sets = db.query(rql);
	let mut out = Vec::new();
	for result_set in &result_sets {
		let values: Vec<Vec<Value>> = columns.iter().map(|column| column_values(result_set, column)).collect();
		for at in 0..result_set.row_count() {
			let row: Vec<String> = values.iter().map(|column| format!("{}", column[at])).collect();
			out.push(row.join(","));
		}
	}
	out.sort();
	out
}

fn settle(db: &TestDb) -> Result<(), String> {
	let target = db.progress().tx().current().unwrap();
	let caught_up = db
		.progress()
		.reader()
		.wait_for_flow_caught_up(target, SETTLE)
		.map_err(|err| format!("{err}"))
		.and_then(|caught_up| caught_up.then_some(()).ok_or_else(|| "the wait timed out".to_string()));
	let status = db.get_all_component_health().remove("flow").expect("the flow subsystem is registered").status;
	caught_up?;
	if matches!(status, HealthStatus::Healthy) {
		Ok(())
	} else {
		Err(format!("flow health {status:?}"))
	}
}

fn flush(db: &TestDb, what: Flushed) {
	if what != Flushed::Nothing {
		db.engine().single().store().flush_pending_blocking();
	}
	if matches!(what, Flushed::Multi | Flushed::MultiAndOperator) {
		db.engine().multi().store().flush_all_blocking();
	}
	if matches!(what, Flushed::Operator | Flushed::MultiAndOperator) {
		db.engine().operator_state().flush_all();
	}
}

fn flush_every_store(db: &TestDb) {
	db.engine().multi().store().flush_all_blocking();
	db.engine().single().store().flush_pending_blocking();
	db.engine().operator_state().flush_all();
}

fn insert(db: &TestDb, ids: RangeInclusive<i32>) {
	for id in ids {
		db.command(&format!("insert test::a [{{ g: {}, v: {} }}]", id % 3, id * 10));
	}
}

fn views_against_their_queries(db: &TestDb, when: &str) -> Vec<String> {
	let mut wrong = Vec::new();
	let (view, model) = (rows(db, MAP_VIEW, &["id", "g", "v"]), rows(db, MAP_MODEL, &["id", "g", "v"]));
	if view != model {
		wrong.push(format!("{when}: map view {view:?} but its query gives {model:?}"));
	}
	let (view, model) = (rows(db, SUM_VIEW, &["g", "total", "n"]), rows(db, SUM_MODEL, &["g", "total", "n"]));
	if view != model {
		wrong.push(format!("{when}: aggregate view {view:?} but its query gives {model:?}"));
	}
	wrong
}

fn crash_after_a_partial_flush(flushed: Flushed) -> Vec<String> {
	let mut wrong = Vec::new();
	temp_dir(|dir| {
		let live = dir.join("live");
		let crashed = dir.join("crashed");
		fs::create_dir_all(&live).unwrap();
		let mut db = open(&live);
		db.admin("create namespace test");
		db.admin("create table test::a { id: int32 with { auto_increment }, g: int32, v: int32 }");
		db.admin("create deferred view test::v_map { id: int32, g: int32, v: int32 } as { from test::a | map { id, g, v } }");
		db.admin(
			"create deferred view test::v_sum { g: int32, total: int64, n: int64 } as { from test::a | aggregate { total: math::sum(v), n: math::count(id) } by { g } }",
		);
		insert(&db, 1..=6);
		settle(&db).expect("the flows settle before the first flush");
		flush_every_store(&db);
		insert(&db, 7..=12);
		settle(&db).expect("the flows settle before the crash");
		let before = views_against_their_queries(&db, "before the crash");
		assert!(before.is_empty(), "{before:?}");
		flush(&db, flushed);
		copy_tree(&live, &crashed);
		db.stop();

		let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
			let mut wrong = Vec::new();
			let mut db = open(&crashed);
			let kept = rows(&db, "from test::a", &["id"]);
			if let Err(err) = settle(&db) {
				wrong.push(format!("the flows do not settle after the restart: {err}"));
			}
			wrong.extend(views_against_their_queries(&db, "after the restart"));
			insert(&db, 13..=15);
			if let Err(err) = settle(&db) {
				wrong.push(format!("the flows do not settle on new rows: {err}"));
			}
			let after = rows(&db, "from test::a", &["id"]);
			let mut unique = after.clone();
			unique.dedup();
			if after.len() != kept.len() + 3 || unique.len() != after.len() {
				wrong.push(format!(
					"three inserts after the restart turned ids {kept:?} into {after:?}: a row number or an id was reused"
				));
			}
			wrong.extend(views_against_their_queries(&db, "after three new rows"));
			db.stop();
			wrong
		}));
		match outcome {
			Ok(found) => wrong.extend(found),
			Err(payload) => wrong.push(format!("the restarted database panicked: {}", panic_text(payload))),
		}
		Ok(())
	})
	.unwrap();
	wrong
}

#[test]
fn views_equal_their_queries_after_a_crash_with_nothing_flushed() {
	// Without the log, the changes between the two saved positions are skipped and the view stays wrong for good.
	let wrong = crash_after_a_partial_flush(Flushed::Nothing);
	assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn views_equal_their_queries_after_a_crash_with_only_multi_flushed() {
	// Without the log, the changes between the two saved positions are skipped and the view stays wrong for good.
	let wrong = crash_after_a_partial_flush(Flushed::Multi);
	assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn views_equal_their_queries_after_a_crash_with_only_the_operator_store_flushed() {
	// Without the log, the changes between the two saved positions are skipped and the view stays wrong for good.
	let wrong = crash_after_a_partial_flush(Flushed::Operator);
	assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn views_equal_their_queries_after_a_crash_with_multi_and_the_operator_store_flushed() {
	// Without the log, the changes between the two saved positions are skipped and the view stays wrong for good.
	let wrong = crash_after_a_partial_flush(Flushed::MultiAndOperator);
	assert!(wrong.is_empty(), "{wrong:#?}");
}

fn logged_bytes(db: &TestDb) -> u64 {
	let wal = db.engine().multi().wal();
	let deadline = Instant::now() + SETTLE.to_std();
	while wal.written() < wal.appended() {
		assert!(Instant::now() < deadline, "the write actor must write every record");
		thread::sleep(StdDuration::from_millis(1));
	}
	wal.cursors().unwrap().bytes.as_bytes()
}

#[test]
fn a_commit_of_repeated_rows_takes_no_more_log_than_its_rows_and_a_small_overhead() {
	// A record that encodes its rows twice must fail here, otherwise the log silently doubles what a server writes.
	temp_dir(|dir| {
		let mut db = open(dir);
		db.admin("create namespace test");
		db.admin("create table test::t { id: int32, s: utf8 }");
		let before = logged_bytes(&db);
		let text = "settled buy on raydium ".repeat(40);
		let rows: Vec<String> = (0..500).map(|id| format!("{{ id: {id}, s: '{text}' }}")).collect();
		db.command(&format!("insert test::t [{}]", rows.join(", ")));
		let logged = logged_bytes(&db) - before;
		db.stop();
		let raw = (500 * text.len()) as u64;
		assert!(logged > 0, "precondition: the commit must reach the log");
		assert!(logged >= raw, "the log must hold every row byte, got {logged} bytes for {raw}");
		assert!(logged * 2 < raw * 3, "{raw} bytes of rows took {logged} bytes of log");
		Ok(())
	})
	.unwrap();
}
