// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::Any,
	fs,
	ops::RangeInclusive,
	panic::{self, AssertUnwindSafe},
	path::Path,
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
	Single,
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

fn open(root: &Path, extra: Vec<(ConfigKey, Value)>) -> TestDb {
	// The raptor ingestor shape: no commit log, sqlite NORMAL, flows on; the flushes run only when a test asks.
	let configs = if extra.is_empty() {
		vec![
			(ConfigKey::MultiFlushInterval, Value::Duration(NEVER)),
			(ConfigKey::OperatorBufferFlushEvery, Value::Duration(NEVER)),
		]
	} else {
		extra
	};
	TestDb::builder()
		.running_clock()
		.with_wal(|wal| wal.mode(WalMode::Off))
		.with_configs(configs)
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
	if what == Flushed::Single {
		db.engine().single().store().flush_pending_blocking();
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
		let mut db = open(&live, Vec::new());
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
			let mut db = open(&crashed, Vec::new());
			let kept = rows(&db, "from test::a", &["id"]);
			if kept.len() != 6 {
				wrong.push(format!("the table holds {} rows after the crash, expected 6", kept.len()));
			}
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
fn with_the_wal_off_views_equal_their_queries_after_a_crash_with_nothing_flushed() {
	// Without one cut across the stores, a crash leaves a view that no longer equals its defining query.
	let wrong = crash_after_a_partial_flush(Flushed::Nothing);
	assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn with_the_wal_off_views_equal_their_queries_after_a_crash_with_only_single_flushed() {
	// Without one cut across the stores, a crash leaves a view that no longer equals its defining query.
	let wrong = crash_after_a_partial_flush(Flushed::Single);
	assert!(wrong.is_empty(), "{wrong:#?}");
}

fn dictionary_rows_after_a_crash(flushed: Flushed) -> Result<Vec<String>, String> {
	let mut outcome = Ok(Vec::new());
	temp_dir(|dir| {
		let live = dir.join("live");
		let crashed = dir.join("crashed");
		fs::create_dir_all(&live).unwrap();
		let mut db = open(&live, Vec::new());
		db.admin("create namespace test");
		db.admin("create dictionary test::syms for utf8 as uint32");
		db.admin("create table test::d { id: int32, sym: utf8 with { dictionary: test::syms } }");
		db.command("insert test::d [{ id: 1, sym: 'wsol' }]");
		flush_every_store(&db);
		db.command("insert test::d [{ id: 2, sym: 'usdc' }]");
		flush(&db, flushed);
		copy_tree(&live, &crashed);
		db.stop();
		outcome = panic::catch_unwind(AssertUnwindSafe(|| {
			let mut db = open(&crashed, Vec::new());
			let found = rows(&db, "from test::d", &["id", "sym"]);
			db.command("insert test::d [{ id: 3, sym: 'bonk' }]");
			let after = rows(&db, "from test::d", &["id", "sym"]);
			db.stop();
			let mut all = found;
			all.push("then".to_string());
			all.extend(after);
			all
		}))
		.map_err(panic_text);
		Ok(())
	})
	.unwrap();
	outcome
}

#[test]
fn with_the_wal_off_a_dictionary_entry_kept_without_its_row_is_harmless() {
	// Without this control, a failure of the test above could come from the crash copy and not from the lost entry.
	let found = dictionary_rows_after_a_crash(Flushed::Single);
	assert_eq!(
		found,
		Ok(vec!["1,wsol", "then", "1,wsol", "3,bonk"].into_iter().map(String::from).collect()),
		"single.db was flushed with the entry, multi.db was not"
	);
}

fn volatile_view_after(crash: bool, extra: Vec<(ConfigKey, Value)>) -> [Vec<String>; 4] {
	let mut out = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
	temp_dir(|dir| {
		let live = dir.join("live");
		let crashed = dir.join("crashed");
		fs::create_dir_all(&live).unwrap();
		let mut configs = vec![
			(ConfigKey::MultiFlushInterval, Value::Duration(NEVER)),
			(ConfigKey::OperatorBufferFlushEvery, Value::Duration(NEVER)),
		];
		configs.extend(extra);
		let mut db = open(&live, configs.clone());
		db.admin("create namespace test");
		db.admin("create table test::vol { id: int32, v: int32 } with { durability: volatile }");
		db.admin("create deferred view test::vv { id: int32, v: int32 } as { from test::vol | map { id, v } }");
		for id in 1..=10 {
			db.command(&format!("insert test::vol [{{ id: {id}, v: {id} }}]"));
		}
		settle(&db).expect("the flow settles");
		out[0] = rows(&db, "from test::vv", &["id"]);
		flush_every_store(&db);
		let reopen = if crash {
			copy_tree(&live, &crashed);
			db.stop();
			crashed
		} else {
			db.stop();
			live
		};
		let mut db = open(&reopen, configs);
		settle(&db).expect("the flow settles after the restart");
		out[1] = rows(&db, "from test::vol", &["id"]);
		out[2] = rows(&db, "from test::vv", &["id"]);
		for id in 11..=13 {
			db.command(&format!("insert test::vol [{{ id: {id}, v: {id} }}]"));
		}
		settle(&db).expect("the flow settles on new rows");
		out[3] = rows(&db, "from test::vv", &["id"]);
		db.stop();
		Ok(())
	})
	.unwrap();
	out
}

fn ids_through(last: i32) -> Vec<String> {
	let mut ids: Vec<String> = (1..=last).map(|id| id.to_string()).collect();
	ids.sort();
	ids
}

#[test]
fn with_the_wal_off_a_view_over_a_volatile_table_gets_every_row_at_a_one_byte_commit_queue() {
	// Without a queue that keeps every entry when there is no log, a flow behind the cap would reload from nothing.
	let [live, ..] = volatile_view_after(false, vec![(ConfigKey::CommitQueueBytes, Value::Uint64(1))]);
	assert_eq!(live, ids_through(10));
}

#[test]
fn with_the_wal_off_a_view_over_a_volatile_table_keeps_its_rows_over_a_clean_restart() {
	// Without the view rows being durable on their own, a restart that empties the volatile source would empty the
	// view.
	let [live, table, view, later] = volatile_view_after(false, Vec::new());
	assert_eq!(live, ids_through(10));
	assert!(table.is_empty(), "the volatile rows must be gone after a restart, got {table:?}");
	assert_eq!(view, ids_through(10), "the view keeps what it derived before the restart");
	assert_eq!(later, ids_through(13), "rows inserted after the restart join the kept ones");
}

#[test]
fn with_the_wal_off_a_view_over_a_volatile_table_keeps_its_flushed_rows_over_a_crash() {
	// Without the view rows being durable on their own, a crash that empties the volatile source would empty the
	// view.
	let [live, table, view, later] = volatile_view_after(true, Vec::new());
	assert_eq!(live, ids_through(10));
	assert!(table.is_empty(), "the volatile rows must be gone after a crash, got {table:?}");
	assert_eq!(view, ids_through(10), "the view keeps what it derived before the crash");
	assert_eq!(later, ids_through(13), "rows inserted after the crash join the kept ones");
}

fn row_at(second: u32) -> String {
	let (hour, minute, tail) = (second / 3_600, second / 60 % 60, second % 60);
	format!("{{ id: {second}, g: 1, v: 1, ts: \"2026-01-01T{hour:02}:{minute:02}:{tail:02}.000Z\" }}")
}

fn tumbling_view_without_a_drop_fed(windows: u32) -> (Result<(), String>, usize) {
	let db = TestDb::builder().running_clock().with_flow(|f| f).memory();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin(
		"CREATE DEFERRED VIEW app::w { g: int32, total: int64 } AS { FROM app::t | window tumbling { total: math::sum(v) } with { duration: 1s } by { g } }",
	);
	for second in 0..windows {
		db.command(&format!("INSERT app::t [{}]", row_at(second)));
	}
	db.command(&format!("INSERT app::t [{}]", row_at(windows + 5 * 3_600)));
	let settled = settle(&db);
	let emitted = rows(&db, "from app::w", &["g"]).len();
	(settled, emitted)
}

#[test]
fn a_one_second_tumbling_view_without_a_drop_survives_a_gap_of_4200_windows() {
	// Without a default drop that seals each window soon after it ends, 4200 windows fall due at once and the flow
	// dies.
	let (settled, emitted) = tumbling_view_without_a_drop_fed(4_200);
	settled.expect("the flow must take the row after the gap");
	assert_eq!(emitted, 4_201, "every window sealed one second after it ended, the last one included");
}
