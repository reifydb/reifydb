// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	env,
	os::unix::process::ExitStatusExt,
	panic::{AssertUnwindSafe, catch_unwind},
	process::Command,
	sync::{
		Arc,
		atomic::{AtomicBool, AtomicUsize, Ordering},
	},
	thread,
	time::Duration as StdDuration,
};

use reifydb::{Database, DurableConsumeOptions, DurableMark, IdentityId, Params, SqliteConfig, WalMode};
use reifydb_testing::{db::TestDb, prelude::*, tempdir::temp_dir};
use reifydb_value::value::duration::Duration;

const SETTLE: Duration = Duration::from_seconds_const(20);

const ARMED_CHILD: &str = "STOP_PATH_ARMED_CHILD";

const ARMED_CHILD_TEST: &str =
	"system::shutdown_paths::a_clean_stop_under_a_durable_consumer_and_a_writer_does_not_abort_an_armed_process";

fn rounds() -> usize {
	env::var("STOP_PATH_ROUNDS").ok().and_then(|v| v.parse().ok()).unwrap_or(20)
}

fn flow_db(fast: bool) -> TestDb {
	let builder = TestDb::builder().running_clock().with_flow(|f| f);
	let builder = match fast {
		true => builder.with_fast_shutdown(),
		false => builder,
	};
	let db = builder.memory();
	db.admin("create namespace app");
	db.admin("create table app::t { id: int32 }");
	db
}

fn insert_rows(db: &TestDb, from: usize, count: usize) {
	let rows: Vec<String> = (from..from + count).map(|id| format!("{{ id: {id} }}")).collect();
	db.command(&format!("insert app::t [{}]", rows.join(", ")));
}

#[test]
fn a_second_stop_and_the_drop_after_it_change_nothing() {
	// Without the running flag every later stop and the drop would shut the stores down a second time.
	for fast in [false, true] {
		let mut db = flow_db(fast);
		db.admin("create deferred view app::v { id: int32 } as { from app::t }");
		insert_rows(&db, 0, 10);
		Database::stop(&mut db).unwrap();
		Database::stop(&mut db).unwrap();
		Database::stop_fast(&mut db).unwrap();
		assert!(!db.is_running());
		drop(db);
	}
}

#[test]
fn dropping_a_running_database_with_flows_at_work_stops_it_without_a_panic() {
	// Without a full stop inside the drop a running database dropped mid work panics or leaves its actors behind.
	for round in 0..rounds() {
		let db = flow_db(round % 2 == 0);
		db.admin("create deferred view app::v { id: int32 } as { from app::t }");
		insert_rows(&db, 0, 500);
		drop(db);
	}
}

#[test]
fn a_stop_while_a_view_backfills_returns_without_an_error() {
	// Without a tolerated shutdown path in the backfill, a stop that lands while a new view still reads its source
	// fails or hangs.
	for round in 0..rounds() {
		let mut db = flow_db(round % 2 == 0);
		for chunk in 0..10 {
			insert_rows(&db, chunk * 2_000, 2_000);
		}
		db.admin("create deferred view app::v { id: int32 } as { from app::t }");
		thread::sleep(StdDuration::from_micros(200 * (round as u64 % 10)));
		Database::stop(&mut db).unwrap_or_else(|e| panic!("round {round}: {:?}", e.diagnostic().notes));
	}
}

fn stop_under_writers(mut db: TestDb, label: &str) {
	db.admin("create deferred view app::v { id: int32 } as { from app::t }");
	let stopping = Arc::new(AtomicBool::new(false));
	let writers: Vec<_> = (0..4)
		.map(|writer| {
			let engine = db.engine().clone();
			let stopping = stopping.clone();
			thread::spawn(move || {
				let mut id = writer * 1_000_000;
				while !stopping.load(Ordering::Acquire) {
					let rql = format!("insert app::t [{{ id: {id} }}]");
					if engine.command_as(IdentityId::root(), &rql, Params::None).error.is_some() {
						return;
					}
					id += 1;
				}
			})
		})
		.collect();
	thread::sleep(StdDuration::from_millis(5));
	let stopped = Database::stop(&mut db);
	stopping.store(true, Ordering::Release);
	for writer in writers {
		writer.join().unwrap_or_else(|_| panic!("{label}: a writer panicked during the stop"));
	}
	stopped.unwrap_or_else(|e| panic!("{label}: {:?}", e.diagnostic().notes));
}

#[test]
fn a_stop_while_other_threads_still_write_returns_without_an_error_and_no_writer_panics() {
	// Without every late write being refused as an error, a writer that loses the race with a stop panics on a
	// closed part.
	for round in 0..rounds() {
		let fast = round % 2 == 0;
		stop_under_writers(flow_db(fast), &format!("memory round {round} fast={fast}"));
	}
}

#[test]
fn a_stop_while_other_threads_still_write_to_sqlite_returns_without_an_error_and_no_writer_panics() {
	// Without every late write being refused as an error, a writer that loses the race with a stop panics on a
	// closed store.
	for round in 0..rounds() {
		let fast = round % 2 == 0;
		let wal = round % 4 < 2;
		temp_dir(|dir| {
			let builder = TestDb::builder()
				.running_clock()
				.with_wal(move |w| {
					w.mode(match wal {
						true => WalMode::default(),
						false => WalMode::Off,
					})
				})
				.with_flow(|f| f);
			let builder = match fast {
				true => builder.with_fast_shutdown(),
				false => builder,
			};
			let db = builder.sqlite(SqliteConfig::new(&*dir.join("stop_under_writers.reifydb")));
			db.admin("create namespace app");
			db.admin("create table app::t { id: int32 }");
			stop_under_writers(db, &format!("sqlite round {round} fast={fast} wal={wal}"));
			Ok(())
		})
		.unwrap();
	}
}

#[test]
fn a_stop_right_after_a_burst_of_writes_on_sqlite_keeps_every_row() {
	// Without the final flush and the log replay agreeing, a stop that lands while the stores still flush loses
	// rows.
	for fast in [false, true] {
		temp_dir(|dir| {
			let path = dir.join("stop_mid_flush.reifydb");
			let open = || {
				let builder = TestDb::builder()
					.running_clock()
					.with_wal(|wal| wal.mode(WalMode::default()))
					.with_flow(|f| f);
				let builder = match fast {
					true => builder.with_fast_shutdown(),
					false => builder,
				};
				builder.sqlite(SqliteConfig::new(&*path))
			};
			let mut db = open();
			db.admin("create namespace app");
			db.admin("create table app::t { id: int32 }");
			db.admin("create deferred view app::v { id: int32 } as { from app::t }");
			for chunk in 0..10 {
				insert_rows(&db, chunk * 200, 200);
			}
			Database::stop(&mut db).unwrap();
			drop(db);

			let mut db = open();
			db.await_all_flows(SETTLE);
			assert_eq!(db.row_count("from app::t"), 2_000, "fast={fast}: table rows after reopen");
			assert_eq!(db.row_count("from app::v"), 2_000, "fast={fast}: view rows after reopen");
			Database::stop(&mut db).unwrap();
			Ok(())
		})
		.unwrap();
	}
}

#[test]
fn a_stop_right_after_reopening_a_database_with_views_returns_without_an_error() {
	// Without a tolerated shutdown path in the flow bootstrap, a stop that lands while the views are still being
	// restored fails or hangs.
	temp_dir(|dir| {
		let path = dir.join("stop_during_start.reifydb");
		let open = |fast: bool| {
			let builder = TestDb::builder()
				.running_clock()
				.with_wal(|wal| wal.mode(WalMode::default()))
				.with_flow(|f| f);
			let builder = match fast {
				true => builder.with_fast_shutdown(),
				false => builder,
			};
			builder.sqlite(SqliteConfig::new(&*path))
		};
		let mut db = open(false);
		db.admin("create namespace app");
		db.admin("create table app::t { id: int32 }");
		for n in 0..30 {
			db.admin(&format!("create deferred view app::v{n} {{ id: int32 }} as {{ from app::t }}"));
		}
		insert_rows(&db, 0, 500);
		db.await_all_flows(SETTLE);
		Database::stop(&mut db).unwrap();
		drop(db);

		for round in 0..rounds() {
			let fast = round % 2 == 0;
			let mut db = open(fast);
			if round % 4 < 2 {
				insert_rows(&db, 1_000 + round * 10, 10);
			}
			Database::stop(&mut db).unwrap_or_else(|e| panic!("round {round}: {:?}", e.diagnostic().notes));
		}

		let mut db = open(false);
		db.await_all_flows(SETTLE);
		let rows = db.row_count("from app::t");
		assert_eq!(db.row_count("from app::v7"), rows, "a view lost rows across the interrupted starts");
		Database::stop(&mut db).unwrap();
		Ok(())
	})
	.unwrap();
}

fn stop_under_a_durable_consumer(round: usize, delivered: &Arc<AtomicUsize>) {
	let mut db = TestDb::builder().running_clock().fatal_armed().with_flow(|f| f).memory();
	db.admin("create namespace shop");
	db.admin("create table shop::orders { id: int32, total: int32 } with { time: processing }");
	db.admin(
		"create durable subscription shop::new_orders { id: int32, total: int32 } with { queue: { retry: { attempts: 5, backoff: 100ms } } } as { from shop::orders }",
	);
	let consumer = db
		.durable_consume_as_root("shop::new_orders", "billing", DurableConsumeOptions::default(), {
			let delivered = delivered.clone();
			move |_| {
				delivered.fetch_add(1, Ordering::Relaxed);
				DurableMark::Accept
			}
		})
		.unwrap();
	let engine = db.engine().clone();
	let writer = thread::spawn(move || {
		for id in 0.. {
			let rql = format!("insert shop::orders [{{ id: {id}, total: 1 }}]");
			if engine.command_as(IdentityId::root(), &rql, Params::None).error.is_some() {
				return;
			}
		}
	});
	thread::sleep(StdDuration::from_millis(3 + round as u64 % 8));
	Database::stop(&mut db).unwrap_or_else(|e| panic!("round {round}: {:?}", e.diagnostic().notes));
	writer.join().unwrap();
	drop(consumer);
}

#[test]
fn a_clean_stop_under_a_durable_consumer_and_a_writer_does_not_abort_an_armed_process() {
	// Without every actor tolerating a peer that already stopped, the armed fatal hook turns a clean stop under
	// load into a process abort.
	if env::var(ARMED_CHILD).is_ok() {
		let delivered = Arc::new(AtomicUsize::new(0));
		for round in 0..rounds() {
			stop_under_a_durable_consumer(round, &delivered);
		}
		assert!(
			delivered.load(Ordering::Relaxed) > 0,
			"no record reached the consumer, so no stop raced a delivery"
		);
		return;
	}
	let output = Command::new(env::current_exe().expect("the test binary must be locatable to re-enter it"))
		.args(["--exact", ARMED_CHILD_TEST, "--nocapture"])
		.env(ARMED_CHILD, "1")
		.output()
		.expect("the child test process must start");
	let stderr = String::from_utf8_lossy(&output.stderr);
	let reason = stderr.lines().find(|line| line.starts_with("reason:")).unwrap_or("no fatal report");
	assert_eq!(output.status.signal(), None, "a clean stop under load aborted the process with {reason}");
	assert!(output.status.success(), "the child failed without a signal: {reason}\n{stderr}");
}

fn after_stop<T>(label: &str, call: impl FnOnce() -> T) -> T {
	catch_unwind(AssertUnwindSafe(call)).unwrap_or_else(|_| panic!("{label} panicked on a stopped database"))
}

#[test]
fn calls_on_a_stopped_database_return_instead_of_panicking() {
	// Without a closed check in front of every store and pool handle, a call that arrives after the stop panics on
	// a part that is gone.
	for sqlite in [false, true] {
		temp_dir(|dir| {
			let builder = TestDb::builder().running_clock().with_flow(|f| f);
			let mut db = match sqlite {
				true => builder
					.with_wal(|wal| wal.mode(WalMode::default()))
					.sqlite(SqliteConfig::new(&*dir.join("after_stop.reifydb"))),
				false => builder.memory(),
			};
			db.admin("create namespace app");
			db.admin("create table app::t { id: int32 }");
			db.admin("create deferred view app::v { id: int32 } as { from app::t }");
			insert_rows(&db, 0, 10);
			db.await_all_flows(SETTLE);
			let session = db.root_session();
			Database::stop(&mut db).unwrap();

			let label = |call: &str| format!("sqlite={sqlite}: {call}");
			after_stop(&label("query"), || db.try_query("from app::t").is_ok());
			after_stop(&label("view query"), || db.try_query("from app::v").is_ok());
			let written = after_stop(&label("command"), || db.try_command("insert app::t [{ id: 99 }]"));
			assert!(written.is_err(), "{}", label("a write after the stop was accepted"));
			let created =
				after_stop(&label("admin"), || db.try_admin("create table app::late { id: int32 }"));
			assert!(created.is_err(), "{}", label("a table was created after the stop"));
			after_stop(&label("session query"), || {
				session.query("from app::t", Params::None).error.is_some()
			});
			after_stop(&label("health"), || db.health_status());
			after_stop(&label("pools"), || db.pools().task_thread_count());
			Ok(())
		})
		.unwrap();
	}
}
