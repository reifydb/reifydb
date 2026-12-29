// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	path::Path,
	sync::{
		Arc,
		atomic::{AtomicBool, AtomicUsize, Ordering},
		mpsc,
	},
	thread,
	time::Duration,
};

use reifydb::{
	Database, EmbeddedRuntimeConfig, IdentityId, Params, SqliteConfig, embedded, runtime::fatal::FatalConfig,
};
use reifydb_testing::tempdir::temp_dir;
use reifydb_value::error::ValueError;

fn runtime() -> EmbeddedRuntimeConfig {
	EmbeddedRuntimeConfig::default().fatal(FatalConfig::disarmed())
}

fn open(path: &Path) -> Database {
	embedded::sqlite(SqliteConfig::new(path)).with_runtime_config(runtime()).build().unwrap()
}

fn memory() -> Database {
	embedded::memory().with_runtime_config(runtime()).build().unwrap()
}

fn rows(db: &Database) -> usize {
	db.query_as_root("from demo::log", Params::None)
		.unwrap()
		.iter()
		.map(|result_set| result_set.to_rows().len())
		.sum()
}

#[test]
fn a_hook_still_writes_and_its_write_survives_a_reopen() {
	// Hooks that run after the database refuses work or after the final flush lose the caller's last write.
	temp_dir(|dir| {
		let path = dir.join("stop_hook.reifydb");
		{
			let mut db = open(&path);
			db.admin_as_root("create namespace demo", Params::None).unwrap();
			db.admin_as_root("create table demo::log { id: uint64 }", Params::None).unwrap();
			let engine = db.engine().clone();
			db.on_stop(move || {
				match engine
					.command_as(IdentityId::root(), "insert demo::log [{ id: 1 }]", Params::None)
					.error
				{
					Some(error) => Err(error),
					None => Ok(()),
				}
			});
			db.stop().unwrap();
		}
		assert_eq!(rows(&open(&path)), 1);
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_thread_that_writes_until_its_hook_joins_it_never_gets_refused() {
	// Without waiting for the hook the database closes under a thread that is still writing.
	let mut db = memory();
	db.admin_as_root("create namespace demo", Params::None).unwrap();
	db.admin_as_root("create table demo::log { id: uint64 }", Params::None).unwrap();
	let asked = Arc::new(AtomicBool::new(false));
	let (wrote, first_write) = mpsc::channel();
	let writer = thread::spawn({
		let (engine, asked) = (db.engine().clone(), asked.clone());
		move || -> Result<(), ValueError> {
			while !asked.load(Ordering::Acquire) {
				let result = engine.command_as(
					IdentityId::root(),
					"insert demo::log [{ id: 1 }]",
					Params::None,
				);
				if let Some(error) = result.error {
					return Err(error);
				}
				let _ = wrote.send(());
			}
			Ok(())
		}
	});
	first_write.recv_timeout(Duration::from_secs(10)).unwrap();
	db.on_stop(move || {
		thread::sleep(Duration::from_millis(100));
		asked.store(true, Ordering::Release);
		writer.join().unwrap()
	});
	db.stop().unwrap();
}

#[test]
fn every_way_to_stop_runs_a_hook_exactly_once() {
	// A path that skips hooks leaves threads running, a second run would stop them twice.
	let ways: [(&str, fn(Database)); 4] = [
		("stop then drop", |mut db| db.stop().unwrap()),
		("stop_fast then drop", |mut db| db.stop_fast().unwrap()),
		("stop twice", |mut db| {
			db.stop().unwrap();
			db.stop().unwrap();
		}),
		("drop", drop),
	];
	for (way, stop) in ways {
		let ran = Arc::new(AtomicUsize::new(0));
		let db = memory();
		let seen = ran.clone();
		db.on_stop(move || {
			seen.fetch_add(1, Ordering::Relaxed);
			Ok(())
		});
		stop(db);
		assert_eq!(ran.load(Ordering::Relaxed), 1, "{way}");
	}
}

#[test]
fn hooks_run_last_added_first() {
	// Something added later may use something added earlier, so the earlier one must still be there.
	let (ran, order) = mpsc::channel();
	let mut db = memory();
	for name in ["first", "second", "third"] {
		let ran = ran.clone();
		db.on_stop(move || {
			ran.send(name).unwrap();
			Ok(())
		});
	}
	db.stop().unwrap();
	assert_eq!(order.try_iter().collect::<Vec<_>>(), ["third", "second", "first"]);
}

#[test]
fn a_failing_hook_is_reported_and_never_keeps_the_rest_from_closing() {
	// Giving up at the first failure would skip the final flush, hiding it would report a clean stop.
	let ran = Arc::new(AtomicBool::new(false));
	let mut db = memory();
	let seen = ran.clone();
	db.on_stop(move || {
		seen.store(true, Ordering::Relaxed);
		Ok(())
	});
	let engine = db.engine().clone();
	db.on_stop(move || {
		match engine.command_as(IdentityId::root(), "insert demo::missing [{ id: 1 }]", Params::None).error {
			Some(error) => Err(error),
			None => Ok(()),
		}
	});
	let error = db.stop().expect_err("the failed hook must fail the stop");
	assert!(format!("{error:?}").contains("stop hook: namespace `demo` not found"), "{error:?}");
	assert!(ran.load(Ordering::Relaxed), "the other hook was skipped");
	assert!(!db.is_running());
	assert!(db.command_as_root("create namespace demo", Params::None).is_err(), "the database is still open");
}

#[test]
#[should_panic(expected = "stopped database")]
fn a_hook_added_after_the_stop_is_refused() {
	// Nothing would ever run it, so accepting it would silently leave its thread running.
	let mut db = memory();
	db.stop().unwrap();
	db.on_stop(|| Ok(()));
}
