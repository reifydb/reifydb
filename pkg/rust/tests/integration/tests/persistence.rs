// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fs, path::Path};

use reifydb::{
	ConfigKey, SqliteConfig, Value, WalMode,
	transaction_impl::multi::transaction::api::MultiStorage,
	value::value::{datetime::DateTime, duration::Duration},
};
use reifydb_testing::{assert::ResultSetAssert, db::TestDb, prelude::*, tempdir::temp_dir};

const SETTLE: Duration = Duration::from_seconds_const(10);

const EPOCH_NANOS: i64 = 1_700_000_000_000_000_000;

#[test]
fn volatile_rows_are_not_durable_after_reopen() {
	temp_dir(|dir| {
		let path = dir.join("persist_durable.reifydb");

		{
			let mut db = TestDb::builder().running_clock().sqlite_at(&path);

			db.admin("create namespace demo");
			db.admin("create table demo::keep { id: uint64 }");
			db.admin(
				"create table demo::transient { id: uint64 } with { time: processing, durability: volatile, row: { ttl: 1h } }",
			);

			db.command("insert demo::keep [{ id: 1 }, { id: 2 }]");
			db.command("insert demo::transient [{ id: 1 }, { id: 2 }, { id: 3 }]");

			// while the process is alive the transient rows are queryable from the in-memory buffer
			db.query("from demo::transient").assert().row_count(3);

			// stop() flushes the buffer into sqlite; the transient object is filtered out of that flush
			db.stop();
		}

		{
			let mut db = TestDb::builder().running_clock().sqlite_at(&path);

			db.query("from demo::keep").assert().row_count(2);
			// volatile rows were never written to sqlite, so they are gone after reopen
			db.query("from demo::transient").assert().is_empty();

			db.stop();
		}
		Ok(())
	})
	.unwrap();
}

#[test]
fn volatile_rows_stay_queryable_after_a_flush_while_the_process_lives() {
	// A flush that evicts the only copy of a volatile row loses it long before its ttl or a restart.
	temp_dir(|dir| {
		let mut db = TestDb::builder().running_clock().sqlite_at(&dir.join("persist_flush.reifydb"));
		db.admin("create namespace demo");
		db.admin(
			"create table demo::transient { id: uint64 } with { time: processing, durability: volatile, row: { ttl: 1h } }",
		);
		db.command("insert demo::transient [{ id: 1 }, { id: 2 }, { id: 3 }]");

		db.run_maintenance(std::time::Duration::from_secs(5));

		db.query("from demo::transient").assert().row_count(3);
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_volatile_series_is_empty_and_writable_after_a_reopen() {
	// Without dropping the series bookkeeping with the rows, a reopened volatile series reads or counts lost rows.
	temp_dir(|dir| {
		let path = dir.join("volatile_series.reifydb");
		{
			let mut db = TestDb::builder().running_clock().sqlite_at(&path);
			db.admin("create namespace demo");
			db.admin(
				"create series demo::s { ts: datetime, v: int32 } with { key: ts, durability: volatile }",
			);
			db.command(
				"insert demo::s [{ ts: @2026-01-01T00:00:00Z, v: 1 }, { ts: @2026-01-01T00:00:01Z, v: 2 }]",
			);
			db.query("from demo::s").assert().row_count(2);
			db.stop();
		}
		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		db.query("from demo::s").assert().is_empty();
		db.command("insert demo::s [{ ts: @2026-01-01T00:00:00Z, v: 3 }]");
		db.query("from demo::s").assert().row_count(1);
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_deferred_view_over_a_volatile_table_receives_every_row_from_the_commit_queue() {
	// Without the volatile rows in the live feed, a view over a volatile table stays empty while its source fills.
	temp_dir(|dir| {
		let mut db = TestDb::builder()
			.running_clock()
			.with_wal(|wal| wal.mode(WalMode::default()))
			.with_flow(|f| f)
			.sqlite(SqliteConfig::new(&*dir.join("volatile_live_feed.reifydb")));
		db.admin("create namespace demo");
		db.admin("create table demo::gone { id: uint64 } with { durability: volatile }");
		db.admin("create deferred view demo::gone_v { id: uint64 } as { from demo::gone }");
		for id in 1..=10 {
			db.command(&format!("insert demo::gone [{{ id: {id} }}]"));
		}
		db.await_all_flows_advancing(SETTLE);
		db.query("from demo::gone_v").assert().row_count(10);
		db.stop();
		Ok(())
	})
	.unwrap();
}

fn lifecycle_db(path: &Path, at_secs: i64) -> TestDb {
	TestDb::builder()
		.mock_time(DateTime::from_nanos(EPOCH_NANOS + at_secs * 1_000_000_000))
		.lifecycle_auto()
		.with_configs([
			(ConfigKey::LifecycleStartupDelay, Value::duration_seconds(1)),
			(ConfigKey::ExpireInterval, Value::duration_seconds(1)),
			(ConfigKey::EpochBucketInterval, Value::duration_seconds(1)),
			(ConfigKey::MultiFlushInterval, Value::duration_seconds(1)),
		])
		.sqlite(SqliteConfig::new(path))
}

fn tick_seconds(db: &TestDb, secs: u64) {
	let lifecycle = db.progress().lifecycle().expect("the lifecycle subsystem runs");
	for _ in 0..secs {
		db.mock_clock().advance_millis(1_000);
		lifecycle.settle();
	}
}

fn seed_canary(db: &TestDb) {
	db.admin("create table test::canary { n: int32 } with { time: processing, row: { ttl: 1s } }");
	db.command("insert test::canary [{ n: 1 }]");
}

fn assert_evictor_ran(db: &TestDb) {
	assert_eq!(
		db.row_count("from test::canary"),
		0,
		"the canary must drain, or a no-eviction assertion proves nothing"
	);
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

#[test]
fn an_object_recreated_under_a_dropped_name_starts_empty_with_no_side_state() {
	// Without a fresh identity per create, a re-created object would see the dropped one's rows, keys or ring head.
	for durability in ["volatile", "persistent"] {
		temp_dir(|dir| {
			let path = dir.join("recreate.reifydb");
			{
				let mut db = TestDb::builder().running_clock().sqlite_at(&path);
				db.admin("create namespace demo");
				for _ in 0..2 {
					db.admin(&format!(
						"create table demo::t {{ id: uint64 with {{ auto_increment }}, k: uint64 }} with {{ durability: {durability} }}"
					));
					db.admin("create primary key on demo::t { k }");
					db.admin(&format!(
						"create ringbuffer demo::r {{ id: uint64 }} with {{ capacity: 2, durability: {durability} }}"
					));
					db.admin(&format!(
						"create series demo::s {{ id: uint64 }} with {{ key: id, durability: {durability} }}"
					));
					db.query("from demo::t").assert().is_empty();
					db.query("from demo::r").assert().is_empty();
					db.query("from demo::s").assert().is_empty();
					db.command("insert demo::t [{ k: 7 }, { k: 8 }]");
					db.query("from demo::t filter id == 1 and k == 7").assert().row_count(1);
					db.command("insert demo::r [{ id: 1 }, { id: 2 }]");
					db.command("insert demo::s [{ id: 1 }, { id: 2 }]");
					db.query("from demo::r").assert().row_count(2);
					db.query("from demo::s").assert().row_count(2);
					db.admin("drop table demo::t");
					db.admin("drop ringbuffer demo::r");
					db.admin("drop series demo::s");
				}
				db.admin(&format!(
					"create ringbuffer demo::r {{ id: uint64 }} with {{ capacity: 2, durability: {durability} }}"
				));
				db.command("insert demo::r [{ id: 9 }]");
				db.stop();
			}
			let mut db = TestDb::builder().running_clock().sqlite_at(&path);
			db.query("from demo::r").assert().row_count(if durability == "volatile" {
				0
			} else {
				1
			});
			db.stop();
			Ok(())
		})
		.unwrap();
	}
}

#[test]
fn a_volatile_table_with_a_row_ttl_expires_only_its_own_new_rows_after_a_reopen() {
	// Without tolerating expiry entries of rows a restart dropped, the evictor fails or takes a row inside its ttl.
	temp_dir(|dir| {
		let path = dir.join("volatile_ttl.reifydb");
		{
			let mut db = lifecycle_db(&path, 0);
			db.admin("create namespace test");
			db.admin(
				"create table test::t { n: int32 } with { time: processing, row: { ttl: 10s }, durability: volatile }",
			);
			db.command("insert test::t [{ n: 1 }, { n: 2 }]");
			tick_seconds(&db, 6);
			assert_eq!(db.row_count("from test::t"), 2, "precondition: both rows are inside their ttl");
			db.engine().multi().store().flush_pending_blocking();
			db.stop();
		}
		let mut db = lifecycle_db(&path, 6);
		assert_eq!(db.row_count("from test::t"), 0, "a volatile table is empty after a restart");
		db.command("insert test::t [{ n: 3 }]");
		seed_canary(&db);
		tick_seconds(&db, 6);
		assert_evictor_ran(&db);
		assert_eq!(db.row_count("from test::t"), 1, "a row 6s old must outlive the expiry of the lost rows");
		tick_seconds(&db, 10);
		assert_eq!(db.row_count("from test::t"), 0, "a row written after the restart must expire on time");
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_partitioned_volatile_object_takes_rows_in_old_and_new_partitions_after_a_reopen() {
	// Without a registry that tolerates partitions whose rows a restart dropped, old partitions reject or hide
	// rows.
	for (word, ddl) in [
		(
			"table",
			"create table demo::p { region: utf8, n: uint64 } with { partition: { by: { region } }, durability: volatile }",
		),
		(
			"series",
			"create series demo::p { n: uint64, region: utf8 } with { key: n, partition: { by: { region } }, durability: volatile }",
		),
	] {
		temp_dir(|dir| {
			let path = dir.join("volatile_partitioned.reifydb");
			{
				let mut db = TestDb::builder().running_clock().sqlite_at(&path);
				db.admin("create namespace demo");
				db.admin(ddl);
				db.command("insert demo::p [{ region: 'eu', n: 1 }, { region: 'us', n: 2 }]");
				db.query("from demo::p").assert().row_count(2);
				db.stop();
			}
			let mut db = TestDb::builder().running_clock().sqlite_at(&path);
			assert_eq!(db.row_count("from demo::p"), 0, "a volatile {word} is empty after a restart");
			assert_eq!(db.row_count("from demo::p filter region == 'eu'"), 0, "{word}");
			db.command("insert demo::p [{ region: 'eu', n: 3 }, { region: 'ap', n: 4 }]");
			assert_eq!(db.row_count("from demo::p"), 2, "{word}: old and new partition both take a row");
			assert_eq!(db.row_count("from demo::p filter region == 'eu'"), 1, "{word}");
			assert_eq!(db.row_count("from demo::p filter region == 'ap'"), 1, "{word}");
			assert_eq!(db.row_count("from demo::p filter region == 'us'"), 0, "{word}");
			db.stop();
			Ok(())
		})
		.unwrap();
	}
}

#[test]
fn a_crash_keeps_the_persistent_half_and_drops_the_volatile_half_of_one_transaction() {
	// Without a recovery that accepts a commit record lacking its volatile deltas, a mixed transaction breaks
	// restart.
	temp_dir(|dir| {
		let live = dir.join("live");
		let crashed = dir.join("crashed");
		fs::create_dir_all(&live).unwrap();
		let open = |root: &Path| {
			TestDb::builder()
				.running_clock()
				.with_wal(|wal| wal.mode(WalMode::Sync))
				.with_config(ConfigKey::MultiFlushInterval, Value::duration_seconds(3600))
				.sqlite(SqliteConfig::new(root.join("mixed.reifydb")))
		};
		let mut db = open(&live);
		db.admin("create namespace demo");
		db.admin("create table demo::keep { id: uint64 }");
		db.admin("create table demo::gone { id: uint64 } with { durability: volatile }");
		db.command(
			"insert demo::keep [{ id: 1 }, { id: 2 }]; insert demo::gone [{ id: 1 }, { id: 2 }, { id: 3 }]",
		);
		db.command("insert demo::gone [{ id: 4 }]");
		db.command("insert demo::keep [{ id: 3 }]");
		db.query("from demo::gone").assert().row_count(4);
		copy_tree(&live, &crashed);
		db.stop();

		let mut db = open(&crashed);
		db.query("from demo::keep").assert().row_count(3);
		db.query("from demo::gone").assert().is_empty();
		db.command("insert demo::keep [{ id: 4 }]; insert demo::gone [{ id: 5 }]");
		db.query("from demo::keep").assert().row_count(4);
		db.query("from demo::gone").assert().row_count(1);
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_volatile_table_with_auto_increment_and_a_dictionary_is_writable_after_a_reopen() {
	// Without side state that tolerates the lost rows, a reopened volatile table fails on its sequence or
	// dictionary.
	temp_dir(|dir| {
		let path = dir.join("volatile_side_state.reifydb");
		{
			let mut db = TestDb::builder().running_clock().sqlite_at(&path);
			db.admin("create namespace demo");
			db.admin("create dictionary demo::syms for utf8 as uint32");
			db.admin(
				"create table demo::t { id: uint64 with { auto_increment }, sym: utf8 with { dictionary: demo::syms } } with { durability: volatile }",
			);
			db.command("insert demo::t [{ sym: 'wsol' }, { sym: 'usdc' }]");
			db.query("from demo::t filter id == 2 and sym == 'usdc'").assert().row_count(1);
			db.stop();
		}
		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		db.query("from demo::t").assert().is_empty();
		db.command("insert demo::t [{ sym: 'usdc' }, { sym: 'bonk' }]");
		db.query("from demo::t").assert().row_count(2);
		db.query("from demo::t filter sym == 'usdc'").assert().row_count(1);
		db.query("from demo::t filter sym == 'bonk'").assert().row_count(1);
		db.query("from demo::t filter id == 3 or id == 4").assert().row_count(2);
		db.stop();
		Ok(())
	})
	.unwrap();
}
