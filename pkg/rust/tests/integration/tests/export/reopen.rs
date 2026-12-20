// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::{assert::rows, db::TestDb, prelude::*, tempdir::temp_dir};

#[test]
fn ringbuffer_scans_after_sqlite_reopen() {
	// A reopen must repopulate each object's columns in the catalog cache; ring buffers cached
	// empty columns instead, so the scan failed on a column-count mismatch.
	temp_dir(|dir| {
		let path = dir.join("reopen_rb.reifydb");

		let before = {
			let mut db = TestDb::builder().running_clock().sqlite_at(&path);
			db.admin(
				"create namespace p; create ringbuffer p::rb { id: int32, msg: utf8 } with { capacity: 3 };",
			);
			db.command("insert p::rb [{ id: 1, msg: 'a' }, { id: 2, msg: 'b' }, { id: 3, msg: 'c' }];");
			let before = rows(&db.query("from p::rb"));
			db.stop();
			before
		};
		assert_eq!(before.len(), 3, "ring buffer should have 3 rows before reopen");

		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		let after = rows(&db.query("from p::rb"));
		db.stop();

		assert_eq!(before, after, "ring buffer rows must be identical after reopen");
		Ok(())
	})
	.unwrap();
}

#[test]
fn series_scans_after_sqlite_reopen() {
	temp_dir(|dir| {
		let path = dir.join("reopen_series.reifydb");

		let before = {
			let mut db = TestDb::builder().running_clock().sqlite_at(&path);
			db.admin(
				"create namespace p; create series p::s { ts: datetime, v: int32 } with { key: ts, precision: millisecond };",
			);
			db.command(
				"insert p::s [{ ts: @2024-01-01T00:00:00Z, v: 1 }, { ts: @2024-01-01T00:00:01Z, v: 2 }];",
			);
			let before = rows(&db.query("from p::s"));
			db.stop();
			before
		};
		assert_eq!(before.len(), 2, "series should have 2 rows before reopen");

		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		let after = rows(&db.query("from p::s"));
		db.stop();

		assert_eq!(before, after, "series rows must be identical after reopen");
		Ok(())
	})
	.unwrap();
}

#[test]
fn queue_definition_survives_sqlite_reopen() {
	// A queue carries no rows, so the reopen risk is the definition itself: left out of the cache
	// loader it vanishes from system::queues after a restart while still holding its keys on disk.
	// The declared options must survive too, since the scheduling lane reads them from the cache.
	temp_dir(|dir| {
		let path = dir.join("reopen_queue.reifydb");

		let before = {
			let mut db = TestDb::builder().running_clock().sqlite_at(&path);
			db.admin(
				"create namespace p; create queue p::jobs { id: int32, msg: utf8 } with { fifo: { ordered_by: msg } };",
			);
			let before = rows(&db.query("from system::queues"));
			db.stop();
			before
		};
		assert_eq!(before.len(), 1, "system::queues should list the queue before reopen");

		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		let after = rows(&db.query("from system::queues"));
		db.stop();

		assert_eq!(before, after, "the queue definition must be identical after reopen");
		Ok(())
	})
	.unwrap();
}

#[test]
fn dropped_queue_stays_gone_after_sqlite_reopen() {
	// A stale cache entry rebuilt from a leftover key on disk would resurrect the dropped queue.
	temp_dir(|dir| {
		let path = dir.join("reopen_queue_dropped.reifydb");

		{
			let mut db = TestDb::builder().running_clock().sqlite_at(&path);
			db.admin("create namespace p; create queue p::jobs { id: int32 } with { fifo: {} };");
			db.admin("drop queue p::jobs;");
			assert_eq!(rows(&db.query("from system::queues")).len(), 0);
			db.stop();
		}

		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		let after = rows(&db.query("from system::queues"));
		db.stop();

		assert!(after.is_empty(), "a dropped queue must not come back after reopen, got: {after:?}");
		Ok(())
	})
	.unwrap();
}
