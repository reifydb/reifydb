// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::{assert::FrameAssert, db::TestDb, prelude::*, tempdir::temp_dir};

#[test]
fn persistent_false_rows_are_not_durable_after_reopen() {
	temp_dir(|dir| {
		let path = dir.join("persist_durable.reifydb");

		{
			let mut db = TestDb::builder().running_clock().sqlite_at(&path);

			db.admin("create namespace demo");
			db.admin("create table demo::keep { id: uint64 }");
			db.admin(
				"create table demo::transient { id: uint64 } with { time: processing, row: { ttl: 1h, persistent: false } }",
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
			// persistent: false rows were never written to sqlite, so they are gone after reopen
			db.query("from demo::transient").assert().is_empty();

			db.stop();
		}
		Ok(())
	})
	.unwrap();
}

#[test]
fn persistent_false_rows_stay_queryable_after_a_flush_while_the_process_lives() {
	// A flush that evicts the only copy of a non-persistent row loses it long before its ttl or a restart.
	temp_dir(|dir| {
		let mut db = TestDb::builder().running_clock().sqlite_at(&dir.join("persist_flush.reifydb"));
		db.admin("create namespace demo");
		db.admin(
			"create table demo::transient { id: uint64 } with { time: processing, row: { ttl: 1h, persistent: false } }",
		);
		db.command("insert demo::transient [{ id: 1 }, { id: 2 }, { id: 3 }]");

		db.run_maintenance(std::time::Duration::from_secs(5));

		db.query("from demo::transient").assert().row_count(3);
		db.stop();
		Ok(())
	})
	.unwrap();
}
