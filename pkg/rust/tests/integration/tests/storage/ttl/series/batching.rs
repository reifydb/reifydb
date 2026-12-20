// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::{prelude::*, tempdir::temp_dir};

use crate::storage::ttl::{
	BACKLOG_ROWS, age_past_ttl, await_drained, backlog, flush_to_disk, one_row_per_tick, settle, ttl_db,
};

#[test]
fn a_backlog_larger_than_the_tick_budget_drains_across_ticks() {
	// The cursor must survive between ticks, or every pass restarts and the backlog never ends.
	temp_dir(|dir| {
		let path = dir.join("ttl_batching_series.reifydb");

		let mut db = ttl_db(&path, one_row_per_tick());
		db.admin("create namespace test");
		db.admin(
			"create series test::s { ts: int64, n: int32 } with { time: processing, key: ts, row: { ttl: 1s } }",
		);
		db.command(&backlog("test::s", "ts: 1, "));
		assert_eq!(db.row_count("from test::s"), BACKLOG_ROWS);
		flush_to_disk(&db);

		age_past_ttl(&db);
		settle(&db);
		assert_eq!(
			db.row_count("from test::s"),
			BACKLOG_ROWS - 1,
			"a one row tick budget must evict exactly one row per tick"
		);

		await_drained(&db, "from test::s", 0);
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_partitioned_backlog_larger_than_the_tick_budget_drains_across_ticks() {
	// Partitioned series take the indexed path while unpartitioned ones full scan, so both must resume.
	temp_dir(|dir| {
		let path = dir.join("ttl_batching_series_partitioned.reifydb");

		let mut db = ttl_db(&path, one_row_per_tick());
		db.admin("create namespace test");
		db.admin(
			"create series test::s { ts: int64, p: utf8, n: int32 } with { time: processing, key: ts, row: { ttl: 1s }, partition: { by: { p } } }",
		);
		db.command(
			"insert test::s [{ ts: 1, p: \"a\", n: 1 }, { ts: 2, p: \"a\", n: 2 }, { ts: 3, p: \"b\", n: 3 }, { ts: 4, p: \"b\", n: 4 }]",
		);
		assert_eq!(db.row_count("from test::s"), 4);

		age_past_ttl(&db);
		await_drained(&db, "from test::s", 0);
		db.stop();
		Ok(())
	})
	.unwrap();
}
