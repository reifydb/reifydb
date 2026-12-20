// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::{prelude::*, tempdir::temp_dir};

use crate::storage::ttl::{age_past_ttl, assert_evictor_ran, await_evicted, seed_canary, ttl_db};

const DDL: &str = "create series test::s { ts: int64, n: int32 } with { time: processing, key: ts, row: { ttl: 1s } }";

#[test]
fn expired_rows_are_evicted_and_stay_gone_after_reopen() {
	// An unpartitioned series is keyed differently from a table, so its eviction path is its own.
	temp_dir(|dir| {
		let path = dir.join("ttl_series_unpartitioned_reopen.reifydb");

		{
			let mut db = ttl_db(&path, []);
			db.admin("create namespace test");
			db.admin(DDL);
			db.command("insert test::s [{ ts: 1, n: 1 }, { ts: 2, n: 2 }, { ts: 3, n: 3 }]");
			assert_eq!(db.row_count("from test::s"), 3);

			age_past_ttl(&db);
			await_evicted(&db, "from test::s", 0);
			db.stop();
		}

		{
			let mut db = ttl_db(&path, []);
			assert_eq!(db.row_count("from test::s"), 0, "evicted series rows must not survive in sqlite");
			db.stop();
		}
		Ok(())
	})
	.unwrap();
}

#[test]
fn rows_inside_the_ttl_are_not_evicted() {
	// Nothing may be dropped on a guess about age.
	temp_dir(|dir| {
		let path = dir.join("ttl_series_unpartitioned_live.reifydb");

		let mut db = ttl_db(&path, []);
		db.admin("create namespace test");
		seed_canary(&db);
		db.admin(
			"create series test::live { ts: int64, n: int32 } with { time: processing, key: ts, row: { ttl: 1h } }",
		);
		db.command("insert test::live [{ ts: 1, n: 1 }, { ts: 2, n: 2 }]");

		age_past_ttl(&db);
		assert_evictor_ran(&db);
		assert_eq!(db.row_count("from test::live"), 2, "a 1h ttl must survive a tick seconds later");
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn writes_after_an_eviction_are_readable() {
	// Series metadata is rewritten in the eviction commit; a stale row count strands later writes.
	temp_dir(|dir| {
		let path = dir.join("ttl_series_unpartitioned_rewrite.reifydb");

		let mut db = ttl_db(&path, []);
		db.admin("create namespace test");
		db.admin(DDL);
		db.command("insert test::s [{ ts: 1, n: 1 }, { ts: 2, n: 2 }]");

		age_past_ttl(&db);
		await_evicted(&db, "from test::s", 0);

		db.command("insert test::s [{ ts: 10, n: 10 }]");
		assert_eq!(db.row_count("from test::s"), 1, "a write after an eviction must be readable");
		db.stop();
		Ok(())
	})
	.unwrap();
}
