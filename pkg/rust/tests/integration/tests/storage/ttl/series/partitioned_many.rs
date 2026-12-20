// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::{prelude::*, tempdir::temp_dir};

use crate::storage::ttl::{
	PARTITIONS, STRADDLE_TTL_SECS, age_past, age_past_ttl, assert_evictor_ran, await_evicted, await_survivor,
	seed_canary, spread, ttl_db,
};

const DDL: &str = "create series test::s { ts: int64, p: utf8, n: int32 } with { time: processing, key: ts, row: { ttl: %TTL%s }, partition: { by: { p } } }";

fn ddl(ttl: &str) -> String {
	DDL.replace("%TTL%", ttl)
}

#[test]
fn many_partitions_survive_while_every_row_is_inside_the_ttl() {
	// Partition count must not push any group past a cutoff it has not reached.
	temp_dir(|dir| {
		let path = dir.join("ttl_many_series_none.reifydb");

		let mut db = ttl_db(&path, []);
		db.admin("create namespace test");
		db.admin(&ddl("3600"));
		db.command(&spread("test::s", "ts: 1, ", "p", PARTITIONS, 0));
		seed_canary(&db);

		assert_evictor_ran(&db);
		assert_eq!(
			db.row_count("from test::s"),
			PARTITIONS * 2,
			"a live evictor must leave every in ttl row alone"
		);
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn many_partitions_drain_completely_once_every_row_expires() {
	// One missed partition among many is invisible in aggregate counts unless the target is zero.
	temp_dir(|dir| {
		let path = dir.join("ttl_many_series_full.reifydb");

		let mut db = ttl_db(&path, []);
		db.admin("create namespace test");
		db.admin(&ddl("1"));
		db.command(&spread("test::s", "ts: 1, ", "p", PARTITIONS, 0));
		assert_eq!(db.row_count("from test::s"), PARTITIONS * 2);

		age_past_ttl(&db);
		await_evicted(&db, "from test::s", 0);
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn many_partitions_evict_only_the_aged_half() {
	// A shared batch spanning both ages must split cleanly, or fresh rows die with the old ones.
	temp_dir(|dir| {
		let path = dir.join("ttl_many_series_partial.reifydb");

		let mut db = ttl_db(&path, []);
		db.admin("create namespace test");
		db.admin(&ddl("10"));
		db.command(&spread("test::s", "ts: 1, ", "old", 32, 0));

		age_past(&db, STRADDLE_TTL_SECS);
		db.command(&spread("test::s", "ts: 2, ", "new", 32, 1000));

		await_survivor(&db, "from test::s", 64);
		assert_eq!(
			db.row_count("from test::s filter n >= 1000"),
			64,
			"every younger partition must survive intact"
		);
		db.stop();
		Ok(())
	})
	.unwrap();
}
