// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::{prelude::*, tempdir::temp_dir};

use crate::storage::ttl::{
	STRADDLE_TTL_SECS, age_past, age_past_ttl, assert_evictor_ran, await_evicted, await_survivor, seed_canary,
	ttl_db,
};

const DDL: &str = "create table test::t { region: utf8, n: int32 } with { time: processing, row: { ttl: 1s }, partition: { by: { region } } }";

#[test]
fn expired_rows_are_evicted_from_every_partition_and_stay_gone_after_reopen() {
	// A partitioned table uses a different keyspace, so it needs its own durability proof.
	temp_dir(|dir| {
		let path = dir.join("ttl_table_partitioned_reopen.reifydb");

		{
			let mut db = ttl_db(&path, []);
			db.admin("create namespace test");
			db.admin(DDL);
			db.command(
				"insert test::t [{ region: \"us\", n: 1 }, { region: \"eu\", n: 2 }, { region: \"us\", n: 3 }]",
			);
			assert_eq!(db.row_count("from test::t"), 3);

			age_past_ttl(&db);
			await_evicted(&db, "from test::t", 0);
			db.stop();
		}

		{
			let mut db = ttl_db(&path, []);
			assert_eq!(
				db.row_count("from test::t"),
				0,
				"no partition may resurrect rows from the persistent tier"
			);
			db.stop();
		}
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_partition_written_after_the_cutoff_survives_while_the_older_one_is_evicted() {
	// Partitions share one expiry index, so a misapplied answer would take live rows too.
	temp_dir(|dir| {
		let path = dir.join("ttl_table_partitioned_straddle.reifydb");

		let mut db = ttl_db(&path, []);
		db.admin("create namespace test");
		db.admin("create table test::t { region: utf8, n: int32 } with { time: processing, row: { ttl: 10s }, partition: { by: { region } } }");
		db.command("insert test::t [{ region: \"old\", n: 1 }, { region: \"old\", n: 2 }]");

		age_past(&db, STRADDLE_TTL_SECS);
		db.command("insert test::t [{ region: \"new\", n: 3 }]");

		await_survivor(&db, "from test::t", 1);
		assert_eq!(
			db.row_count("from test::t filter region == \"new\""),
			1,
			"only the partition written after the cutoff may survive"
		);
		assert_eq!(db.row_count("from test::t filter region == \"old\""), 0, "the aged partition must be emptied");
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn rows_inside_the_ttl_are_not_evicted_from_any_partition() {
	// A per-object cutoff instead of a per-row one would empty every partition at once.
	temp_dir(|dir| {
		let path = dir.join("ttl_table_partitioned_live.reifydb");

		let mut db = ttl_db(&path, []);
		db.admin("create namespace test");
		seed_canary(&db);
		db.admin(
			"create table test::live { region: utf8, n: int32 } with { time: processing, row: { ttl: 1h }, partition: { by: { region } } }",
		);
		db.command("insert test::live [{ region: \"us\", n: 1 }, { region: \"eu\", n: 2 }]");

		age_past_ttl(&db);
		assert_evictor_ran(&db);
		assert_eq!(db.row_count("from test::live"), 2, "a 1h ttl must outlive a tick that runs seconds later");
		db.stop();
		Ok(())
	})
	.unwrap();
}
