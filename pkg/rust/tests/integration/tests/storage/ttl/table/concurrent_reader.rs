// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
use reifydb::IdentityId;
use reifydb_testing::{prelude::*, tempdir::temp_dir};

use crate::storage::ttl::{age_past_ttl, await_evicted, ttl_db};

#[test]
fn eviction_is_not_bound_by_a_held_reader() {
	// Row ttl resolves on wall clock alone, so no reader may ever enter its cutoff.
	temp_dir(|dir| {
		let path = dir.join("ttl_reader_table.reifydb");

		let mut db = ttl_db(&path, []);
		db.admin("create namespace test");
		db.admin("create table test::t { n: int32 } with { time: processing, row: { ttl: 1s } }");
		db.command("insert test::t [{ n: 1 }, { n: 2 }, { n: 3 }]");

		let reader = db.engine().begin_query(IdentityId::root()).unwrap();
		let (_version, lease) = db.engine().acquire_current_snapshot_lease().unwrap();
		assert!(
			db.engine().multi().leases().active_min().is_some(),
			"the lease must be active or this proves nothing"
		);

		age_past_ttl(&db);
		await_evicted(&db, "from test::t", 0);

		drop(lease);
		drop(reader);
		assert_eq!(db.row_count("from test::t"), 0, "releasing the reader must not resurrect evicted rows");
		db.stop();
		Ok(())
	})
	.unwrap();
}
