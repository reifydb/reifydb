// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{core::common::CommitVersion, testing::db::TestDb};

#[test]
fn create_namespace_propagates_to_materialized_cache() {
	let db = TestDb::builder().running_clock().memory(|builder| builder);

	db.admin("create namespace demo");

	let ns = db.catalog().cache().find_namespace_by_name_at("demo", CommitVersion(u64::MAX)).unwrap();
	assert_eq!(ns.name(), "demo");
}
