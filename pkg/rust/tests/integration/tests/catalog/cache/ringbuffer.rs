// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::model::common::CommitVersion;
use reifydb_testing::{db::TestDb, prelude::*};

#[test]
fn create_ringbuffer_propagates_to_materialized_cache() {
	let db = TestDb::builder().running_clock().memory();

	db.admin("create namespace demo");
	db.admin("create ringbuffer demo::rb { id: uint64 } with { capacity: 10 }");

	let cat = db.catalog();
	let mat = cat.cache();
	let ns = mat.find_namespace_by_name_at("demo", CommitVersion(u64::MAX)).unwrap();
	let rb = mat.find_ringbuffer_by_name_at(ns.id(), "rb", CommitVersion(u64::MAX)).unwrap();
	assert_eq!(rb.name, "rb");
	assert_eq!(rb.namespace, ns.id());
	assert_eq!(rb.capacity, 10);
}
