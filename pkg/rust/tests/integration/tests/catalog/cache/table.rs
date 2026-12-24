// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::model::common::CommitVersion;
use reifydb_testing::{db::TestDb, prelude::*};

#[test]
fn create_table_propagates_to_materialized_cache() {
	let db = TestDb::builder().running_clock().memory();

	db.admin("create namespace demo");
	db.admin("create table demo::t { id: uint64 }");

	let cat = db.catalog();
	let mat = cat.cache();
	let ns = mat.find_namespace_by_name_at("demo", CommitVersion(u64::MAX)).unwrap();
	let table = mat.find_table_by_name_at(ns.id(), "t", CommitVersion(u64::MAX)).unwrap();
	assert_eq!(table.name, "t");
	assert_eq!(table.namespace, ns.id());
}
