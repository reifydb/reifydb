// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{catalog::cache_of, model::common::CommitVersion};
use reifydb_testing::{db::TestDb, prelude::*};

#[test]
fn create_view_propagates_to_materialized_cache() {
	let db = TestDb::builder().running_clock().memory();

	db.admin("create namespace demo");
	db.admin("create table demo::t { id: uint64 }");
	db.admin("create view demo::v { id: uint64 } as { from demo::t }");

	let cat = db.catalog();
	let mat = cache_of(&cat);
	let ns = mat.find_namespace_by_name_at("demo", CommitVersion(u64::MAX)).unwrap();
	let view = mat.find_view_by_name_at(ns.id(), "v", CommitVersion(u64::MAX)).unwrap();
	assert_eq!(view.name(), "v");
	assert_eq!(view.namespace(), ns.id());
}
