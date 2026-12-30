// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{catalog::cache_of, model::common::CommitVersion};
use reifydb_testing::{db::TestDb, prelude::*};

#[test]
fn create_procedure_propagates_to_materialized_cache() {
	let db = TestDb::builder().running_clock().memory();

	db.admin("create namespace demo");
	db.admin("create procedure demo::greet as { \"hi\" }");

	let cat = db.catalog();
	let mat = cache_of(&cat);
	let ns = mat.find_namespace_by_name_at("demo", CommitVersion(u64::MAX)).unwrap();
	let proc = mat.find_procedure_by_name_at(ns.id(), "greet", CommitVersion(u64::MAX)).unwrap();
	assert_eq!(proc.name(), "greet");
	assert_eq!(proc.namespace(), ns.id());
}
