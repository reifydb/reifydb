// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{catalog::cache_of, model::common::CommitVersion};
use reifydb_testing::{db::TestDb, prelude::*};

#[test]
fn create_enum_propagates_to_materialized_cache() {
	let db = TestDb::builder().running_clock().memory();

	db.admin("create namespace demo");
	db.admin("create enum demo::status { Active, Inactive }");

	let cat = db.catalog();
	let mat = cache_of(&cat);
	let ns = mat.find_namespace_by_name_at("demo", CommitVersion(u64::MAX)).unwrap();
	let st = mat.find_sumtype_by_name_at(ns.id(), "status", CommitVersion(u64::MAX)).unwrap();
	assert_eq!(st.name, "status");
	assert_eq!(st.namespace, ns.id());
	let names: Vec<&str> = st.variants.iter().map(|v| v.name.as_str()).collect();
	assert_eq!(names, vec!["active", "inactive"]);
}
