// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::model::common::CommitVersion;
use reifydb_testing::{db::TestDb, prelude::*};

#[test]
fn create_series_propagates_to_materialized_cache() {
	let db = TestDb::builder().running_clock().memory();

	db.admin("create namespace demo");
	db.admin("create series demo::s { ts: datetime, v: int16 } with { key: ts }");

	let cat = db.catalog();
	let mat = cat.cache();
	let ns = mat.find_namespace_by_name_at("demo", CommitVersion(u64::MAX)).unwrap();
	let series = mat.find_series_by_name_at(ns.id(), "s", CommitVersion(u64::MAX)).unwrap();
	assert_eq!(series.name, "s");
	assert_eq!(series.namespace, ns.id());
	assert_eq!(series.key.column(), "ts");
}
