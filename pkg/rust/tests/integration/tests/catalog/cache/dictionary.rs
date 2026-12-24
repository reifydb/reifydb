// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{model::common::CommitVersion, value::value::value_type::ValueType};
use reifydb_testing::{db::TestDb, prelude::*};

#[test]
fn create_dictionary_propagates_to_materialized_cache() {
	let db = TestDb::builder().running_clock().memory();

	db.admin("create namespace demo");
	db.admin("create dictionary demo::d for utf8 as uint32");

	let cat = db.catalog();
	let mat = cat.cache();
	let ns = mat.find_namespace_by_name_at("demo", CommitVersion(u64::MAX)).unwrap();
	let dict = mat.find_dictionary_by_name_at(ns.id(), "d", CommitVersion(u64::MAX)).unwrap();
	assert_eq!(dict.name, "d");
	assert_eq!(dict.namespace, ns.id());
	assert_eq!(dict.value_type, ValueType::Utf8);
	assert_eq!(dict.id_type, ValueType::Uint32);
}
