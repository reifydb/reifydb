// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{
	Params,
	core::{common::CommitVersion, interface::catalog::storage::StorageId},
	testing::db::TestDb,
	value::value::duration::Duration,
};

#[test]
fn create_table_with_row_settings_propagates_to_materialized_cache() {
	let db = TestDb::builder().running_clock().memory(|builder| builder);

	db.admin("create namespace demo");
	db.admin("create table demo::t { id: uint64 } with { time: processing, row: { ttl: 1m } }");

	let cat = db.catalog();
	let mat = cat.cache();
	let ns = mat.find_namespace_by_name_at("demo", CommitVersion(u64::MAX)).unwrap();
	let table = mat.find_table_by_name_at(ns.id(), "t", CommitVersion(u64::MAX)).unwrap();
	let settings = mat.find_row_settings(StorageId::Table(table.id)).unwrap();
	let ttl = settings.ttl.expect("ttl should be set");
	assert_eq!(ttl.duration, Duration::from_minutes(1).unwrap());
	assert!(settings.persistent, "persistent defaults to true when omitted");
}

#[test]
fn create_table_persistent_false_propagates_to_materialized_cache() {
	let db = TestDb::builder().running_clock().memory(|builder| builder);

	db.admin("create namespace demo");
	db.admin("create table demo::t { id: uint64 } with { time: processing, row: { ttl: 1m, persistent: false } }");

	let cat = db.catalog();
	let mat = cat.cache();
	let ns = mat.find_namespace_by_name_at("demo", CommitVersion(u64::MAX)).unwrap();
	let table = mat.find_table_by_name_at(ns.id(), "t", CommitVersion(u64::MAX)).unwrap();
	let settings = mat.find_row_settings(StorageId::Table(table.id)).unwrap();
	assert!(!settings.persistent, "persistent: false should be stored");
	assert_eq!(settings.ttl.expect("ttl should be set").duration, Duration::from_minutes(1).unwrap());
}

#[test]
fn create_table_persistent_false_without_ttl_is_rejected() {
	let db = TestDb::builder().running_clock().memory(|builder| builder);

	db.admin("create namespace demo");
	let result = db
		.admin_as_root("create table demo::t { id: uint64 } with { row: { persistent: false } }", Params::None);
	assert!(result.is_err(), "persistent: false without a ttl must be rejected");
}
