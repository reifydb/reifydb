// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{
	model::{
		common::CommitVersion,
		interface::catalog::{id::durability::Durability, storage::StorageId},
	},
	value::value::duration::Duration,
};
use reifydb_testing::{db::TestDb, prelude::*};

#[test]
fn create_table_with_row_settings_propagates_to_materialized_cache() {
	let db = TestDb::builder().running_clock().memory();

	db.admin("create namespace demo");
	db.admin("create table demo::t { id: uint64 } with { time: processing, row: { ttl: 1m } }");

	let cat = db.catalog();
	let mat = cat.cache();
	let ns = mat.find_namespace_by_name_at("demo", CommitVersion(u64::MAX)).unwrap();
	let table = mat.find_table_by_name_at(ns.id(), "t", CommitVersion(u64::MAX)).unwrap();
	let settings = mat.find_row_settings(StorageId::Table(table.id)).unwrap();
	let ttl = settings.ttl.expect("ttl should be set");
	assert_eq!(ttl.duration, Duration::from_minutes(1).unwrap());
	assert_eq!(table.id.durability(), Durability::Persistent, "durability defaults to persistent when omitted");
}

#[test]
fn create_table_volatile_propagates_to_materialized_cache() {
	let db = TestDb::builder().running_clock().memory();

	db.admin("create namespace demo");
	db.admin(
		"create table demo::t { id: uint64 } with { time: processing, durability: volatile, row: { ttl: 1m } }",
	);

	let cat = db.catalog();
	let mat = cat.cache();
	let ns = mat.find_namespace_by_name_at("demo", CommitVersion(u64::MAX)).unwrap();
	let table = mat.find_table_by_name_at(ns.id(), "t", CommitVersion(u64::MAX)).unwrap();
	let settings = mat.find_row_settings(StorageId::Table(table.id)).unwrap();
	assert_eq!(table.id.durability(), Durability::Volatile, "durability: volatile should be stored on the id");
	assert_eq!(settings.ttl.expect("ttl should be set").duration, Duration::from_minutes(1).unwrap());
}

#[test]
fn create_table_volatile_without_ttl_is_accepted() {
	// Without this a volatile table still needs a ttl and the two settings are not independent.
	let db = TestDb::builder().running_clock().memory();

	db.admin("create namespace demo");
	db.admin("create table demo::t { id: uint64 } with { durability: volatile }");

	let cat = db.catalog();
	let mat = cat.cache();
	let ns = mat.find_namespace_by_name_at("demo", CommitVersion(u64::MAX)).unwrap();
	let table = mat.find_table_by_name_at(ns.id(), "t", CommitVersion(u64::MAX)).unwrap();
	assert_eq!(
		table.id.durability(),
		Durability::Volatile,
		"a volatile table without a ttl must be created volatile"
	);
	assert!(mat.find_row_settings(StorageId::Table(table.id)).is_none(), "no ttl was declared, so no row settings");
}
