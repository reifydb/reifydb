// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{cache::CatalogCache, catalog::Catalog};
use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField};
use reifydb_test_harness::engine::TestEngine;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::{identity::IdentityId, value_type::ValueType};

fn fields(name: &str) -> Vec<RowShapeField> {
	vec![RowShapeField::of(name, ValueType::Int64), RowShapeField::of("payload", ValueType::Utf8)]
}

#[test]
fn the_same_fields_register_once() {
	// a second id for the same layout would split one table's rows across two registry entries
	let t = TestEngine::new();
	let catalog = t.catalog();

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let first = catalog
		.get_or_create_row_shape(&mut Transaction::Admin(&mut txn), RowFamily::Table, fields("id"))
		.unwrap();
	let again = catalog
		.get_or_create_row_shape(&mut Transaction::Admin(&mut txn), RowFamily::Table, fields("id"))
		.unwrap();
	assert_eq!(first.id(), again.id(), "the same transaction must find the shape it just registered");
	txn.commit().unwrap();

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let later = catalog
		.get_or_create_row_shape(&mut Transaction::Admin(&mut txn), RowFamily::Table, fields("id"))
		.unwrap();
	assert_eq!(first.id(), later.id(), "a later transaction must find the committed shape through its fingerprint");
}

#[test]
fn different_shapes_get_different_ids() {
	// a shared id would decode a series row with a table's layout, or one table version with another's
	let t = TestEngine::new();
	let catalog = t.catalog();
	let mut txn = t.begin_admin(IdentityId::system()).unwrap();

	let table = catalog
		.get_or_create_row_shape(&mut Transaction::Admin(&mut txn), RowFamily::Table, fields("id"))
		.unwrap();
	let series = catalog
		.get_or_create_row_shape(&mut Transaction::Admin(&mut txn), RowFamily::Series, fields("id"))
		.unwrap();
	let renamed = catalog
		.get_or_create_row_shape(&mut Transaction::Admin(&mut txn), RowFamily::Table, fields("key"))
		.unwrap();

	assert_ne!(table.id(), series.id(), "two families over the same fields are two shapes");
	assert_ne!(table.id(), renamed.id(), "a renamed field is a new shape");
	assert_ne!(series.id(), renamed.id());
}

#[test]
fn a_write_never_registers_a_shape() {
	// a command that minted ids would race its own ddl and leave rows under a shape no admin ever committed
	let t = TestEngine::new();
	let catalog = t.catalog();

	let mut txn = t.begin_command(IdentityId::system()).unwrap();
	let created =
		catalog.get_or_create_row_shape(&mut Transaction::Command(&mut txn), RowFamily::Table, fields("id"));
	assert!(created.is_err(), "a command transaction must refuse to register a shape");
	let found = catalog.find_row_shape(&mut Transaction::Command(&mut txn), RowFamily::Table, fields("id"));
	assert!(found.is_err(), "a missing shape on the write path is an internal error, never a silent default");
	drop(txn);

	let refused = RowShape::new(RowFamily::Table, fields("id")).fingerprint();
	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	assert!(
		catalog.list_row_shapes(&mut Transaction::Admin(&mut txn))
			.iter()
			.all(|shape| shape.fingerprint() != refused),
		"the refused command must not have left a registered shape behind"
	);
}

#[test]
fn a_shape_reloads_by_id_after_the_cache_is_cleared() {
	// a restart starts from an empty cache, so a stored row's id must resolve from the store alone
	let t = TestEngine::new();
	let catalog = t.catalog();

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let registered = catalog
		.get_or_create_row_shape(&mut Transaction::Admin(&mut txn), RowFamily::RingBuffer, fields("id"))
		.unwrap();
	txn.commit().unwrap();

	let cold = Catalog::new(CatalogCache::new());
	let mut query = t.begin_query(IdentityId::system()).unwrap();
	let reloaded =
		cold.get_or_load_row_shape(registered.id(), &mut Transaction::Query(&mut query)).unwrap().unwrap();

	assert_eq!(reloaded.family(), RowFamily::RingBuffer);
	assert_eq!(reloaded.fingerprint(), registered.fingerprint());
	assert_eq!(reloaded.fields(), registered.fields());
}

#[test]
fn a_column_added_by_alter_is_writable_at_once() {
	// a write only looks shapes up, so an alter that skipped registration would fail its first insert
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE alt");
	t.admin("CREATE TABLE alt::t { id: int32 }");
	t.admin("ALTER TABLE alt::t ADD COLUMN extra: Option(int32)");

	t.command("INSERT alt::t [{ id: 1, extra: 9 }]");
	let out: String = t.query("FROM alt::t").iter().map(|frame| frame.to_string()).collect();
	assert!(out.contains('9'), "the written row must read back: {out}");
}

#[test]
fn a_column_renamed_by_alter_is_writable_at_once() {
	// a renamed field is a new fingerprint, so the rename must register it before any write arrives
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE alt");
	t.admin("CREATE TABLE alt::t { id: int32, val: int32 }");
	t.admin("ALTER TABLE alt::t RENAME COLUMN val TO amount");

	t.command("INSERT alt::t [{ id: 1, amount: 9 }]");
	let out: String = t.query("FROM alt::t").iter().map(|frame| frame.to_string()).collect();
	assert!(out.contains('9'), "the written row must read back: {out}");
}
