// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_impl::{cache::CatalogCache, catalog::CatalogImpl};
use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField};
use reifydb_model::interface::catalog::{id::object::TableId, storage::StorageId};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::value::{identity::IdentityId, value_type::ValueType};

const OWNER: StorageId = StorageId::Table(TableId::persistent(1));

fn fields(name: &str) -> Vec<RowShapeField> {
	vec![RowShapeField::of(name, ValueType::Int64), RowShapeField::of("payload", ValueType::Utf8)]
}

#[test]
fn different_shapes_get_different_ids() {
	// a shared id would decode a series row with a table's layout, or one table version with another's
	let t = TestEngine::new();
	let catalog = t.catalog();
	let mut txn = t.begin_admin(IdentityId::system()).unwrap();

	let table = catalog
		.register_row_shape(&mut Transaction::Admin(&mut txn), OWNER, RowFamily::Table, fields("id"))
		.unwrap();
	let series = catalog
		.register_row_shape(&mut Transaction::Admin(&mut txn), OWNER, RowFamily::Series, fields("id"))
		.unwrap();
	let renamed = catalog
		.register_row_shape(&mut Transaction::Admin(&mut txn), OWNER, RowFamily::Table, fields("key"))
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
		catalog.register_row_shape(&mut Transaction::Command(&mut txn), OWNER, RowFamily::Table, fields("id"));
	assert!(created.is_err(), "a command transaction must refuse to register a shape");
	drop(txn);

	let refused = RowShape::new(RowFamily::Table, fields("id"));
	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	assert!(
		catalog.list_row_shapes(&mut Transaction::Admin(&mut txn))
			.iter()
			.all(|shape| *shape.shape() != refused),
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
		.register_row_shape(&mut Transaction::Admin(&mut txn), OWNER, RowFamily::RingBuffer, fields("id"))
		.unwrap();
	txn.commit().unwrap();

	let cold = CatalogImpl::new(CatalogCache::new());
	let mut query = t.begin_query(IdentityId::system()).unwrap();
	let reloaded =
		cold.get_or_load_row_shape(registered.id(), &mut Transaction::Query(&mut query)).unwrap().unwrap();

	assert_eq!(reloaded.family(), RowFamily::RingBuffer);
	assert_eq!(&reloaded, registered.shape());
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
	let out: String = t.query("FROM alt::t").iter().map(|result_set| result_set.to_string()).collect();
	assert!(out.contains('9'), "the written row must read back: {out}");
}

#[test]
fn a_column_renamed_by_alter_is_writable_at_once() {
	// a renamed field is a new shape, so the rename must register it before any write arrives
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE alt");
	t.admin("CREATE TABLE alt::t { id: int32, val: int32 }");
	t.admin("ALTER TABLE alt::t RENAME COLUMN val TO amount");

	t.command("INSERT alt::t [{ id: 1, amount: 9 }]");
	let out: String = t.query("FROM alt::t").iter().map(|result_set| result_set.to_string()).collect();
	assert!(out.contains('9'), "the written row must read back: {out}");
}
