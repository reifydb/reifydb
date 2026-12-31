// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_impl::{cache::CatalogCache, catalog::CatalogImpl};
use reifydb_codec::row::shape::{RowFamily, RowShapeField, id::RowShapeId};
use reifydb_model::interface::catalog::{id::object::TableId, storage::StorageId, table::Table};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	params::Params,
	value::{identity::IdentityId, value_type::ValueType},
};

const OWNER: StorageId = StorageId::Table(TableId::persistent(1));

fn table_id(t: &TestEngine, namespace: &str, name: &str) -> TableId {
	let catalog = t.catalog();
	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let ns = catalog.find_namespace_by_name(&mut Transaction::Admin(&mut txn), namespace).unwrap().unwrap().id();
	catalog.find_table_by_name(&mut Transaction::Admin(&mut txn), ns, name).unwrap().unwrap().id
}

fn table(t: &TestEngine, id: TableId) -> Table {
	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	t.catalog().find_table(&mut Transaction::Admin(&mut txn), id).unwrap().unwrap()
}

fn shape_id(t: &TestEngine, id: TableId) -> RowShapeId {
	let def = table(t, id);
	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	t.catalog().find_table_shape(&mut Transaction::Admin(&mut txn), &def).unwrap().id()
}

fn fields(name: &str) -> Vec<RowShapeField> {
	vec![RowShapeField::of(name, ValueType::Int64), RowShapeField::of("payload", ValueType::Utf8)]
}

#[test]
fn two_tables_with_one_layout_get_their_own_shapes() {
	// a shared id ties one table's stored rows to another table's alters
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE own");
	t.admin("CREATE TABLE own::a { id: int32 }");
	t.admin("CREATE TABLE own::b { id: int32 }");

	let a = shape_id(&t, table_id(&t, "own", "a"));
	let b = shape_id(&t, table_id(&t, "own", "b"));

	assert_ne!(a, b);
}

#[test]
fn register_row_shape_always_mints_a_fresh_id() {
	// a lookup by layout here brings back the global index the fingerprint was
	let t = TestEngine::new();
	let catalog = t.catalog();
	let mut txn = t.begin_admin(IdentityId::system()).unwrap();

	let first = catalog
		.register_row_shape(&mut Transaction::Admin(&mut txn), OWNER, RowFamily::Table, fields("id"))
		.unwrap();
	let second = catalog
		.register_row_shape(&mut Transaction::Admin(&mut txn), OWNER, RowFamily::Table, fields("id"))
		.unwrap();

	assert_ne!(first.id(), second.id());
	assert_eq!(first.fields(), second.fields());
}

#[test]
fn a_command_never_registers_a_shape() {
	// a command that minted ids would race its own ddl and leave rows under a shape no admin committed
	let t = TestEngine::new();
	let mut txn = t.begin_command(IdentityId::system()).unwrap();

	let refused = t.catalog().register_row_shape(
		&mut Transaction::Command(&mut txn),
		OWNER,
		RowFamily::Table,
		fields("id"),
	);

	assert!(refused.is_err());
}

#[test]
fn an_alter_that_changes_fields_moves_to_a_new_id_and_old_rows_still_decode() {
	// rows written before the alter carry the old id, so it must stay loadable after the def moves
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE alt");
	t.admin("CREATE TABLE alt::t { id: int32 }");
	let id = table_id(&t, "alt", "t");
	t.command("INSERT alt::t [{ id: 1 }]");
	let before = shape_id(&t, id);

	t.admin("ALTER TABLE alt::t ADD COLUMN extra: Option(int32)");
	t.command("INSERT alt::t [{ id: 2, extra: 9 }]");
	let after = shape_id(&t, id);

	assert_ne!(before, after);
	let mut query = t.begin_query(IdentityId::system()).unwrap();
	let old = t.catalog().get_or_load_row_shape(before, &mut Transaction::Query(&mut query)).unwrap().unwrap();
	assert_eq!(old.field_count(), 1);
	let out: String = t.query("FROM alt::t").iter().map(|result_set| result_set.to_string()).collect();
	assert!(out.contains('1') && out.contains('9'), "both rows must read back: {out}");
}

#[test]
fn registering_an_unchanged_table_keeps_its_id() {
	// minting on every ddl burns ids and splits one layout of one table across two entries
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE same");
	t.admin("CREATE TABLE same::t { id: int32, name: utf8 }");
	let id = table_id(&t, "same", "t");
	let before = shape_id(&t, id);
	let def = table(&t, id);

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let again = t.catalog().get_or_create_table_shape(&mut Transaction::Admin(&mut txn), &def).unwrap();
	txn.commit().unwrap();

	assert_eq!(again.id(), before);
	assert_eq!(shape_id(&t, id), before);
}

#[test]
fn a_primary_key_on_a_table_keeps_its_shape_id() {
	// a def rewrite that drops the row shape cell leaves the table pointing at no shape
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE pk");
	t.admin("CREATE TABLE pk::t { id: int32, name: utf8 }");
	let id = table_id(&t, "pk", "t");
	let before = shape_id(&t, id);

	t.admin("CREATE PRIMARY KEY ON pk::t { id }");

	assert_eq!(shape_id(&t, id), before);
}

#[test]
fn a_command_that_began_before_an_alter_keeps_the_old_shape() {
	// a command reading the old columns with the new shape writes rows its own def cannot describe
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE ver");
	t.admin("CREATE TABLE ver::t { id: int32 }");
	let id = table_id(&t, "ver", "t");
	let before = shape_id(&t, id);
	let mut command = t.begin_command(IdentityId::system()).unwrap();

	t.admin("ALTER TABLE ver::t ADD COLUMN extra: Option(int32)");

	let catalog = t.catalog();
	let old_def = catalog.find_table(&mut Transaction::Command(&mut command), id).unwrap().unwrap();
	let shape = catalog.find_table_shape(&mut Transaction::Command(&mut command), &old_def).unwrap();
	assert_eq!(old_def.columns.len(), 1);
	assert_eq!(shape.id(), before);
	assert_ne!(shape_id(&t, id), before);
}

#[test]
fn an_admin_transaction_sees_its_own_alter_shape() {
	// an admin reading its pre-alter shape after its own alter writes the backfill with the stale layout
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE own_alt");
	t.admin("CREATE TABLE own_alt::t { id: int32 }");
	let id = table_id(&t, "own_alt", "t");
	let before = shape_id(&t, id);
	let catalog = t.catalog();
	let mut txn = t.begin_admin(IdentityId::system()).unwrap();

	let result = txn.rql("ALTER TABLE own_alt::t ADD COLUMN extra: Option(int32)", Params::None);
	assert!(result.error.is_none(), "{:?}", result.error);
	let post = catalog.find_table(&mut Transaction::Admin(&mut txn), id).unwrap().unwrap();
	let shape = catalog.find_table_shape(&mut Transaction::Admin(&mut txn), &post).unwrap();

	assert_ne!(shape.id(), before);
	assert_eq!(shape.field_names().collect::<Vec<_>>(), vec!["id", "extra"]);
}

#[test]
fn a_cold_catalog_reloads_the_same_shape_for_a_table() {
	// a restart starts with an empty cache, so the def reload alone must lead to the shape rows were written with
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE cold");
	t.admin("CREATE TABLE cold::t { id: int32, name: utf8 }");
	let id = table_id(&t, "cold", "t");
	let expected = shape_id(&t, id);

	let cold = CatalogImpl::new(CatalogCache::new());
	let mut query = t.begin_query(IdentityId::system()).unwrap();
	let def = cold.find_table(&mut Transaction::Query(&mut query), id).unwrap().unwrap();
	let shape = cold.find_table_shape(&mut Transaction::Query(&mut query), &def).unwrap();

	assert_eq!(shape.id(), expected);
	assert_eq!(shape.field_names().collect::<Vec<_>>(), vec!["id", "name"]);
}

#[test]
fn a_created_table_def_carries_the_shape_of_its_columns() {
	// a def without a real row_shape makes the first insert fail or write an unreadable row
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE d");
	t.admin("CREATE TABLE d::t { id: int32, name: utf8 }");
	let def = table(&t, table_id(&t, "d", "t"));
	let mut q = t.begin_query(IdentityId::system()).unwrap();
	let shape = t.catalog().get_or_load_row_shape(def.row_shape, &mut Transaction::Query(&mut q)).unwrap().unwrap();
	assert_eq!(shape.field_names().collect::<Vec<_>>(), vec!["id", "name"]);
}

#[test]
fn a_cold_catalog_reload_carries_row_shape_on_the_def() {
	// a reload that drops the cell leaves every def pointing at no shape after a restart
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE d");
	t.admin("CREATE TABLE d::t { id: int32 }");
	let id = table_id(&t, "d", "t");
	let warm = table(&t, id).row_shape;
	let cold = CatalogImpl::new(CatalogCache::new());
	let mut q = t.begin_query(IdentityId::system()).unwrap();
	assert_eq!(cold.find_table(&mut Transaction::Query(&mut q), id).unwrap().unwrap().row_shape, warm);
}

#[test]
fn every_source_kind_def_carries_a_row_shape_of_its_family() {
	// a kind created without registering first has no shape for its first write
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE k");
	t.admin("CREATE TABLE k::src { id: int32 }");
	t.admin("CREATE RINGBUFFER k::rb { id: int32 } WITH { capacity: 10 }");
	t.admin("CREATE SERIES k::s { ts: int64, v: int32 } WITH { key: ts }");
	t.admin("CREATE QUEUE k::q { id: int32 } WITH { fifo: {} }");
	t.admin("CREATE TRANSACTIONAL VIEW k::v { id: int32 } AS { FROM k::src }");
	let catalog = t.catalog();
	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let ns = catalog.find_namespace_by_name(&mut Transaction::Admin(&mut txn), "k").unwrap().unwrap().id();
	let rb = catalog.find_ringbuffer_by_name(&mut Transaction::Admin(&mut txn), ns, "rb").unwrap().unwrap();
	let series = catalog.find_series_by_name(&mut Transaction::Admin(&mut txn), ns, "s").unwrap().unwrap();
	let queue = catalog.find_queue_by_name(&mut Transaction::Admin(&mut txn), ns, "q").unwrap().unwrap();
	let view = catalog.find_view_by_name(&mut Transaction::Admin(&mut txn), ns, "v").unwrap().unwrap();

	for (id, family) in [
		(rb.row_shape, RowFamily::RingBuffer),
		(series.row_shape, RowFamily::Series),
		(queue.row_shape, RowFamily::Queue),
		(view.row_shape(), view.storage_kind().row_family()),
	] {
		let shape = catalog.get_or_load_row_shape(id, &mut Transaction::Admin(&mut txn)).unwrap().unwrap();
		assert_eq!(shape.family(), family, "{id:?}");
	}
}

#[test]
fn an_alter_moves_the_def_row_shape_inside_the_tracked_post() {
	// the tracked post must carry the new id, or the commit interceptor caches the old shape for the new columns
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE trk");
	t.admin("CREATE TABLE trk::t { id: int32 }");
	let id = table_id(&t, "trk", "t");
	let pre = table(&t, id).row_shape;
	let catalog = t.catalog();
	let mut txn = t.begin_admin(IdentityId::system()).unwrap();

	let result = txn.rql("ALTER TABLE trk::t ADD COLUMN extra: Option(int32)", Params::None);
	assert!(result.error.is_none(), "{:?}", result.error);
	let post = catalog.find_table(&mut Transaction::Admin(&mut txn), id).unwrap().unwrap();
	assert_ne!(post.row_shape, pre);
	txn.commit().unwrap();

	assert_eq!(table(&t, id).row_shape, post.row_shape);
}
