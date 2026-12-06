// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::TimeSource,
	interface::catalog::{
		column::ColumnIndex,
		id::{
			column::ColumnId,
			index::PrimaryKeyId,
			object::{TableId, ViewId},
		},
		object::ObjectId,
	},
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use super::PrimaryKeyToCreate;
use crate::{
	CatalogStore,
	store::{
		column::create::ColumnToCreate,
		table::create::TableToCreate,
		view::create::{ViewColumnToCreate, ViewStorage, ViewToCreate},
	},
	test_utils::{ensure_test_namespace, ensure_test_table},
};

#[test]
fn test_create_primary_key_for_table() {
	let mut txn = create_test_admin_transaction();
	let table = ensure_test_table(&mut txn);

	let col1 = CatalogStore::create_column(
		&mut txn,
		table.id,
		ColumnToCreate {
			fragment: None,
			namespace_name: "test_namespace".to_string(),
			object_name: "test_table".to_string(),
			column: "id".to_string(),
			constraint: TypeConstraint::unconstrained(ValueType::Uint64),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: true,
			dictionary_id: None,
		},
	)
	.unwrap();

	let col2 = CatalogStore::create_column(
		&mut txn,
		table.id,
		ColumnToCreate {
			fragment: None,
			namespace_name: "test_namespace".to_string(),
			object_name: "test_table".to_string(),
			column: "tenant_id".to_string(),
			constraint: TypeConstraint::unconstrained(ValueType::Uint64),
			properties: vec![],
			index: ColumnIndex(1),
			auto_increment: false,
			dictionary_id: None,
		},
	)
	.unwrap();

	let primary_key_id = CatalogStore::create_primary_key(
		&mut txn,
		PrimaryKeyToCreate {
			object: ObjectId::Table(table.id),
			column_ids: vec![col1.id, col2.id],
		},
	)
	.unwrap();

	assert_eq!(primary_key_id, PrimaryKeyId(16385));

	let found_pk = CatalogStore::find_primary_key(&mut Transaction::Admin(&mut txn), table.id)
		.unwrap()
		.expect("Primary key should exist");

	assert_eq!(found_pk.id, primary_key_id);
	assert_eq!(found_pk.columns.len(), 2);
	assert_eq!(found_pk.columns[0].id, col1.id);
	assert_eq!(found_pk.columns[0].name, "id");
	assert_eq!(found_pk.columns[1].id, col2.id);
	assert_eq!(found_pk.columns[1].name, "tenant_id");
}

#[test]
fn test_create_primary_key_for_view() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let view = CatalogStore::create_deferred_view(
		&mut txn,
		ViewToCreate {
			name: Fragment::internal("test_view"),
			namespace: namespace.id(),
			columns: vec![
				ViewColumnToCreate {
					name: Fragment::internal("id"),
					fragment: Fragment::None,
					constraint: TypeConstraint::unconstrained(ValueType::Uint64),
					dictionary_id: None,
				},
				ViewColumnToCreate {
					name: Fragment::internal("name"),
					fragment: Fragment::None,
					constraint: TypeConstraint::unconstrained(ValueType::Utf8),
					dictionary_id: None,
				},
			],
			storage: ViewStorage::default(),
			sort: vec![],
		},
	)
	.unwrap();

	let columns = CatalogStore::list_columns(&mut Transaction::Admin(&mut txn), view.id()).unwrap();
	assert_eq!(columns.len(), 2);

	let primary_key_id = CatalogStore::create_primary_key(
		&mut txn,
		PrimaryKeyToCreate {
			object: ObjectId::View(view.id()),
			column_ids: vec![columns[0].id],
		},
	)
	.unwrap();

	assert_eq!(primary_key_id, PrimaryKeyId(16385));

	let found_pk = CatalogStore::find_primary_key(&mut Transaction::Admin(&mut txn), view.id())
		.unwrap()
		.expect("Primary key should exist");

	assert_eq!(found_pk.id, primary_key_id);
	assert_eq!(found_pk.columns.len(), 1);
	assert_eq!(found_pk.columns[0].id, columns[0].id);
	assert_eq!(found_pk.columns[0].name, "id");
}

#[test]
fn test_create_composite_primary_key() {
	let mut txn = create_test_admin_transaction();
	let table = ensure_test_table(&mut txn);

	let mut column_ids = Vec::new();
	for i in 0..3 {
		let col = CatalogStore::create_column(
			&mut txn,
			table.id,
			ColumnToCreate {
				fragment: None,
				namespace_name: "test_namespace".to_string(),
				object_name: "test_table".to_string(),
				column: format!("col_{}", i),
				constraint: TypeConstraint::unconstrained(ValueType::Uint64),
				properties: vec![],
				index: ColumnIndex(i as u8),
				auto_increment: false,
				dictionary_id: None,
			},
		)
		.unwrap();
		column_ids.push(col.id);
	}

	let primary_key_id = CatalogStore::create_primary_key(
		&mut txn,
		PrimaryKeyToCreate {
			object: ObjectId::Table(table.id),
			column_ids: column_ids.clone(),
		},
	)
	.unwrap();

	let found_pk = CatalogStore::find_primary_key(&mut Transaction::Admin(&mut txn), table.id)
		.unwrap()
		.expect("Primary key should exist");

	assert_eq!(found_pk.id, primary_key_id);
	assert_eq!(found_pk.columns.len(), 3);
	for (i, col) in found_pk.columns.iter().enumerate() {
		assert_eq!(col.id, column_ids[i]);
		assert_eq!(col.name, format!("col_{}", i));
	}
}

#[test]
fn test_create_primary_key_updates_table() {
	let mut txn = create_test_admin_transaction();
	let table = ensure_test_table(&mut txn);

	let initial_pk = CatalogStore::find_primary_key(&mut Transaction::Admin(&mut txn), table.id).unwrap();
	assert!(initial_pk.is_none());

	let col = CatalogStore::create_column(
		&mut txn,
		table.id,
		ColumnToCreate {
			fragment: None,
			namespace_name: "test_namespace".to_string(),
			object_name: "test_table".to_string(),
			column: "id".to_string(),
			constraint: TypeConstraint::unconstrained(ValueType::Uint64),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: true,
			dictionary_id: None,
		},
	)
	.unwrap();

	let primary_key_id = CatalogStore::create_primary_key(
		&mut txn,
		PrimaryKeyToCreate {
			object: ObjectId::Table(table.id),
			column_ids: vec![col.id],
		},
	)
	.unwrap();

	let updated_pk = CatalogStore::find_primary_key(&mut Transaction::Admin(&mut txn), table.id)
		.unwrap()
		.expect("Primary key should exist");

	assert_eq!(updated_pk.id, primary_key_id);
}

#[test]
fn test_create_primary_key_on_nonexistent_table() {
	let mut txn = create_test_admin_transaction();

	let result = CatalogStore::create_primary_key(
		&mut txn,
		PrimaryKeyToCreate {
			object: ObjectId::Table(TableId(999)),
			column_ids: vec![ColumnId(1)],
		},
	);

	assert!(result.is_err());
	let err = result.unwrap_err();
	assert_eq!(err.code, "CA_021");
}

#[test]
fn test_create_primary_key_on_nonexistent_view() {
	let mut txn = create_test_admin_transaction();

	let result = CatalogStore::create_primary_key(
		&mut txn,
		PrimaryKeyToCreate {
			object: ObjectId::View(ViewId(999)),
			column_ids: vec![ColumnId(1)],
		},
	);

	assert!(result.is_err());
	let err = result.unwrap_err();
	assert_eq!(err.code, "CA_021");
}

#[test]
fn test_create_empty_primary_key() {
	let mut txn = create_test_admin_transaction();
	let table = ensure_test_table(&mut txn);

	let result = CatalogStore::create_primary_key(
		&mut txn,
		PrimaryKeyToCreate {
			object: ObjectId::Table(table.id),
			column_ids: vec![],
		},
	);

	assert!(result.is_err());
	let err = result.unwrap_err();
	assert_eq!(err.code, "CA_020");
}

#[test]
fn test_create_primary_key_with_nonexistent_column() {
	let mut txn = create_test_admin_transaction();
	let table = ensure_test_table(&mut txn);

	let result = CatalogStore::create_primary_key(
		&mut txn,
		PrimaryKeyToCreate {
			object: ObjectId::Table(table.id),
			column_ids: vec![ColumnId(999)],
		},
	);

	assert!(result.is_err());
	let err = result.unwrap_err();
	assert_eq!(err.code, "CA_021");
}

#[test]
fn test_create_primary_key_with_column_from_different_table() {
	let mut txn = create_test_admin_transaction();
	let table1 = ensure_test_table(&mut txn);

	let _col1 = CatalogStore::create_column(
		&mut txn,
		table1.id,
		ColumnToCreate {
			fragment: None,
			namespace_name: "test_namespace".to_string(),
			object_name: "test_table".to_string(),
			column: "id".to_string(),
			constraint: TypeConstraint::unconstrained(ValueType::Uint64),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: false,
			dictionary_id: None,
		},
	)
	.unwrap();

	let namespace = CatalogStore::get_namespace(&mut Transaction::Admin(&mut txn), table1.namespace).unwrap();
	let table2 = CatalogStore::create_table(
		&mut txn,
		TableToCreate {
			name: Fragment::internal("test_table2"),
			namespace: namespace.id(),
			columns: vec![],
			partition_by: vec![],
			time: TimeSource::Processing,
		},
	)
	.unwrap();

	let col2 = CatalogStore::create_column(
		&mut txn,
		table2.id,
		ColumnToCreate {
			fragment: None,
			namespace_name: "test_namespace".to_string(),
			object_name: "test_table2".to_string(),
			column: "id".to_string(),
			constraint: TypeConstraint::unconstrained(ValueType::Uint64),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: false,
			dictionary_id: None,
		},
	)
	.unwrap();

	let result = CatalogStore::create_primary_key(
		&mut txn,
		PrimaryKeyToCreate {
			object: ObjectId::Table(table1.id),
			column_ids: vec![col2.id],
		},
	);

	assert!(result.is_err());
	let err = result.unwrap_err();
	assert_eq!(err.code, "CA_021");
}
