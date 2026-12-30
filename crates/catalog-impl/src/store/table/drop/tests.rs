// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::TimeSource,
	interface::catalog::id::{
		durability::Durability,
		object::{NamespaceId, TableId},
	},
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use crate::{
	CatalogStore,
	store::{
		namespace::create::NamespaceToCreate,
		table::create::{TableColumnToCreate, TableToCreate},
	},
	test_utils::{create_table, ensure_test_namespace},
};

#[test]
fn test_drop_table() {
	let mut txn = create_test_admin_transaction();

	let namespace = CatalogStore::create_namespace(
		&mut txn,
		NamespaceToCreate {
			namespace_fragment: Some(Fragment::internal("test_ns")),
			name: "test_ns".to_string(),
			local_name: "test_ns".to_string(),
			parent_id: NamespaceId::ROOT,
			grpc: None,
			token: None,
		},
	)
	.unwrap();

	let created = CatalogStore::create_table(
		&mut txn,
		TableToCreate {
			name: Fragment::internal("test_table"),
			namespace: namespace.id(),
			columns: vec![],
			partition_by: vec![],
			time: TimeSource::Processing,
			durability: Durability::Persistent,
		},
	)
	.unwrap();

	let found = CatalogStore::find_table_by_name(&mut Transaction::Admin(&mut txn), namespace.id(), "test_table")
		.unwrap();
	assert!(found.is_some());

	CatalogStore::drop_table(&mut txn, created.id).unwrap();

	let found = CatalogStore::find_table_by_name(&mut Transaction::Admin(&mut txn), namespace.id(), "test_table")
		.unwrap();
	assert!(found.is_none());
}

#[test]
fn test_drop_nonexistent_table() {
	let mut txn = create_test_admin_transaction();

	let non_existent = TableId::persistent(999999);
	let result = CatalogStore::drop_table(&mut txn, non_existent);
	assert!(result.is_ok());
}

#[test]
fn test_drop_table_cleans_up_metadata() {
	let mut txn = create_test_admin_transaction();
	let ns = ensure_test_namespace(&mut txn);

	let table = create_table(
		&mut txn,
		"test_namespace",
		"meta_table",
		&[
			TableColumnToCreate {
				name: Fragment::internal("col_a"),
				fragment: Fragment::None,
				constraint: TypeConstraint::of(ValueType::Int32),
				properties: vec![],
				auto_increment: false,
				dictionary_id: None,
			},
			TableColumnToCreate {
				name: Fragment::internal("col_b"),
				fragment: Fragment::None,
				constraint: TypeConstraint::of(ValueType::Utf8),
				properties: vec![],
				auto_increment: false,
				dictionary_id: None,
			},
		],
	);

	let columns = CatalogStore::list_columns(&mut Transaction::Admin(&mut txn), table.id).unwrap();
	assert_eq!(columns.len(), 2);

	CatalogStore::drop_table(&mut txn, table.id).unwrap();

	let columns = CatalogStore::list_columns(&mut Transaction::Admin(&mut txn), table.id).unwrap();
	assert!(columns.is_empty());

	let found = CatalogStore::find_table_by_name(&mut Transaction::Admin(&mut txn), ns.id(), "meta_table").unwrap();
	assert!(found.is_none());
}
