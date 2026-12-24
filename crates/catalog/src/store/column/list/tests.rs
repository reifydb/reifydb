// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{column::ColumnIndex, id::object::TableId};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

use crate::{CatalogStore, store::column::create::ColumnToCreate, test_utils::ensure_test_table};

#[test]
fn test_ok() {
	let mut txn = create_test_admin_transaction();
	ensure_test_table(&mut txn);

	CatalogStore::create_column(
		&mut txn,
		TableId::persistent(1),
		ColumnToCreate {
			fragment: None,
			namespace_name: "test_namespace".to_string(),
			object_name: "test_table".to_string(),
			column: "b_col".to_string(),
			constraint: TypeConstraint::of(ValueType::Int32),
			properties: vec![],
			index: ColumnIndex(1),
			auto_increment: true,
			dictionary_id: None,
		},
	)
	.unwrap();

	CatalogStore::create_column(
		&mut txn,
		TableId::persistent(1),
		ColumnToCreate {
			fragment: None,
			namespace_name: "test_namespace".to_string(),
			object_name: "test_table".to_string(),
			column: "a_col".to_string(),
			constraint: TypeConstraint::of(ValueType::Bool),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: false,
			dictionary_id: None,
		},
	)
	.unwrap();

	let columns = CatalogStore::list_columns(&mut Transaction::Admin(&mut txn), TableId::persistent(1)).unwrap();
	assert_eq!(columns.len(), 2);

	assert_eq!(columns[0].name, "a_col");
	assert_eq!(columns[1].name, "b_col");

	assert_eq!(columns[0].index, ColumnIndex(0));
	assert_eq!(columns[1].index, ColumnIndex(1));

	assert!(!columns[0].auto_increment);
	assert!(columns[1].auto_increment);
}

#[test]
fn test_empty() {
	let mut txn = create_test_admin_transaction();
	ensure_test_table(&mut txn);

	let columns = CatalogStore::list_columns(&mut Transaction::Admin(&mut txn), TableId::persistent(1)).unwrap();
	assert!(columns.is_empty());
}

#[test]
fn test_table_does_not_exist() {
	let mut txn = create_test_admin_transaction();

	let columns = CatalogStore::list_columns(&mut Transaction::Admin(&mut txn), TableId::persistent(1)).unwrap();
	assert!(columns.is_empty());
}
