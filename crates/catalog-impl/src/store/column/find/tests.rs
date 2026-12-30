// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::{column::ColumnId, object::TableId};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

use crate::{CatalogStore, test_utils::create_test_column};

#[test]
fn test_ok() {
	let mut txn = create_test_admin_transaction();
	create_test_column(&mut txn, "col_1", TypeConstraint::of(ValueType::Int8), vec![]);
	create_test_column(&mut txn, "col_2", TypeConstraint::of(ValueType::Int16), vec![]);
	create_test_column(&mut txn, "col_3", TypeConstraint::of(ValueType::Int32), vec![]);

	let result =
		CatalogStore::find_column_by_name(&mut Transaction::Admin(&mut txn), TableId::persistent(1), "col_3")
			.unwrap()
			.unwrap();

	assert_eq!(result.id, ColumnId(16387));
	assert_eq!(result.name, "col_3");
	assert_eq!(result.constraint.get_type(), ValueType::Int32);
	assert!(!result.auto_increment);
}

#[test]
fn test_not_found() {
	let mut txn = create_test_admin_transaction();
	create_test_column(&mut txn, "col_1", TypeConstraint::of(ValueType::Int8), vec![]);

	let result = CatalogStore::find_column_by_name(
		&mut Transaction::Admin(&mut txn),
		TableId::persistent(1),
		"not_found",
	)
	.unwrap();

	assert!(result.is_none());
}
