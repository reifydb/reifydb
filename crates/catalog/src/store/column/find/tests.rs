// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::id::{column::ColumnId, object::TableId};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

use crate::{CatalogStore, test_utils::create_test_column};

#[test]
fn test_ok() {
	let mut txn = create_test_admin_transaction();
	create_test_column(&mut txn, "col_1", TypeConstraint::unconstrained(ValueType::Int1), vec![]);
	create_test_column(&mut txn, "col_2", TypeConstraint::unconstrained(ValueType::Int16), vec![]);
	create_test_column(&mut txn, "col_3", TypeConstraint::unconstrained(ValueType::Int32), vec![]);

	let result = CatalogStore::find_column_by_name(&mut Transaction::Admin(&mut txn), TableId(1), "col_3")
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
	create_test_column(&mut txn, "col_1", TypeConstraint::unconstrained(ValueType::Int1), vec![]);

	let result =
		CatalogStore::find_column_by_name(&mut Transaction::Admin(&mut txn), TableId(1), "not_found").unwrap();

	assert!(result.is_none());
}
