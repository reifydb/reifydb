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
	create_test_column(&mut txn, "col_1", TypeConstraint::unconstrained(ValueType::Int8), vec![]);
	create_test_column(&mut txn, "col_2", TypeConstraint::unconstrained(ValueType::Int16), vec![]);
	create_test_column(&mut txn, "col_3", TypeConstraint::unconstrained(ValueType::Int32), vec![]);

	let result = CatalogStore::get_column(&mut Transaction::Admin(&mut txn), ColumnId(16386)).unwrap();

	assert_eq!(result.id, ColumnId(16386));
	assert_eq!(result.name, "col_2");
	assert_eq!(result.constraint.get_type(), ValueType::Int16);
	assert!(!result.auto_increment);
}

#[test]
fn test_not_found() {
	let mut txn = create_test_admin_transaction();
	create_test_column(&mut txn, "col_1", TypeConstraint::unconstrained(ValueType::Int8), vec![]);
	create_test_column(&mut txn, "col_2", TypeConstraint::unconstrained(ValueType::Int16), vec![]);
	create_test_column(&mut txn, "col_3", TypeConstraint::unconstrained(ValueType::Int32), vec![]);

	let err = CatalogStore::get_column(&mut Transaction::Admin(&mut txn), ColumnId(4)).unwrap_err();
	assert_eq!(err.code, "INTERNAL_ERROR");
	assert!(err.message.contains("ColumnId(4)"));
	assert!(err.message.contains("not found in catalog"));
}

#[test]
fn test_digest_column_type_round_trips() {
	let mut txn = create_test_admin_transaction();
	let plain = ValueType::Digest {
		inner: Box::new(ValueType::Duration),
		accuracy: 10_000,
	};
	let optional = ValueType::Digest {
		inner: Box::new(ValueType::Float64),
		accuracy: 12_500,
	};
	create_test_column(&mut txn, "plain", TypeConstraint::unconstrained(plain.clone()), vec![]);
	create_test_column(
		&mut txn,
		"optional",
		TypeConstraint::unconstrained(optional.clone()).optional_if(true),
		vec![],
	);

	let columns = CatalogStore::list_columns(&mut Transaction::Admin(&mut txn), TableId(1)).unwrap();

	let types: Vec<_> = columns.iter().map(|c| (c.name.as_str(), c.constraint.clone())).collect();
	assert_eq!(
		types,
		vec![
			("plain", TypeConstraint::unconstrained(plain)),
			("optional", TypeConstraint::unconstrained(optional).optional_if(true))
		]
	);
}
