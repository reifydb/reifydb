// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use ColumnPropertyKind::Saturation;
use ColumnSaturationStrategy::Error;
use reifydb_core::interface::catalog::{
	column::ColumnIndex,
	id::{column::ColumnId, object::TableId},
	property::{ColumnPropertyKind, ColumnSaturationStrategy},
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

use crate::{
	CatalogStore,
	store::column::create::ColumnToCreate,
	test_utils::{create_test_column, ensure_test_table},
};

#[test]
fn test_ok() {
	let mut txn = create_test_admin_transaction();
	ensure_test_table(&mut txn);
	create_test_column(&mut txn, "col_1", TypeConstraint::unconstrained(ValueType::Int2), vec![]);

	let policy = Saturation(Error);

	let result = CatalogStore::create_column_property(&mut txn, ColumnId(16385), policy.clone()).unwrap();
	assert_eq!(result.column, ColumnId(16385));
	assert_eq!(result.property, policy);
}

#[test]
fn test_create_column_property_duplicate_error() {
	let mut txn = create_test_admin_transaction();
	ensure_test_table(&mut txn);

	CatalogStore::create_column(
		&mut txn,
		TableId(1),
		ColumnToCreate {
			fragment: None,
			namespace_name: "namespace".to_string(),
			object_name: "table".to_string(),
			column: "col1".to_string(),
			constraint: TypeConstraint::unconstrained(ValueType::Int2),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: false,
			dictionary_id: None,
		},
	)
	.unwrap();

	let policy = Saturation(ColumnSaturationStrategy::None);
	CatalogStore::create_column_property(&mut txn, ColumnId(16385), policy.clone()).unwrap();

	let err = CatalogStore::create_column_property(&mut txn, ColumnId(16385), policy.clone()).unwrap_err();
	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "CA_110");
}
