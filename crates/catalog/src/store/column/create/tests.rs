// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	interface::catalog::{
		column::ColumnIndex,
		id::{column::ColumnId, object::TableId},
		property::{ColumnPropertyKind, ColumnSaturationStrategy},
	},
	key::column::ColumnsKey,
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

use crate::{
	CatalogStore,
	store::column::{create::ColumnToCreate, shape::column},
	test_utils::ensure_test_table,
};

#[test]
fn test_create_column() {
	let mut txn = create_test_admin_transaction();
	ensure_test_table(&mut txn);

	CatalogStore::create_column(
		&mut txn,
		TableId(1),
		ColumnToCreate {
			fragment: None,
			namespace_name: "test_namespace".to_string(),
			object_name: "test_table".to_string(),
			column: "col_1".to_string(),
			constraint: TypeConstraint::unconstrained(ValueType::Bool),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: false,
			dictionary_id: None,
		},
	)
	.unwrap();

	CatalogStore::create_column(
		&mut txn,
		TableId(1),
		ColumnToCreate {
			fragment: None,
			namespace_name: "test_namespace".to_string(),
			object_name: "test_table".to_string(),
			column: "col_2".to_string(),
			constraint: TypeConstraint::unconstrained(ValueType::Int16),
			properties: vec![],
			index: ColumnIndex(1),
			auto_increment: false,
			dictionary_id: None,
		},
	)
	.unwrap();

	let column_1 = CatalogStore::get_column(&mut Transaction::Admin(&mut txn), ColumnId(16385)).unwrap();

	assert_eq!(column_1.id, 16385);
	assert_eq!(column_1.name, "col_1");
	assert_eq!(column_1.constraint.get_type(), ValueType::Bool);
	assert!(!column_1.auto_increment);

	let column_2 = CatalogStore::get_column(&mut Transaction::Admin(&mut txn), ColumnId(16386)).unwrap();

	assert_eq!(column_2.id, 16386);
	assert_eq!(column_2.name, "col_2");
	assert_eq!(column_2.constraint.get_type(), ValueType::Int16);
	assert!(!column_2.auto_increment);
}

#[test]
fn test_create_column_with_auto_increment() {
	let mut txn = create_test_admin_transaction();
	ensure_test_table(&mut txn);

	CatalogStore::create_column(
		&mut txn,
		TableId(1),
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

	let column = CatalogStore::get_column(&mut Transaction::Admin(&mut txn), ColumnId(16385)).unwrap();

	assert_eq!(column.id, ColumnId(16385));
	assert_eq!(column.name, "id");
	assert_eq!(column.constraint.get_type(), ValueType::Uint64);
	assert!(column.auto_increment);
}

#[test]
fn test_auto_increment_invalid_type() {
	let mut txn = create_test_admin_transaction();
	ensure_test_table(&mut txn);

	let err = CatalogStore::create_column(
		&mut txn,
		TableId(1),
		ColumnToCreate {
			fragment: None,
			namespace_name: "test_namespace".to_string(),
			object_name: "test_table".to_string(),
			column: "name".to_string(),
			constraint: TypeConstraint::unconstrained(ValueType::Utf8),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: true,
			dictionary_id: None,
		},
	)
	.unwrap_err();

	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "CA_109");
	assert!(diagnostic.message.contains("auto increment is not supported for type"));

	let err = CatalogStore::create_column(
		&mut txn,
		TableId(1),
		ColumnToCreate {
			fragment: None,
			namespace_name: "test_namespace".to_string(),
			object_name: "test_table".to_string(),
			column: "is_active".to_string(),
			constraint: TypeConstraint::unconstrained(ValueType::Bool),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: true,
			dictionary_id: None,
		},
	)
	.unwrap_err();

	assert_eq!(err.diagnostic().code, "CA_109");

	let err = CatalogStore::create_column(
		&mut txn,
		TableId(1),
		ColumnToCreate {
			fragment: None,
			namespace_name: "test_namespace".to_string(),
			object_name: "test_table".to_string(),
			column: "price".to_string(),
			constraint: TypeConstraint::unconstrained(ValueType::Float64),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: true,
			dictionary_id: None,
		},
	)
	.unwrap_err();

	assert_eq!(err.diagnostic().code, "CA_109");
}

#[test]
fn test_column_already_exists() {
	let mut txn = create_test_admin_transaction();
	ensure_test_table(&mut txn);

	CatalogStore::create_column(
		&mut txn,
		TableId(1),
		ColumnToCreate {
			fragment: None,
			namespace_name: "test_namespace".to_string(),
			object_name: "test_table".to_string(),
			column: "col_1".to_string(),
			constraint: TypeConstraint::unconstrained(ValueType::Bool),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: false,
			dictionary_id: None,
		},
	)
	.unwrap();

	let err = CatalogStore::create_column(
		&mut txn,
		TableId(1),
		ColumnToCreate {
			fragment: None,
			namespace_name: "test_namespace".to_string(),
			object_name: "test_table".to_string(),
			column: "col_1".to_string(),
			constraint: TypeConstraint::unconstrained(ValueType::Bool),
			properties: vec![],
			index: ColumnIndex(1),
			auto_increment: false,
			dictionary_id: None,
		},
	)
	.unwrap_err();

	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "CA_107");
}

fn stored_type_and_constraint(txn: &mut AdminTransaction, id: ColumnId) -> (Vec<u8>, Vec<u8>) {
	let multi = Transaction::Admin(&mut *txn).get(&[ColumnsKey::new(id).into()]).unwrap().pop().flatten().unwrap();
	let row = EncodedCatalogRow::try_from(multi.bytes).unwrap();
	(column::get_value_type(&row).as_bytes().to_vec(), column::get_constraint(&row).as_bytes().to_vec())
}

#[test]
fn test_digest_column_constraint_bytes_are_pinned() {
	let mut txn = create_test_admin_transaction();
	ensure_test_table(&mut txn);

	let mut create = |name: &str, index: u8, constraint: TypeConstraint| {
		CatalogStore::create_column(
			&mut txn,
			TableId(1),
			ColumnToCreate {
				fragment: None,
				namespace_name: "test_namespace".to_string(),
				object_name: "test_table".to_string(),
				column: name.to_string(),
				constraint,
				properties: vec![],
				index: ColumnIndex(index),
				auto_increment: false,
				dictionary_id: None,
			},
		)
		.unwrap()
		.id
	};
	let plain = create(
		"plain",
		0,
		TypeConstraint::unconstrained(ValueType::Digest {
			inner: Box::new(ValueType::Duration),
			accuracy: 10_000,
		}),
	);
	let optional = create(
		"optional",
		1,
		TypeConstraint::unconstrained(ValueType::Digest {
			inner: Box::new(ValueType::Uint128),
			accuracy: 100_000,
		})
		.optional_if(true),
	);

	assert_eq!(stored_type_and_constraint(&mut txn, plain), (vec![30, 18, 0x10, 0x27, 0, 0], vec![0]));
	assert_eq!(
		stored_type_and_constraint(&mut txn, optional),
		(vec![0x40 | 30, 14, 0xa0, 0x86, 0x01, 0x00], vec![0])
	);
}

#[test]
fn a_created_column_reports_exactly_the_properties_stored_for_it() {
	let mut txn = create_test_admin_transaction();
	ensure_test_table(&mut txn);

	let created = CatalogStore::create_column(
		&mut txn,
		TableId(1),
		ColumnToCreate {
			fragment: None,
			namespace_name: "test_namespace".to_string(),
			object_name: "test_table".to_string(),
			column: "saturating".to_string(),
			constraint: TypeConstraint::unconstrained(ValueType::Int16),
			properties: vec![ColumnPropertyKind::Saturation(ColumnSaturationStrategy::Error)],
			index: ColumnIndex(0),
			auto_increment: false,
			dictionary_id: None,
		},
	)
	.unwrap();

	let stored = CatalogStore::list_column_properties(&mut Transaction::Admin(&mut txn), created.id).unwrap();

	assert_eq!(stored.len(), 1, "exactly one property must be stored for the column");
	assert_eq!(created.properties.len(), stored.len());
	assert_eq!(created.properties[0].id, stored[0].id);
	assert_eq!(created.properties[0].column, stored[0].column);
	assert_eq!(created.properties[0].property.to_u8(), stored[0].property.to_u8());
}
