// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	id::object::{TableId, ViewId},
	object::{Object, ObjectId},
	vtable::VTableId,
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use crate::{
	CatalogStore,
	store::view::create::{ViewColumnToCreate, ViewStorage, ViewToCreate},
	system::ids::vtable::SEQUENCES,
	test_utils::{ensure_test_namespace, ensure_test_table},
};

#[test]
fn test_find_object_table() {
	let mut txn = create_test_admin_transaction();
	let table = ensure_test_table(&mut txn);

	let object = CatalogStore::find_object(&mut Transaction::Admin(&mut txn), table.id)
		.unwrap()
		.expect("Object should exist");

	match object {
		Object::Table(t) => {
			assert_eq!(t.id, table.id);
			assert_eq!(t.name, table.name);
		}
		_ => panic!("Expected table"),
	}

	let object = CatalogStore::find_object(&mut Transaction::Admin(&mut txn), ObjectId::Table(table.id))
		.unwrap()
		.expect("Object should exist");

	match object {
		Object::Table(t) => {
			assert_eq!(t.id, table.id);
		}
		_ => panic!("Expected table"),
	}
}

#[test]
fn test_find_object_view() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let view = CatalogStore::create_deferred_view(
		&mut txn,
		ViewToCreate {
			name: Fragment::internal("test_view"),
			namespace: namespace.id(),
			columns: vec![ViewColumnToCreate {
				name: Fragment::internal("id"),
				fragment: Fragment::None,
				constraint: TypeConstraint::unconstrained(ValueType::Uint64),
				dictionary_id: None,
			}],
			storage: ViewStorage::default(),
			sort: vec![],
		},
	)
	.unwrap();

	let object = CatalogStore::find_object(&mut Transaction::Admin(&mut txn), view.id())
		.unwrap()
		.expect("Object should exist");

	match object {
		Object::View(v) => {
			assert_eq!(v.id(), view.id());
			assert_eq!(v.name(), view.name());
		}
		_ => panic!("Expected view"),
	}

	let object = CatalogStore::find_object(&mut Transaction::Admin(&mut txn), ObjectId::View(view.id()))
		.unwrap()
		.expect("Object should exist");

	match object {
		Object::View(v) => {
			assert_eq!(v.id(), view.id());
		}
		_ => panic!("Expected view"),
	}
}

#[test]
fn test_find_object_not_found() {
	let mut txn = create_test_admin_transaction();

	let result = CatalogStore::find_object(&mut Transaction::Admin(&mut txn), TableId(999)).unwrap();
	assert!(result.is_none());

	let result = CatalogStore::find_object(&mut Transaction::Admin(&mut txn), ViewId(999)).unwrap();
	assert!(result.is_none());

	let result = CatalogStore::find_object(&mut Transaction::Admin(&mut txn), VTableId(999)).unwrap();
	assert!(result.is_none());
}

#[test]
fn test_find_object_vtable() {
	let mut txn = create_test_admin_transaction();

	let sequences_id = SEQUENCES;
	let object = CatalogStore::find_object(&mut Transaction::Admin(&mut txn), sequences_id)
		.unwrap()
		.expect("Sequences virtual table should exist");

	match object {
		Object::TableVirtual(tv) => {
			assert_eq!(tv.id, sequences_id);
			assert_eq!(tv.name, "sequences");
		}
		_ => panic!("Expected virtual table"),
	}

	let object = CatalogStore::find_object(&mut Transaction::Admin(&mut txn), ObjectId::TableVirtual(sequences_id))
		.unwrap()
		.expect("Object should exist");

	match object {
		Object::TableVirtual(tv) => {
			assert_eq!(tv.id, sequences_id);
		}
		_ => panic!("Expected virtual table"),
	}
}
