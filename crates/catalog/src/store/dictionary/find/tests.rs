// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::id::object::NamespaceId;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	value::{dictionary::DictionaryId, value_type::ValueType},
};

use crate::{
	CatalogStore,
	store::{dictionary::create::DictionaryToCreate, namespace::create::NamespaceToCreate},
	test_utils::ensure_test_namespace,
};

#[test]
fn test_find_dictionary_exists() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = DictionaryToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("test_dict"),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint16,
	};

	let created = CatalogStore::create_dictionary(&mut txn, to_create).unwrap();

	let found = CatalogStore::find_dictionary(&mut Transaction::Admin(&mut txn), created.id)
		.unwrap()
		.expect("Dictionary should exist");

	assert_eq!(found.id, created.id);
	assert_eq!(found.name, created.name);
	assert_eq!(found.namespace, created.namespace);
	assert_eq!(found.value_type, ValueType::Utf8);
	assert_eq!(found.id_type, ValueType::Uint16);
}

#[test]
fn test_find_dictionary_not_exists() {
	let mut txn = create_test_admin_transaction();

	let result = CatalogStore::find_dictionary(&mut Transaction::Admin(&mut txn), DictionaryId(999)).unwrap();

	assert!(result.is_none());
}

#[test]
fn test_find_dictionary_by_name_exists() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let to_create = DictionaryToCreate {
		namespace: namespace.id(),
		name: Fragment::internal("token_mints"),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint32,
	};

	let created = CatalogStore::create_dictionary(&mut txn, to_create).unwrap();

	let found =
		CatalogStore::find_dictionary_by_name(&mut Transaction::Admin(&mut txn), namespace.id(), "token_mints")
			.unwrap()
			.expect("Should find dictionary by name");

	assert_eq!(found.id, created.id);
	assert_eq!(found.name, "token_mints");
	assert_eq!(found.value_type, ValueType::Utf8);
	assert_eq!(found.id_type, ValueType::Uint32);
}

#[test]
fn test_find_dictionary_by_name_not_exists() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let result = CatalogStore::find_dictionary_by_name(
		&mut Transaction::Admin(&mut txn),
		namespace.id(),
		"nonexistent_dict",
	)
	.unwrap();

	assert!(result.is_none());
}

#[test]
fn test_find_dictionary_by_name_different_namespace() {
	let mut txn = create_test_admin_transaction();
	let namespace1 = ensure_test_namespace(&mut txn);

	let namespace2 = CatalogStore::create_namespace(
		&mut txn,
		NamespaceToCreate {
			namespace_fragment: None,
			name: "namespace2".to_string(),
			local_name: "namespace2".to_string(),
			parent_id: NamespaceId::ROOT,
			grpc: None,
			token: None,
		},
	)
	.unwrap();

	let to_create = DictionaryToCreate {
		namespace: namespace1.id(),
		name: Fragment::internal("shared_name"),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint16,
	};

	CatalogStore::create_dictionary(&mut txn, to_create).unwrap();

	let result = CatalogStore::find_dictionary_by_name(
		&mut Transaction::Admin(&mut txn),
		namespace2.id(),
		"shared_name",
	)
	.unwrap();

	assert!(result.is_none());

	let found = CatalogStore::find_dictionary_by_name(
		&mut Transaction::Admin(&mut txn),
		namespace1.id(),
		"shared_name",
	)
	.unwrap();

	assert!(found.is_some());
}
