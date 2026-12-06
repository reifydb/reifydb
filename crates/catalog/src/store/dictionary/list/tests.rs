// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::id::object::NamespaceId;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{fragment::Fragment, value::value_type::ValueType};

use crate::{
	CatalogStore,
	store::{dictionary::create::DictionaryToCreate, namespace::create::NamespaceToCreate},
	test_utils::ensure_test_namespace,
};

#[test]
fn test_list_dictionaries_empty() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let result = CatalogStore::list_dictionaries(&mut Transaction::Admin(&mut txn), namespace.id()).unwrap();

	assert!(result.is_empty());
}

#[test]
fn test_list_dictionaries_multiple() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	for i in 0..3 {
		let to_create = DictionaryToCreate {
			namespace: namespace.id(),
			name: Fragment::internal(format!("dict_{}", i)),
			value_type: ValueType::Utf8,
			id_type: ValueType::Uint16,
		};
		CatalogStore::create_dictionary(&mut txn, to_create).unwrap();
	}

	let result = CatalogStore::list_dictionaries(&mut Transaction::Admin(&mut txn), namespace.id()).unwrap();

	assert_eq!(result.len(), 3);
}

#[test]
fn test_list_dictionaries_different_namespaces() {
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

	for i in 0..2 {
		let to_create = DictionaryToCreate {
			namespace: namespace1.id(),
			name: Fragment::internal(format!("ns1_dict_{}", i)),
			value_type: ValueType::Utf8,
			id_type: ValueType::Uint16,
		};
		CatalogStore::create_dictionary(&mut txn, to_create).unwrap();
	}

	for i in 0..3 {
		let to_create = DictionaryToCreate {
			namespace: namespace2.id(),
			name: Fragment::internal(format!("ns2_dict_{}", i)),
			value_type: ValueType::Uint64,
			id_type: ValueType::Uint32,
		};
		CatalogStore::create_dictionary(&mut txn, to_create).unwrap();
	}

	let ns1_dicts = CatalogStore::list_dictionaries(&mut Transaction::Admin(&mut txn), namespace1.id()).unwrap();
	assert_eq!(ns1_dicts.len(), 2);

	let ns2_dicts = CatalogStore::list_dictionaries(&mut Transaction::Admin(&mut txn), namespace2.id()).unwrap();
	assert_eq!(ns2_dicts.len(), 3);
}

#[test]
fn test_list_all_dictionaries() {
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

	for i in 0..2 {
		let to_create = DictionaryToCreate {
			namespace: namespace1.id(),
			name: Fragment::internal(format!("ns1_dict_{}", i)),
			value_type: ValueType::Utf8,
			id_type: ValueType::Uint16,
		};
		CatalogStore::create_dictionary(&mut txn, to_create).unwrap();
	}

	for i in 0..3 {
		let to_create = DictionaryToCreate {
			namespace: namespace2.id(),
			name: Fragment::internal(format!("ns2_dict_{}", i)),
			value_type: ValueType::Uint64,
			id_type: ValueType::Uint32,
		};
		CatalogStore::create_dictionary(&mut txn, to_create).unwrap();
	}

	let all_dicts = CatalogStore::list_all_dictionaries(&mut Transaction::Admin(&mut txn)).unwrap();
	assert_eq!(all_dicts.len(), 5);
}
