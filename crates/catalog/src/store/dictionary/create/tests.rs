// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::multi::RangeScope;
use reifydb_value::{fragment::Fragment, value::value_type::ValueType};

use super::*;
use crate::{store::dictionary::shape::dictionary_namespace, test_utils::ensure_test_namespace};

#[test]
fn test_create_simple_dictionary() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = DictionaryToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("token_mints"),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint16,
	};

	let result = CatalogStore::create_dictionary(&mut txn, to_create).unwrap();

	assert!(result.id.0 > 0);
	assert_eq!(result.namespace, test_namespace.id());
	assert_eq!(result.name, "token_mints");
	assert_eq!(result.value_type, ValueType::Utf8);
	assert_eq!(result.id_type, ValueType::Uint16);
}

#[test]
fn test_create_duplicate_dictionary() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = DictionaryToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("test_dict"),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint32,
	};

	let result = CatalogStore::create_dictionary(&mut txn, to_create.clone()).unwrap();
	assert!(result.id.0 > 0);
	assert_eq!(result.namespace, test_namespace.id());
	assert_eq!(result.name, "test_dict");

	let err = CatalogStore::create_dictionary(&mut txn, to_create).unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_108");
}

#[test]
fn test_dictionary_linked_to_namespace() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create1 = DictionaryToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("dict1"),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint8,
	};

	CatalogStore::create_dictionary(&mut txn, to_create1).unwrap();

	let to_create2 = DictionaryToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("dict2"),
		value_type: ValueType::Uint64,
		id_type: ValueType::Uint16,
	};

	CatalogStore::create_dictionary(&mut txn, to_create2).unwrap();

	let links: Vec<_> = txn
		.range(NamespaceDictionaryKey::full_scan(test_namespace.id()), RangeScope::All, 1024)
		.unwrap()
		.collect::<Result<Vec<_>, ValueError>>()
		.unwrap();
	assert_eq!(links.len(), 2);

	let link = &links[0];
	let bytes = &link.bytes;
	let id2 = dictionary_namespace::get_id(EncodedCatalogRow::view(bytes));
	assert!(id2 > 0);
	assert_eq!(dictionary_namespace::get_name(EncodedCatalogRow::view(bytes)), "dict2");

	let link = &links[1];
	let bytes = &link.bytes;
	let id1 = dictionary_namespace::get_id(EncodedCatalogRow::view(bytes));
	assert!(id2 > id1);
	assert_eq!(dictionary_namespace::get_name(EncodedCatalogRow::view(bytes)), "dict1");
}

#[test]
fn test_create_dictionary_with_various_types() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = DictionaryToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("small_dict"),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint8,
	};
	let result = CatalogStore::create_dictionary(&mut txn, to_create).unwrap();
	assert_eq!(result.id_type, ValueType::Uint8);

	let to_create = DictionaryToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("large_dict"),
		value_type: ValueType::Blob,
		id_type: ValueType::Uint64,
	};
	let result = CatalogStore::create_dictionary(&mut txn, to_create).unwrap();
	assert_eq!(result.id_type, ValueType::Uint64);
	assert_eq!(result.value_type, ValueType::Blob);
}
