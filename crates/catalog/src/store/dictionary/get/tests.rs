// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	value::{dictionary::DictionaryId, value_type::ValueType},
};

use crate::{CatalogStore, store::dictionary::create::DictionaryToCreate, test_utils::ensure_test_namespace};

#[test]
fn test_get_dictionary_exists() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = DictionaryToCreate {
		namespace: test_namespace.id(),
		name: Fragment::internal("test_dict"),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint16,
	};

	let created = CatalogStore::create_dictionary(&mut txn, to_create).unwrap();

	let result = CatalogStore::get_dictionary(&mut Transaction::Admin(&mut txn), created.id).unwrap();

	assert_eq!(result.id, created.id);
	assert_eq!(result.name, "test_dict");
	assert_eq!(result.value_type, ValueType::Utf8);
	assert_eq!(result.id_type, ValueType::Uint16);
}

#[test]
fn test_get_dictionary_not_exists() {
	let mut txn = create_test_admin_transaction();

	let result = CatalogStore::get_dictionary(&mut Transaction::Admin(&mut txn), DictionaryId(999));

	assert!(result.is_err());
}
