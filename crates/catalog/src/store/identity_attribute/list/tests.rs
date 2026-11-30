// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::value_type::ValueType;

use crate::CatalogStore;

#[test]
fn test_list_identity_attributes() {
	let mut txn = create_test_admin_transaction();
	CatalogStore::create_identity_attribute(&mut txn, "org_id", ValueType::Utf8).unwrap();
	CatalogStore::create_identity_attribute(&mut txn, "tier", ValueType::Utf8).unwrap();
	let attributes = CatalogStore::list_all_identity_attributes(&mut Transaction::Admin(&mut txn)).unwrap();
	assert_eq!(attributes.len(), 2);
}
