// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::value_type::ValueType;

use crate::CatalogStore;

#[test]
fn test_drop_identity_attribute() {
	let mut txn = create_test_admin_transaction();
	let attribute = CatalogStore::create_identity_attribute(&mut txn, "org_id", ValueType::Utf8).unwrap();
	CatalogStore::drop_identity_attribute(&mut txn, attribute.id).unwrap();
	let found = CatalogStore::find_identity_attribute_by_name(&mut Transaction::Admin(&mut txn), "org_id").unwrap();
	assert!(found.is_none());
}
