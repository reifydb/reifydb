// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_model::interface::catalog::authentication_method::AuthenticationMethodToCreate;
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;

use crate::CatalogStore;

#[test]
fn a_dropped_method_is_gone() {
	let mut txn = create_test_admin_transaction();
	let method = CatalogStore::create_authentication_method(
		&mut txn,
		AuthenticationMethodToCreate {
			name: "password".to_string(),
			ttl: None,
			promote_guest: false,
			properties: BTreeMap::new(),
		},
	)
	.unwrap();

	CatalogStore::drop_authentication_method(&mut txn, method.id).unwrap();

	let found = CatalogStore::find_authentication_method(&mut Transaction::Admin(&mut txn), method.id).unwrap();
	assert!(found.is_none());
}
