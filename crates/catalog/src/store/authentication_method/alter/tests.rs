// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_core::interface::catalog::authentication_method::AuthenticationMethodToCreate;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::duration::Duration;

use crate::CatalogStore;

#[test]
fn alter_replaces_the_whole_row() {
	let mut txn = create_test_admin_transaction();
	let mut method = CatalogStore::create_authentication_method(
		&mut txn,
		AuthenticationMethodToCreate {
			name: "github".to_string(),
			ttl: Some(Duration::from_minutes_const(60)),
			promote_guest: false,
			properties: BTreeMap::from([("client_id".to_string(), "old".to_string())]),
		},
	)
	.unwrap();

	method.ttl = None;
	method.promote_guest = true;
	method.properties = BTreeMap::from([("client_id".to_string(), "new".to_string())]);
	CatalogStore::alter_authentication_method(&mut txn, &method).unwrap();

	let found = CatalogStore::find_authentication_method(&mut Transaction::Admin(&mut txn), method.id)
		.unwrap()
		.unwrap();
	assert_eq!(found, method);
}
