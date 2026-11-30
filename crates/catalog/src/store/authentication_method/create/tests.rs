// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_core::interface::catalog::authentication_method::AuthenticationMethodToCreate;
use reifydb_test_harness::engine::create_test_admin_transaction;

use crate::CatalogStore;

fn password() -> AuthenticationMethodToCreate {
	AuthenticationMethodToCreate {
		name: "password".to_string(),
		ttl: None,
		promote_guest: false,
		properties: BTreeMap::new(),
	}
}

#[test]
fn a_second_method_with_the_same_name_is_refused() {
	let mut txn = create_test_admin_transaction();
	let first = CatalogStore::create_authentication_method(&mut txn, password()).unwrap();
	let second = CatalogStore::create_authentication_method(&mut txn, password()).unwrap_err();

	assert_eq!(first.name, "password");
	assert_eq!(second.diagnostic().code, "CA_117");
}

#[test]
fn ids_come_from_the_method_sequence() {
	let mut txn = create_test_admin_transaction();
	let a = CatalogStore::create_authentication_method(&mut txn, password()).unwrap();
	let mut token = password();
	token.name = "token".to_string();
	let b = CatalogStore::create_authentication_method(&mut txn, token).unwrap();

	assert_eq!(b.id, a.id + 1);
}
