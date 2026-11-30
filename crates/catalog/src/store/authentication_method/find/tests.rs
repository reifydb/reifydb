// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_core::interface::catalog::authentication_method::AuthenticationMethodToCreate;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::duration::Duration;

use crate::CatalogStore;

#[test]
fn every_field_survives_the_row_round_trip() {
	let mut txn = create_test_admin_transaction();
	let created = CatalogStore::create_authentication_method(
		&mut txn,
		AuthenticationMethodToCreate {
			name: "github".to_string(),
			ttl: Some(Duration::from_minutes_const(43200)),
			promote_guest: true,
			properties: BTreeMap::from([
				("redirect_uri".to_string(), "https://app/cb".to_string()),
				("client_id".to_string(), "abc".to_string()),
			]),
		},
	)
	.unwrap();

	let found = CatalogStore::find_authentication_method_by_name(&mut Transaction::Admin(&mut txn), "github")
		.unwrap()
		.unwrap();
	assert_eq!(found, created);
	assert_eq!(found.ttl, Some(Duration::from_minutes_const(43200)));
}

#[test]
fn a_missing_ttl_reads_back_as_forever() {
	let mut txn = create_test_admin_transaction();
	CatalogStore::create_authentication_method(
		&mut txn,
		AuthenticationMethodToCreate {
			name: "token".to_string(),
			ttl: None,
			promote_guest: false,
			properties: BTreeMap::new(),
		},
	)
	.unwrap();

	let found = CatalogStore::find_authentication_method_by_name(&mut Transaction::Admin(&mut txn), "token")
		.unwrap()
		.unwrap();
	assert_eq!(found.ttl, None);
}

#[test]
fn an_unknown_name_is_not_found() {
	let mut txn = create_test_admin_transaction();
	let found =
		CatalogStore::find_authentication_method_by_name(&mut Transaction::Admin(&mut txn), "solana").unwrap();
	assert!(found.is_none());
}
