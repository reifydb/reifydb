// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::key::identity::AuthenticationMethodKey;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;

use crate::{CatalogStore, store::authentication_method::shape::authentication_method};

#[test]
fn corrupt_properties_fail_loud_instead_of_reading_as_empty() {
	let mut txn = create_test_admin_transaction();
	let mut row = authentication_method::allocate();
	authentication_method::set_id(&mut row, 7);
	authentication_method::set_name(&mut row, "github");
	authentication_method::set_promote_guest(&mut row, false);
	authentication_method::set_properties(&mut row, "not json");
	txn.set(vec![(AuthenticationMethodKey::new(7).into(), row.freeze().into())]).unwrap();

	let err = CatalogStore::find_authentication_method(&mut Transaction::Admin(&mut txn), 7).unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_124");
}
