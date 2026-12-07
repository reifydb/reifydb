// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;

use crate::CatalogStore;

#[test]
fn dropping_a_token_that_is_already_gone_is_a_not_found_error() {
	let mut txn = create_test_admin_transaction();

	let err = CatalogStore::drop_token(&mut txn, 999).unwrap_err();

	assert_eq!(err.0.code, "CA_139");
	assert_eq!(err.0.message, "token `system::999` not found");
}
