// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::buffer::QueueId;
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;

use crate::CatalogStore;

#[test]
fn test_get_queue_missing_is_an_internal_error() {
	let mut txn = create_test_admin_transaction();

	let result = CatalogStore::get_queue(&mut Transaction::Admin(&mut txn), QueueId(999));

	assert!(result.is_err());
	let err = result.unwrap_err();
	assert_eq!(err.code, "INTERNAL_ERROR");
	assert!(err.message.contains("QueueId(999)"));
	assert!(err.message.contains("not found in catalog"));
}
