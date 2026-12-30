// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::{buffer::RingBufferId, index::PrimaryKeyId};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;

use crate::{CatalogStore, test_utils::ensure_test_ringbuffer};

#[test]
fn test_set_ringbuffer_primary_key() {
	let mut txn = create_test_admin_transaction();
	let ringbuffer = ensure_test_ringbuffer(&mut txn);

	let pk_id = PrimaryKeyId(100);
	CatalogStore::set_ringbuffer_primary_key(&mut txn, ringbuffer.id, pk_id).unwrap();

	let retrieved_pk =
		CatalogStore::get_ringbuffer_pk_id(&mut Transaction::Admin(&mut txn), ringbuffer.id).unwrap();
	assert_eq!(retrieved_pk, Some(pk_id));
}

#[test]
fn test_set_ringbuffer_primary_key_nonexistent() {
	let mut txn = create_test_admin_transaction();

	let result = CatalogStore::set_ringbuffer_primary_key(&mut txn, RingBufferId::persistent(999), PrimaryKeyId(1));

	assert!(result.is_err());
	let err = result.unwrap_err();
	assert!(err.to_string().contains("Ring buffer with ID 999 not found"));
	assert!(err.to_string().contains("critical catalog inconsistency"));
}

#[test]
fn test_set_ringbuffer_primary_key_overwrites() {
	let mut txn = create_test_admin_transaction();
	let ringbuffer = ensure_test_ringbuffer(&mut txn);

	let pk_id1 = PrimaryKeyId(100);
	CatalogStore::set_ringbuffer_primary_key(&mut txn, ringbuffer.id, pk_id1).unwrap();

	let pk_id2 = PrimaryKeyId(200);
	CatalogStore::set_ringbuffer_primary_key(&mut txn, ringbuffer.id, pk_id2).unwrap();

	let retrieved_pk =
		CatalogStore::get_ringbuffer_pk_id(&mut Transaction::Admin(&mut txn), ringbuffer.id).unwrap();
	assert_eq!(retrieved_pk, Some(pk_id2));
}
