// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::{buffer::RingBufferId, index::PrimaryKeyId};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;

use crate::{CatalogStore, test_utils::ensure_test_ringbuffer};

#[test]
fn test_get_ringbuffer_pk_id_without_primary_key() {
	let mut txn = create_test_admin_transaction();
	let ringbuffer = ensure_test_ringbuffer(&mut txn);

	let pk_id = CatalogStore::get_ringbuffer_pk_id(&mut Transaction::Admin(&mut txn), ringbuffer.id).unwrap();

	assert_eq!(pk_id, None);
}

#[test]
fn test_get_ringbuffer_pk_id_with_primary_key() {
	let mut txn = create_test_admin_transaction();
	let ringbuffer = ensure_test_ringbuffer(&mut txn);

	let pk_id = PrimaryKeyId(42);
	CatalogStore::set_ringbuffer_primary_key(&mut txn, ringbuffer.id, pk_id).unwrap();

	let retrieved_pk =
		CatalogStore::get_ringbuffer_pk_id(&mut Transaction::Admin(&mut txn), ringbuffer.id).unwrap();

	assert_eq!(retrieved_pk, Some(pk_id));
}

#[test]
fn test_get_ringbuffer_pk_id_nonexistent_ringbuffer() {
	let mut txn = create_test_admin_transaction();

	let pk_id =
		CatalogStore::get_ringbuffer_pk_id(&mut Transaction::Admin(&mut txn), RingBufferId::persistent(999))
			.unwrap();

	assert_eq!(pk_id, None);
}
