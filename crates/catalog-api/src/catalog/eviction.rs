// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{ringbuffer::EvictionVisibility, storage::StorageId};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

pub trait EvictionCatalog {
	fn create_ttl_eviction(
		&self,
		txn: &mut AdminTransaction,
		storage: StorageId,
		eviction: EvictionVisibility,
	) -> Result<(), ValueError>;

	fn find_ttl_eviction(
		&self,
		txn: &mut Transaction<'_>,
		storage: StorageId,
	) -> Result<EvictionVisibility, ValueError>;
}
