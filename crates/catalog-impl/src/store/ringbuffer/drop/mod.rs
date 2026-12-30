// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::id::buffer::RingBufferId,
	key::{namespace::NamespaceRingBufferKey, ringbuffer::RingBufferKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::object::drop::{drop_object_catalog_metadata, drop_object_partitions},
};

impl CatalogStore {
	pub(crate) fn drop_ringbuffer(txn: &mut AdminTransaction, ringbuffer: RingBufferId) -> Result<(), ValueError> {
		let pk_id = if let Some(ringbuffer_def) =
			Self::find_ringbuffer(&mut Transaction::Admin(&mut *txn), ringbuffer)?
		{
			txn.remove(vec![(
				NamespaceRingBufferKey::new(ringbuffer_def.namespace, ringbuffer).into(),
				None,
			)])?;

			let partitions = Self::list_ringbuffer_partitions(
				&mut Transaction::Admin(&mut *txn),
				ringbuffer_def.id.into(),
			)?;
			let partitions: Vec<_> = partitions.into_iter().map(|partition| partition.partition).collect();
			Self::remove_partition_metadata(
				&mut Transaction::Admin(&mut *txn),
				&ringbuffer_def,
				&partitions,
			)?;

			ringbuffer_def.primary_key.as_ref().map(|pk| pk.id)
		} else {
			None
		};

		drop_object_catalog_metadata(txn, ringbuffer.into(), pk_id)?;
		drop_object_partitions(txn, ringbuffer.into())?;

		txn.remove(vec![(RingBufferKey::new(ringbuffer).into(), None)])?;

		Ok(())
	}
}

#[cfg(test)]
pub mod tests;
