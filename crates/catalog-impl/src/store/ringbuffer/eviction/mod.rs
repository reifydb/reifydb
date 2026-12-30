// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_model::{
	interface::catalog::{ringbuffer::EvictionVisibility, storage::StorageId},
	key::{
		any::TaggedKey,
		ringbuffer::{RingBufferEvictionKey, SeriesEvictionKey, TableEvictionKey, ViewEvictionKey},
	},
	return_internal_error,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, util::cowvec::CowVec};

use crate::CatalogStore;

const TTL_VISIBLE: u8 = 0b10;
const KNOWN_FLAGS: u8 = TTL_VISIBLE;

impl CatalogStore {
	pub(crate) fn store_ttl_eviction(
		txn: &mut AdminTransaction,
		storage: StorageId,
		eviction: EvictionVisibility,
	) -> Result<(), ValueError> {
		let Some(key) = eviction_key(storage) else {
			return Ok(());
		};
		set_flag(txn, key, TTL_VISIBLE, eviction == EvictionVisibility::Visible)
	}

	pub(crate) fn find_ttl_eviction(
		rx: &mut Transaction<'_>,
		storage: StorageId,
	) -> Result<EvictionVisibility, ValueError> {
		let Some(key) = eviction_key(storage) else {
			return Ok(EvictionVisibility::Silent);
		};
		Ok(match read_flags(rx, key)? & TTL_VISIBLE {
			0 => EvictionVisibility::Silent,
			_ => EvictionVisibility::Visible,
		})
	}

	pub(crate) fn drop_eviction(txn: &mut AdminTransaction, storage: StorageId) -> Result<(), ValueError> {
		let Some(key) = eviction_key(storage) else {
			return Ok(());
		};
		if txn.get(&[key.clone()])?.pop().flatten().is_some() {
			txn.remove(vec![(key, None)])?;
		}
		Ok(())
	}
}

fn eviction_key(storage: StorageId) -> Option<TaggedKey> {
	match storage {
		StorageId::Table(id) => Some(TableEvictionKey::new(id).into()),
		StorageId::View(id) => Some(ViewEvictionKey::new(id).into()),
		StorageId::RingBuffer(id) => Some(RingBufferEvictionKey::new(id).into()),
		StorageId::Series(id) => Some(SeriesEvictionKey::new(id).into()),
		StorageId::Queue(_) => None,
	}
}

fn set_flag(txn: &mut AdminTransaction, key: TaggedKey, flag: u8, on: bool) -> Result<(), ValueError> {
	if !on {
		return Ok(());
	}
	let flags = read_flags(&mut Transaction::Admin(&mut *txn), key.clone())? | flag;
	txn.set(vec![(key, EncodedBytes(CowVec::new(vec![flags])))])?;
	Ok(())
}

fn read_flags(rx: &mut Transaction<'_>, key: TaggedKey) -> Result<u8, ValueError> {
	let Some(multi) = rx.get(&[key])?.pop().flatten() else {
		return Ok(0);
	};
	match multi.bytes.as_slice() {
		[flags] if flags & !KNOWN_FLAGS == 0 => Ok(*flags),
		other => return_internal_error!(
			"eviction record holds {:?}, expected exactly one byte of flags within {:#04b}",
			other,
			KNOWN_FLAGS
		),
	}
}

#[cfg(test)]
mod tests;
