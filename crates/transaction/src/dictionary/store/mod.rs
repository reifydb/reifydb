// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::BTreeSet,
	ops::Bound,
	slice,
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow},
};
use reifydb_core::interface::store::{SingleVersionGet, SingleVersionRange};
use reifydb_model::{
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		catalog::dictionary::{DictionaryEntryIndexKey, DictionaryEntryKey, DictionaryKey},
	},
	return_internal_error,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::{error::ValueError, value::dictionary::DictionaryId};

use crate::{dictionary::index_id::IndexId, single::SingleTransaction};

pub trait DictionaryStore: Send + Sync {
	fn read_committed(&self, key: &EncodedKey) -> Result<Option<EncodedBytes>, ValueError>;

	fn index_id_max(&self, dictionary: DictionaryId) -> Result<Option<IndexId>, ValueError>;

	fn commit_entries(&self, dictionary: DictionaryId, writes: &[DictEntryWrite]) -> Result<(), ValueError>;
}

pub struct DictEntryWrite {
	pub entry_key: DictionaryEntryKey,
	pub entry_value: EncodedPodRow,
	pub index_key: DictionaryEntryIndexKey,
	pub index_value: EncodedPodRow,
}

pub fn stored_dictionaries(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
) -> Result<BTreeSet<DictionaryId>, ValueError> {
	let store = single.read_store();
	let mut stored = BTreeSet::new();
	let mut range = TaggedKeyBoundRange::kind(DictionaryEntryIndexKey::TAG).encode();
	loop {
		let Some(row) = SingleVersionRange::range_batch(&store, ctx, range.clone(), 1)?.items.pop() else {
			return Ok(stored);
		};
		let Some(key) = DictionaryEntryIndexKey::decode(&row.key) else {
			return_internal_error!(
				"a dictionary index scan yielded a key that is not a DictionaryEntryIndexKey"
			);
		};
		stored.insert(key.dictionary);
		let Bound::Excluded(next) = DictionaryEntryIndexKey::full_scan(key.dictionary).encode().end else {
			return Ok(stored);
		};
		range.start = Bound::Included(next);
	}
}

pub fn remove_dictionary_entries(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
	dictionary: DictionaryId,
) -> Result<(), ValueError> {
	let lock_key = DictionaryKey::encoded(dictionary);
	let full_scans = [
		DictionaryEntryKey::full_scan(dictionary).encode(),
		DictionaryEntryIndexKey::full_scan(dictionary).encode(),
	];
	for full_scan in &full_scans {
		loop {
			let store = single.read_store();
			let batch = SingleVersionRange::range_batch(&store, ctx, full_scan.clone(), 1024)?;
			if batch.items.is_empty() {
				break;
			}
			let mut tx = single.begin_command_ranged(ctx, [&lock_key], full_scans.to_vec())?;
			for item in &batch.items {
				let Some(key) = TaggedKey::decode(&item.key) else {
					return_internal_error!("scan yielded a key no typed key decodes");
				};
				tx.remove(slice::from_ref(&key))?;
			}
			tx.commit()?;
		}
	}
	Ok(())
}

pub struct SingleDictionaryStore {
	ctx: Arc<TransactionContext>,
	single: SingleTransaction,
	reads: AtomicU64,
}

impl SingleDictionaryStore {
	pub fn new(ctx: Arc<TransactionContext>, single: SingleTransaction) -> Self {
		Self {
			ctx,
			single,
			reads: AtomicU64::new(0),
		}
	}

	pub fn read_count(&self) -> u64 {
		self.reads.load(Ordering::Relaxed)
	}
}

impl DictionaryStore for SingleDictionaryStore {
	fn read_committed(&self, key: &EncodedKey) -> Result<Option<EncodedBytes>, ValueError> {
		self.reads.fetch_add(1, Ordering::Relaxed);
		let store = self.single.read_store();
		Ok(SingleVersionGet::get(&store, &self.ctx, slice::from_ref(key))?
			.pop()
			.flatten()
			.map(|bytes| bytes.bytes))
	}

	fn index_id_max(&self, dictionary: DictionaryId) -> Result<Option<IndexId>, ValueError> {
		let store = self.single.read_store();
		let batch = SingleVersionRange::range_batch(
			&store,
			&self.ctx,
			DictionaryEntryIndexKey::full_scan(dictionary).encode(),
			1,
		)?;
		match batch.items.first() {
			Some(row) => Ok(DictionaryEntryIndexKey::decode(&row.key).map(|key| IndexId::new(key.id))),
			None => Ok(None),
		}
	}

	fn commit_entries(&self, dictionary: DictionaryId, writes: &[DictEntryWrite]) -> Result<(), ValueError> {
		debug_assert!(!writes.is_empty(), "commit_entries must not be called with no writes");

		let lock_key = DictionaryKey::encoded(dictionary);
		let ranges = vec![
			DictionaryEntryKey::full_scan(dictionary).encode(),
			DictionaryEntryIndexKey::full_scan(dictionary).encode(),
		];
		let mut txn = self.single.begin_command_ranged(&self.ctx, [&lock_key], ranges)?;
		for write in writes {
			txn.set(vec![(write.index_key.clone(), write.index_value.clone())])?;
			txn.set(vec![(write.entry_key.clone(), write.entry_value.clone())])?;
		}
		txn.commit()?;
		Ok(())
	}
}

#[cfg(test)]
mod tests;
