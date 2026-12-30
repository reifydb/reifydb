// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeSet;

use reifydb_codec::key::encoded::EncodedKeyRange;
use reifydb_core::interface::store::EntryKind;
use reifydb_model::{
	interface::catalog::{object::ObjectId, storage::StorageId},
	key::{
		bound::{TaggedKeyBoundRange, object_fields},
		queue::{QueueAttemptKey, QueueDeduplicationKey},
		tag::KeyTag,
	},
	lifecycle::progress::Progress,
};
use reifydb_value::error::ValueError;

use crate::store::StandardMultiStore;

impl StandardMultiStore {
	pub fn list_storages(&self) -> Result<BTreeSet<StorageId>, ValueError> {
		let mut kinds = self.commit.list_all_entry_kinds();
		if let Some(persistent) = &self.persistent {
			kinds.extend(persistent.list_current_entries()?);
		}
		Ok(kinds.into_iter().filter_map(Self::storage_of).collect())
	}

	pub fn remove_storage(&self, storage: StorageId, batch: usize) -> Result<Progress, ValueError> {
		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		if let Some(engine) = &self.flush_engine {
			return engine.remove_storage(storage, batch);
		}
		for range in Self::helper_ranges(storage) {
			if self.commit.remove_range(EntryKind::Multi, &range, batch).is_yielded() {
				return Ok(Progress::Yielded);
			}
		}
		for kind in self.commit.list_all_entry_kinds() {
			if Self::storage_of(kind) == Some(storage) {
				self.commit.remove_kind(kind);
			}
		}
		Ok(Progress::Exhausted)
	}

	pub(crate) fn storage_of(kind: EntryKind) -> Option<StorageId> {
		match kind {
			EntryKind::Multi => None,
			EntryKind::Source(storage, _)
			| EntryKind::PartitionedSource(storage, _)
			| EntryKind::VolatileState(storage) => Some(storage),
		}
	}

	pub(crate) fn helper_ranges(storage: StorageId) -> Vec<EncodedKeyRange> {
		let object = ObjectId::from(storage);
		let mut ranges = vec![TaggedKeyBoundRange::prefix(KeyTag::IndexEntry, object_fields(object)).encode()];
		if let StorageId::Queue(queue) = storage {
			ranges.push(QueueAttemptKey::queue_scan(queue).encode());
			ranges.push(QueueDeduplicationKey::full_scan(queue).encode());
		}
		ranges
	}
}
