// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeSet, ops::Bound};

use reifydb_codec::{key::encoded::EncodedKeyRange, row::shape::id::RowShapeId};
use reifydb_core::interface::store::EntryKind;
use reifydb_model::{
	interface::catalog::{object::ObjectId, storage::StorageId},
	key::{
		any::TaggedKey,
		bound::{TaggedKeyBoundRange, object_fields},
		queue::{QueueAttemptKey, QueueDeduplicationKey},
		row::meta::{RowShapeFieldKey, RowShapeKey},
		tag::KeyTag,
	},
	lifecycle::progress::Progress,
};
use reifydb_store_commit::store::CommitStore;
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

	pub fn sync_commit_log(&self) -> Result<(), ValueError> {
		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		if let Some(engine) = &self.flush_engine {
			return engine.sync_commit_log();
		}
		Ok(())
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

	pub fn remove_row_shapes(&self, shapes: &[RowShapeId], batch: usize) -> Result<Progress, ValueError> {
		if shapes.is_empty() {
			return Ok(Progress::Exhausted);
		}
		let slice = &shapes[..shapes.len().min(batch)];
		self.remove_whole_row_shapes(slice)?;
		Ok(if slice.len() < shapes.len() {
			Progress::Yielded
		} else {
			Progress::Exhausted
		})
	}

	fn remove_whole_row_shapes(&self, shapes: &[RowShapeId]) -> Result<(), ValueError> {
		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		if let Some(engine) = &self.flush_engine {
			return engine.remove_row_shapes(shapes);
		}
		Self::remove_buffered_row_shapes(&self.commit, shapes);
		Ok(())
	}

	pub(crate) fn remove_buffered_row_shapes(commit: &CommitStore, shapes: &[RowShapeId]) {
		for range in shapes.iter().flat_map(|shape| Self::row_shape_ranges(*shape)) {
			let _ = commit.remove_range(EntryKind::Multi, &range, usize::MAX);
		}
	}

	pub(crate) fn row_shape_ranges(shape: RowShapeId) -> [EncodedKeyRange; 2] {
		let header = RowShapeKey::encoded(shape);
		[
			EncodedKeyRange::new(Bound::Included(header.clone()), Bound::Included(header)),
			RowShapeFieldKey::full_scan(shape).encode(),
		]
	}

	pub(crate) fn storage_of(kind: EntryKind) -> Option<StorageId> {
		match kind {
			EntryKind::Multi => None,
			EntryKind::Source(storage, _)
			| EntryKind::PartitionedSource(storage, _)
			| EntryKind::VolatileState(storage) => Some(storage),
		}
	}

	pub(crate) fn is_helper_of(key: &TaggedKey, storage: StorageId) -> bool {
		match key {
			TaggedKey::IndexEntry(entry) => entry.object == ObjectId::from(storage),
			TaggedKey::QueueAttempt(attempt) => storage == StorageId::Queue(attempt.queue),
			TaggedKey::QueueDeduplication(entry) => storage == StorageId::Queue(entry.queue),
			_ => false,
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
