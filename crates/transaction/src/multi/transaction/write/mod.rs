// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, ops::Bound, sync::Arc};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{
	common::CommitVersion,
	delta::Delta,
	interface::catalog::{object::ObjectId, storage::StorageId},
	key::{
		any::TaggedKey,
		bound::{TaggedKeyBound, TaggedKeyBoundRange, object_fields},
		row::{
			RowKey, StorageRowKey,
			partitioned::{PartitionedRowKey, StoragePartitionedRowKey},
		},
		tag::KeyTag,
	},
};
use reifydb_value::{
	byte_size::ByteSize, error::ValueError, reifydb_assertions, util::cowvec::CowVec, value::partition::Partition,
};
use tracing::{instrument, warn};

use super::{MultiTransaction, version::StandardVersionProvider};
#[cfg(feature = "testing")]
use crate::counting::OpCounts;
use crate::{
	TransactionId,
	multi::{
		conflict::ConflictManager, lease::VersionLeaseGuard, marker::Marker, oracle::Oracle,
		pending::PendingWrites, types::DeltaEntry,
	},
};

pub(crate) mod commit;
pub(crate) mod mutate;
pub(crate) mod range;
pub(crate) mod read;

pub type Rebase = Arc<dyn Fn(&EncodedBytes) -> Result<EncodedBytes, ValueError> + Send + Sync>;

pub type Rewrite = Arc<
	dyn Fn(&mut CowVec<Delta>, Option<&EncodedBytes>, Option<&EncodedBytes>) -> Result<(), ValueError>
		+ Send
		+ Sync,
>;

pub struct WriteSavepoint {
	pub(crate) pending_writes: PendingWrites,
	pub(crate) count: u64,
	pub(crate) size: ByteSize,
	pub(crate) delta_log_len: usize,
	pub(crate) removed_after_set_len: usize,
	pub(crate) conflicts: ConflictManager,
	pub(crate) rebases: BTreeMap<TaggedKey, (EncodedBytes, Vec<Rebase>)>,
	pub(crate) rewrites: BTreeMap<TaggedKey, Rewrite>,
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Phase {
	Active,
	QueryDone,
	Discarded,
}

pub struct MultiWriteTransaction {
	pub(crate) engine: MultiTransaction,

	pub(crate) id: TransactionId,
	pub(crate) version: CommitVersion,
	pub(crate) read_version: Option<CommitVersion>,
	pub(crate) size: ByteSize,
	pub(crate) count: u64,
	pub(crate) oracle: Arc<Oracle<StandardVersionProvider>>,
	pub(crate) conflicts: ConflictManager,
	pub(crate) pending_writes: PendingWrites,

	pub(crate) delta_log: Vec<DeltaEntry>,

	removed_after_set: Vec<TaggedKey>,

	committed_pres: BTreeMap<TaggedKey, EncodedBytes>,

	rebases: BTreeMap<TaggedKey, (EncodedBytes, Vec<Rebase>)>,

	rewrites: BTreeMap<TaggedKey, Rewrite>,

	pub(crate) phase: Phase,

	pub(crate) self_lease: Option<VersionLeaseGuard>,

	#[cfg(feature = "testing")]
	pub(crate) op_counts: OpCounts,

	pending_query_pin: Option<CommitVersion>,
}

impl MultiWriteTransaction {
	#[instrument(name = "transaction::multi::new", level = "debug", skip(engine))]
	pub fn new(engine: MultiTransaction, id: TransactionId) -> Result<Self, ValueError> {
		let oracle = engine.tm.oracle().clone();
		let version = oracle.query.register_in_flight_with(|| oracle.version())?;

		Ok(Self {
			engine,
			id,
			version,
			read_version: None,
			size: ByteSize::ZERO,
			count: 0,
			oracle,
			conflicts: ConflictManager::new(),
			pending_writes: PendingWrites::new(),
			delta_log: Vec::new(),
			removed_after_set: Vec::new(),
			committed_pres: BTreeMap::new(),
			rebases: BTreeMap::new(),
			rewrites: BTreeMap::new(),
			phase: Phase::Active,
			self_lease: None,
			pending_query_pin: None,
			#[cfg(feature = "testing")]
			op_counts: OpCounts::default(),
		})
	}

	fn transition_to(&mut self, next: Phase) {
		reifydb_assertions! {
			assert!(matches!(
				(self.phase, next),
				(Phase::Active, Phase::QueryDone)
					| (Phase::Active, Phase::Discarded)
					| (Phase::QueryDone, Phase::Discarded)
			));
		}
		self.phase = next;
	}
}

impl Drop for MultiWriteTransaction {
	fn drop(&mut self) {
		if self.phase != Phase::Discarded {
			self.discard();
		}
	}
}

impl MultiWriteTransaction {
	pub fn id(&self) -> TransactionId {
		self.id
	}

	pub fn version(&self) -> CommitVersion {
		self.read_version.unwrap_or(self.version)
	}

	pub fn base_version(&self) -> CommitVersion {
		self.version
	}

	pub fn read_as_of_version_exclusive(&mut self, version: CommitVersion) {
		self.read_version = Some(CommitVersion(version.0.saturating_sub(1)));
	}

	pub fn read_as_of_version_inclusive(&mut self, version: CommitVersion) -> Result<(), ValueError> {
		self.read_as_of_version_exclusive(CommitVersion(version.0 + 1));
		Ok(())
	}

	pub fn pending_writes(&self) -> &PendingWrites {
		&self.pending_writes
	}

	pub fn conflicts(&self) -> &ConflictManager {
		&self.conflicts
	}
}

impl MultiWriteTransaction {
	pub fn savepoint(&self) -> WriteSavepoint {
		WriteSavepoint {
			pending_writes: self.pending_writes.clone(),
			count: self.count,
			size: self.size,
			delta_log_len: self.delta_log.len(),
			removed_after_set_len: self.removed_after_set.len(),
			conflicts: self.conflicts.clone(),
			rebases: self.rebases.clone(),
			rewrites: self.rewrites.clone(),
		}
	}

	pub fn restore_savepoint(&mut self, sp: WriteSavepoint) {
		self.pending_writes = sp.pending_writes;
		self.count = sp.count;
		self.size = sp.size;
		self.delta_log.truncate(sp.delta_log_len);
		self.removed_after_set.truncate(sp.removed_after_set_len);
		self.conflicts = sp.conflicts;
		self.rebases = sp.rebases;
		self.rewrites = sp.rewrites;
	}
}

impl MultiWriteTransaction {
	pub fn marker(&mut self) -> Marker<'_> {
		Marker::new(&mut self.conflicts)
	}

	pub fn marker_with_pending_writes(&mut self) -> (Marker<'_>, &PendingWrites) {
		(Marker::new(&mut self.conflicts), &self.pending_writes)
	}

	pub fn mark_read(&mut self, k: &TaggedKey) {
		self.conflicts.mark_read(k);
	}

	pub fn mark_range(&mut self, range: TaggedKeyBoundRange) {
		self.conflicts.mark_range(range);
	}

	pub fn mark_partition_read(&mut self, storage: StorageId, partition: Partition) {
		self.conflicts.mark_member_read(storage, partition);
	}

	pub fn mark_write(&mut self, k: &TaggedKey) {
		self.conflicts.mark_write(k);
	}

	pub fn reserve_writes(&mut self, additional: usize) {
		self.conflicts.reserve_writes(additional);
	}

	pub(crate) fn track_partition_writes_only(&mut self) {
		self.conflicts.set_writes_only();
	}
}

fn row_bounds_to_typed(
	storage: StorageId,
	start: &Bound<StorageRowKey>,
	end: &Bound<StorageRowKey>,
) -> TaggedKeyBoundRange {
	let bound = |k: &StorageRowKey| TaggedKeyBound::Key(TaggedKey::Row(RowKey::new(storage, k.row())));
	let lower = match start {
		Bound::Included(k) => Bound::Included(bound(k)),
		Bound::Excluded(k) => Bound::Excluded(bound(k)),
		Bound::Unbounded => Bound::Included(storage_span_start(KeyTag::Row, storage)),
	};
	let upper = match end {
		Bound::Included(k) => Bound::Included(bound(k)),
		Bound::Excluded(k) => Bound::Excluded(bound(k)),
		Bound::Unbounded => Bound::Included(storage_span_end(KeyTag::Row, storage)),
	};
	TaggedKeyBoundRange {
		start: lower,
		end: upper,
	}
}

fn whole_partition(
	start: &Bound<StoragePartitionedRowKey>,
	end: &Bound<StoragePartitionedRowKey>,
) -> Option<Partition> {
	let (Bound::Included(first) | Bound::Excluded(first), Bound::Included(last)) = (start, end) else {
		return None;
	};
	let from_the_top = matches!(start, Bound::Excluded(_)) || first.row().0 == u64::MAX;
	(first.partition() == last.partition() && last.row().0 == u64::MIN && from_the_top).then(|| last.partition())
}

fn partitioned_row_bounds_to_typed(
	storage: StorageId,
	start: &Bound<StoragePartitionedRowKey>,
	end: &Bound<StoragePartitionedRowKey>,
) -> TaggedKeyBoundRange {
	let bound = |k: &StoragePartitionedRowKey| {
		TaggedKeyBound::Key(TaggedKey::PartitionedRow(PartitionedRowKey::new(storage, k.partition(), k.row())))
	};
	let lower = match start {
		Bound::Included(k) => Bound::Included(bound(k)),
		Bound::Excluded(k) => Bound::Excluded(bound(k)),
		Bound::Unbounded => Bound::Included(storage_span_start(KeyTag::PartitionedRow, storage)),
	};
	let upper = match end {
		Bound::Included(k) => Bound::Included(bound(k)),
		Bound::Excluded(k) => Bound::Excluded(bound(k)),
		Bound::Unbounded => Bound::Included(storage_span_end(KeyTag::PartitionedRow, storage)),
	};
	TaggedKeyBoundRange {
		start: lower,
		end: upper,
	}
}

fn storage_span_start(kind: KeyTag, storage: StorageId) -> TaggedKeyBound {
	TaggedKeyBound::prefix(kind, object_fields(ObjectId::from(storage)))
}

fn storage_span_end(kind: KeyTag, storage: StorageId) -> TaggedKeyBound {
	TaggedKeyBound::prefix(kind, object_fields(ObjectId::from(storage).prev()))
}

#[cfg(test)]
mod tests;
