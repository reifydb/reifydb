// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use core::mem;
use std::{
	cmp::Ordering,
	collections::{BTreeMap, BTreeSet},
	iter,
	ops::Bound,
	slice::from_ref,
	sync::Arc,
	vec,
};

use reifydb_codec::{key::encoded::EncodedKey, row::bytes::EncodedBytes};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion, SourceVersion},
	delta::{Delta, RemoveAnnounce, SetPre},
	event::transaction::PostCommitEvent,
	interface::{
		catalog::{object::ObjectId, storage::StorageId},
		operator::OperatorSection,
		store::{MultiVersionGet, MultiVersionRow},
	},
	key::{
		any::TaggedKey,
		bound::{TaggedKeyBound, TaggedKeyBoundRange, object_fields},
		row::{PartitionedRowKey, RowKey, StoragePartitionedRowKey, StorageRowKey},
		tag::KeyTag,
	},
	wal::CommitRecord,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store_commit::VersionedGetResult;
#[cfg(reifydb_assertions)]
use reifydb_value::util::hex::display as hex_display;
use reifydb_value::{
	byte_size::ByteSize,
	error::ValueError,
	reifydb_assertions,
	util::cowvec::CowVec,
	value::{datetime::DateTime, partition::Partition},
};
use reifydb_wal::{lsn::Lsn, sync::WalMode};
use tracing::{instrument, warn};

use super::{MultiTransaction, version::StandardVersionProvider};
#[cfg(feature = "testing")]
use crate::counting::OpCounts;
use crate::{
	TransactionId,
	commit::Committed,
	delta::optimize_deltas,
	error::TransactionError,
	multi::{
		RangeScope,
		conflict::ConflictManager,
		lease::VersionLeaseGuard,
		marker::Marker,
		oracle::{CommitRebase, CreateCommitResult, Oracle, Prepared},
		pending::PendingWrites,
		types::{DeltaEntry, TransactionValue},
	},
	wal::check_record_size,
};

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

	pub fn mark_write(&mut self, k: &TaggedKey) {
		self.conflicts.mark_write(k);
	}

	pub fn reserve_writes(&mut self, additional: usize) {
		self.conflicts.reserve_writes(additional);
	}

	pub(crate) fn disable_conflict_tracking(&mut self) {
		self.conflicts.set_disabled();
	}
}

impl MultiWriteTransaction {
	pub fn rewrite_on(&mut self, key: &TaggedKey, rewrite: Rewrite) {
		self.rewrites.entry(key.clone()).or_insert(rewrite);
	}

	pub fn set_rebased(&mut self, entries: Vec<(TaggedKey, EncodedBytes, Rebase)>) -> Result<(), ValueError> {
		let mut batched: BTreeMap<TaggedKey, EncodedBytes> = BTreeMap::new();
		let mut writes = Vec::with_capacity(entries.len());
		for (key, bytes, rebase) in entries {
			let pending = match batched.get(&key) {
				Some(earlier) => Some(Some(earlier.clone())),
				None => self.pending_writes.get(&key).map(|entry| entry.bytes().cloned()),
			};
			match (pending, self.rebases.get_mut(&key)) {
				(None, _) => {
					self.rebases.insert(key.clone(), (bytes.clone(), vec![rebase]));
				}
				(Some(Some(pending)), Some((written, steps))) if pending == *written => {
					*written = bytes.clone();
					steps.push(rebase);
				}
				_ => {
					self.rebases.remove(&key);
				}
			}
			batched.insert(key.clone(), bytes.clone());
			writes.push((key, bytes, SetPre::Unknown));
		}
		self.set_with_pre(writes)
	}

	#[instrument(name = "transaction::command::set", level = "trace", skip_all, fields(
		txn_id = %self.id,
		entries = entries.len()
	))]
	pub fn set(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError> {
		self.set_with_pre(entries.into_iter().map(|(key, bytes)| (key, bytes, SetPre::Unknown)))
	}

	#[instrument(name = "transaction::command::set_with_pre", level = "trace", skip_all, fields(
		txn_id = %self.id
	))]
	pub fn set_with_pre(
		&mut self,
		entries: impl IntoIterator<Item = (TaggedKey, EncodedBytes, SetPre), IntoIter: ExactSizeIterator>,
	) -> Result<(), ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		let entries = entries.into_iter();
		if entries.len() == 0 {
			return Ok(());
		}
		let version = self.base_version();
		let pending: Vec<DeltaEntry> = entries
			.map(|(key, bytes, pre)| DeltaEntry {
				delta: Delta::Set {
					key,
					bytes,
					pre,
				},
				version,
			})
			.collect();
		#[cfg(feature = "testing")]
		{
			self.op_counts.set_call(pending.iter().map(|entry| entry.key().kind()));
		}
		reifydb_assertions! {
			for entry in &pending {
				assert!(
					!matches!(entry.key(), TaggedKey::OperatorState(_)),
					"operator state must reach the operator store through the committer split, never \
					 the multi store: {}",
					hex_display(entry.key().encode().as_ref())
				);
			}
		}
		let size = pending
			.iter()
			.fold(ByteSize::ZERO, |total, entry| total + self.pending_writes.estimate_size(entry));
		self.admit(pending.len() as u64, size)?;
		self.conflicts.reserve_writes(pending.len());
		self.delta_log.reserve(pending.len());
		for entry in pending {
			self.apply(entry);
		}
		Ok(())
	}

	#[instrument(name = "transaction::command::remove_with_pre", level = "trace", skip(self, entries), fields(
		txn_id = %self.id,
		keys = entries.len()
	))]
	pub fn remove_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError> {
		self.remove_deltas(entries.into_iter().map(|(key, pre)| Delta::remove_announced(key, pre)))
	}

	#[instrument(name = "transaction::command::remove", level = "trace", skip(self, ctx, entries), fields(
		txn_id = %self.id,
		keys = entries.len()
	))]
	pub fn remove(
		&mut self,
		ctx: &TransactionContext,
		entries: Vec<(TaggedKey, Option<EncodedBytes>)>,
	) -> Result<(), ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		if entries.is_empty() {
			return Ok(());
		}
		#[cfg(feature = "testing")]
		{
			self.op_counts.remove_call(entries.iter().map(|(key, _)| key.kind()));
		}
		let version = self.base_version();
		let mut removed: BTreeSet<&TaggedKey> = BTreeSet::new();
		let first: Vec<bool> = entries.iter().map(|(key, _)| removed.insert(key)).collect();
		let unread: Vec<TaggedKey> = entries
			.iter()
			.zip(&first)
			.filter(|((_, pre), first)| **first && pre.is_none())
			.map(|((key, _), _)| key.clone())
			.collect();
		let mut read = self.get(ctx, &unread)?.into_iter();
		let mut pending: Vec<DeltaEntry> = Vec::with_capacity(entries.len());
		for ((key, pre), first) in entries.into_iter().zip(first) {
			let announce = match pre {
				Some(pre) => RemoveAnnounce::Announced {
					pre,
				},
				None if !first => RemoveAnnounce::Silent,
				None => match read.next().flatten() {
					Some(found) => RemoveAnnounce::Announced {
						pre: found.bytes().clone(),
					},
					None => RemoveAnnounce::Silent,
				},
			};
			pending.push(DeltaEntry {
				delta: Delta::Remove {
					key,
					announce,
				},
				version,
			});
		}
		reifydb_assertions! {
			for entry in &pending {
				assert!(
					!matches!(entry.key(), TaggedKey::OperatorState(_)),
					"operator state must reach the operator store through the committer split, never \
					 the multi store: {}",
					hex_display(entry.key().encode().as_ref())
				);
			}
		}
		let size = pending
			.iter()
			.fold(ByteSize::ZERO, |total, entry| total + self.pending_writes.estimate_size(entry));
		self.admit(pending.len() as u64, size)?;
		self.conflicts.reserve_writes(pending.len());
		self.delta_log.reserve(pending.len());
		for entry in pending {
			self.apply(entry);
		}
		Ok(())
	}

	#[instrument(name = "transaction::command::remove_unobserved", level = "trace", skip(self, ctx), fields(
		txn_id = %self.id,
		key = ?key
	))]
	fn remove_unobserved_any(&mut self, ctx: &TransactionContext, key: TaggedKey) -> Result<(), ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		#[cfg(feature = "testing")]
		{
			self.op_counts.key(key.kind()).removes += 1;
		}
		let announce = match self.get(ctx, &[key.clone()])?.pop().flatten() {
			Some(found) => RemoveAnnounce::Unobserved {
				pre: found.bytes().clone(),
			},
			None => RemoveAnnounce::Silent,
		};
		self.modify(DeltaEntry {
			delta: Delta::Remove {
				key,
				announce,
			},
			version: self.base_version(),
		})
	}

	pub fn remove_unobserved<K: Into<TaggedKey> + Clone>(
		&mut self,
		ctx: &TransactionContext,
		key: &K,
	) -> Result<(), ValueError> {
		self.remove_unobserved_any(ctx, key.clone().into())
	}

	#[instrument(name = "transaction::command::remove_unobserved_with_pre", level = "trace", skip(self, entries), fields(
		txn_id = %self.id,
		keys = entries.len()
	))]
	pub fn remove_unobserved_with_pre(
		&mut self,
		entries: Vec<(TaggedKey, EncodedBytes)>,
	) -> Result<(), ValueError> {
		self.remove_deltas(entries.into_iter().map(|(key, pre)| Delta::remove_unobserved(key, pre)))
	}

	#[instrument(name = "transaction::command::remove_silent", level = "trace", skip(self, keys), fields(
		txn_id = %self.id,
		keys = keys.len()
	))]
	pub fn remove_silent(&mut self, keys: Vec<TaggedKey>) -> Result<(), ValueError> {
		self.remove_deltas(keys.into_iter().map(Delta::remove_silent))
	}

	fn remove_deltas(&mut self, deltas: impl ExactSizeIterator<Item = Delta>) -> Result<(), ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		if deltas.len() == 0 {
			return Ok(());
		}
		let version = self.base_version();
		let pending: Vec<DeltaEntry> = deltas
			.map(|delta| DeltaEntry {
				delta,
				version,
			})
			.collect();
		#[cfg(feature = "testing")]
		{
			for entry in &pending {
				self.op_counts.key(entry.key().kind()).removes += 1;
			}
		}
		reifydb_assertions! {
			for entry in &pending {
				assert!(
					!matches!(entry.key(), TaggedKey::OperatorState(_)),
					"operator state must reach the operator store through the committer split, never \
					 the multi store: {}",
					hex_display(entry.key().encode().as_ref())
				);
			}
		}
		let size = pending
			.iter()
			.fold(ByteSize::ZERO, |total, entry| total + self.pending_writes.estimate_size(entry));
		self.admit(pending.len() as u64, size)?;
		self.conflicts.reserve_writes(pending.len());
		self.delta_log.reserve(pending.len());
		for entry in pending {
			self.apply(entry);
		}
		Ok(())
	}

	#[instrument(name = "transaction::multi::rollback", level = "debug", skip(self), fields(txn_id = %self.id))]
	pub fn rollback(&mut self) -> Result<(), ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}

		self.pending_writes.rollback();
		self.conflicts.rollback();
		self.delta_log.clear();
		self.removed_after_set.clear();
		Ok(())
	}

	#[instrument(name = "transaction::command::get_committed", level = "trace", skip(self, ctx, keys), fields(
		txn_id = %self.id,
		keys = keys.len()
	))]
	pub fn get_committed(
		&mut self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<TransactionValue>>, ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		#[cfg(feature = "testing")]
		{
			self.op_counts.get_committed_call(keys.iter().map(TaggedKey::kind));
		}
		let version = self.version();
		let encoded: Vec<EncodedKey> = keys.iter().map(TaggedKey::encode).collect();
		for key in keys {
			self.conflicts.mark_read(key);
		}
		let found = self.engine.store.get_versioned(ctx, &encoded, version)?;
		Ok(keys.iter()
			.zip(&encoded)
			.map(|(key, encoded)| match found.get(encoded) {
				Some(VersionedGetResult::Value {
					value,
					version,
				}) => Some(MultiVersionRow {
					key: key.clone(),
					bytes: EncodedBytes(value.clone()),
					version: *version,
				}
				.into()),
				_ => None,
			})
			.collect())
	}

	#[instrument(name = "transaction::command::get", level = "trace", skip(self, ctx, keys), fields(
		txn_id = %self.id,
		keys = keys.len()
	))]
	pub fn get(
		&mut self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<TransactionValue>>, ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		if keys.is_empty() {
			return Ok(Vec::new());
		}
		#[cfg(feature = "testing")]
		{
			self.op_counts.get_call(keys.iter().map(TaggedKey::kind));
		}
		self.read_many(ctx, keys)
	}

	#[instrument(name = "transaction::command::contains", level = "trace", skip(self, ctx, keys), fields(
		txn_id = %self.id,
		keys = keys.len()
	))]
	pub fn contains(&mut self, ctx: &TransactionContext, keys: &[TaggedKey]) -> Result<Vec<bool>, ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		if keys.is_empty() {
			return Ok(Vec::new());
		}
		#[cfg(feature = "testing")]
		{
			self.op_counts.contains_call(keys.iter().map(TaggedKey::kind));
		}
		Ok(self.read_many(ctx, keys)?.iter().map(Option::is_some).collect())
	}

	fn read_many(
		&mut self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<TransactionValue>>, ValueError> {
		let version = self.version();
		let mut found: Vec<Option<TransactionValue>> = Vec::with_capacity(keys.len());
		let mut unread: Vec<usize> = Vec::new();
		for (slot, key) in keys.iter().enumerate() {
			match self.pending_writes.get(key) {
				Some(pending) => found.push(pending.bytes().map(|bytes| {
					DeltaEntry {
						delta: Delta::Set {
							key: pending.key().clone(),
							bytes: bytes.clone(),
							pre: SetPre::Unknown,
						},
						version: pending.version,
					}
					.into()
				})),
				None => {
					self.conflicts.mark_read(key);
					unread.push(slot);
					found.push(None);
				}
			}
		}
		if unread.is_empty() {
			return Ok(found);
		}
		let snapshot: Vec<TaggedKey> = unread.iter().map(|&slot| keys[slot].clone()).collect();
		for (slot, committed) in unread.into_iter().zip(self.engine.get(ctx, &snapshot, version)?) {
			found[slot] = committed.map(Into::into);
		}
		Ok(found)
	}
}

impl MultiWriteTransaction {
	#[instrument(name = "transaction::command::modify", level = "trace", skip(self, pending), fields(
		txn_id = %self.id,
		is_remove = pending.was_removed()
	))]
	fn modify(&mut self, pending: DeltaEntry) -> Result<(), ValueError> {
		reifydb_assertions! {
			assert!(
				!matches!(pending.key(), TaggedKey::OperatorState(_)),
				"operator state must reach the operator store through the committer split, never the \
				 multi store: {}",
				hex_display(pending.key().encode().as_ref())
			);
		}

		let size = self.pending_writes.estimate_size(&pending);
		self.admit(1, size)?;
		self.apply(pending);
		Ok(())
	}

	fn admit(&mut self, entries: u64, size: ByteSize) -> Result<(), ValueError> {
		let cnt = self.count + entries;
		let size = self.size + size;
		if cnt >= self.pending_writes.max_batch_entries() || size >= self.pending_writes.max_batch_size() {
			return Err(TransactionError::TooLarge.into());
		}

		self.count = cnt;
		self.size = size;
		Ok(())
	}

	fn apply(&mut self, pending: DeltaEntry) {
		self.conflicts.mark_write(pending.key());

		self.delta_log.push(pending.clone());
		let removes = matches!(pending.delta, Delta::Remove { .. });
		let replaced = self.pending_writes.insert(pending);
		if removes
			&& let Some(DeltaEntry {
				delta: Delta::Set {
					key,
					..
				},
				..
			}) = replaced
		{
			self.removed_after_set.push(key);
		}
	}
}

impl MultiWriteTransaction {
	#[instrument(name = "transaction::command::commit_pending", level = "debug", skip(self), fields(
		txn_id = %self.id,
		pending_count = self.pending_writes.len()
	))]
	fn commit_pending(
		&mut self,
		mut deltas: CowVec<Delta>,
	) -> Result<(CommitVersion, Lsn, DateTime, CowVec<Delta>), ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		let base_version = self.base_version();
		let rebase = self.take_rebase();
		let prepared = match self.prepare_record(&mut deltas, base_version, rebase.is_some()) {
			Ok(prepared) => prepared,
			Err(err) => {
				self.release_read_snapshot(base_version);
				return Err(err);
			}
		};
		let conflict_manager = mem::take(&mut self.conflicts);

		let result = match rebase {
			None => self.oracle.new_commit(base_version, conflict_manager, deltas, Some(prepared)),
			Some(rebase) => self.oracle.new_commit_rebased(
				base_version,
				conflict_manager,
				deltas,
				rebase,
				Some(prepared),
			),
		};
		self.release_read_snapshot(base_version);
		let (result, deltas) = result?;

		match result {
			CreateCommitResult::Conflict(conflicts) => {
				self.conflicts = conflicts;
				Err(TransactionError::Conflict.into())
			}
			CreateCommitResult::TooOld => Err(TransactionError::TooOld.into()),
			CreateCommitResult::Success {
				version,
				lsn,
				at,
			} => {
				self.pending_query_pin = Some(version);
				self.clear_pending_state();
				Ok((version, lsn, at, deltas))
			}
		}
	}

	#[instrument(name = "transaction::command::commit_pending_unchecked", level = "debug", skip(self), fields(
		txn_id = %self.id,
		pending_count = self.pending_writes.len()
	))]
	fn commit_pending_unchecked(
		&mut self,
		deltas: CowVec<Delta>,
	) -> Result<(CommitVersion, Lsn, DateTime, CowVec<Delta>), ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		let _ = mem::take(&mut self.conflicts);
		let base_version = self.base_version();

		let rebase = self.take_rebase();
		let result = self.oracle.advance_unchecked(deltas, rebase);
		self.release_read_snapshot(base_version);
		let (result, deltas) = result?;

		match result {
			CreateCommitResult::Conflict(_) => unreachable!("advance_unchecked never reports a conflict"),
			CreateCommitResult::TooOld => {
				unreachable!("advance_unchecked never reports a too old snapshot")
			}
			CreateCommitResult::Success {
				version,
				lsn,
				at,
			} => {
				self.pending_query_pin = Some(version);
				self.clear_pending_state();
				Ok((version, lsn, at, deltas))
			}
		}
	}

	fn prepare_record(
		&self,
		deltas: &mut CowVec<Delta>,
		base: CommitVersion,
		rebased: bool,
	) -> Result<Prepared, ValueError> {
		let snapshot_keys: Vec<TaggedKey> = deltas
			.iter()
			.filter_map(|delta| match delta {
				Delta::Set {
					key,
					pre: SetPre::Unknown,
					..
				} => Some(key.clone()),
				_ => None,
			})
			.collect();
		if !snapshot_keys.is_empty() {
			let ctx = TransactionContext::system(self.engine.runtime_context());
			let mut found = self.engine.get(&ctx, &snapshot_keys, base)?.into_iter();
			for delta in deltas.make_mut() {
				if let Delta::Set {
					pre,
					..
				} = delta && matches!(pre, SetPre::Unknown)
				{
					*pre = match found.next().expect("one snapshot entry per unknown pre") {
						Some(committed) => SetPre::Present(committed.bytes),
						None => SetPre::Absent,
					};
				}
			}
		}
		let buf = if rebased {
			None
		} else {
			let persistent: Vec<&Delta> =
				deltas.iter().filter(|delta| self.engine.store.is_persistent(delta.key())).collect();
			let mut buf = Vec::new();
			CommitRecord::encode_refs(
				CommitVersion(0),
				SourceVersion(0),
				&persistent,
				&OperatorSection::default(),
				&[],
				&mut buf,
			);
			check_record_size(&self.oracle.wal, &buf)?;
			Some(buf)
		};
		Ok(Prepared {
			snapshot_keys,
			buf,
		})
	}

	#[inline]
	fn release_read_snapshot(&mut self, base_version: CommitVersion) {
		if self.phase == Phase::Active {
			self.oracle.query.mark_finished(base_version);
			self.transition_to(Phase::QueryDone);
		}
	}

	#[inline]
	fn build_deltas(&self) -> CowVec<Delta> {
		let deltas = self.delta_log.iter().map(|pending| pending.delta.clone());
		if self.delta_log.len() == self.pending_writes.len() {
			return CowVec::new(deltas.collect());
		}
		CowVec::new(optimize_deltas(deltas, &self.committed_pres))
	}

	fn resolve_removed_after_set(&mut self) -> Result<(), ValueError> {
		let mut keys = mem::take(&mut self.removed_after_set);
		if keys.is_empty() {
			return Ok(());
		}
		keys.sort();
		keys.dedup();
		let mut first: BTreeSet<&TaggedKey> = BTreeSet::new();
		let mut known: BTreeSet<&TaggedKey> = BTreeSet::new();
		for entry in &self.delta_log {
			if first.insert(entry.key())
				&& matches!(
					entry.delta,
					Delta::Set {
						pre: SetPre::Absent | SetPre::Present(_),
						..
					}
				) {
				known.insert(entry.key());
			}
		}
		let keys: Vec<TaggedKey> = keys.into_iter().filter(|key| !known.contains(key)).collect();
		if keys.is_empty() {
			return Ok(());
		}
		let ctx = TransactionContext::system(self.engine.runtime_context());
		let found = self.get_committed(&ctx, &keys)?;
		self.committed_pres = keys
			.into_iter()
			.zip(found)
			.filter_map(|(key, found)| Some((key, found?.bytes().clone())))
			.collect();
		Ok(())
	}

	fn take_rebase(&mut self) -> Option<CommitRebase> {
		let rebases: Vec<(TaggedKey, EncodedBytes, Vec<Rebase>)> = mem::take(&mut self.rebases)
			.into_iter()
			.filter(|(key, (written, _))| {
				self.pending_writes.get(key).and_then(|entry| entry.bytes()) == Some(written)
			})
			.map(|(key, (written, steps))| (key, written, steps))
			.collect();
		let rewrites: Vec<(TaggedKey, Rewrite)> = mem::take(&mut self.rewrites).into_iter().collect();
		if rebases.is_empty() && rewrites.is_empty() {
			return None;
		}
		let store = self.engine.store.clone();
		let ctx = TransactionContext::system(self.engine.runtime_context());
		let base = self.base_version();
		Some(Box::new(move |deltas: &mut CowVec<Delta>, latest: CommitVersion| {
			for (key, rewrite) in rewrites {
				let at_base = MultiVersionGet::get(&store, &ctx, from_ref(&key), base)?
					.remove(0)
					.map(|row| row.bytes);
				let at_latest = MultiVersionGet::get(&store, &ctx, from_ref(&key), latest)?
					.remove(0)
					.map(|row| row.bytes);
				rewrite(deltas, at_base.as_ref(), at_latest.as_ref())?;
			}
			for (key, written, steps) in rebases {
				let Some(found) = MultiVersionGet::get(&store, &ctx, from_ref(&key), latest)?.remove(0)
				else {
					continue;
				};
				let mut rebased = found.bytes;
				for step in &steps {
					rebased = step(&rebased)?;
				}
				if rebased == written {
					continue;
				}
				for delta in deltas.make_mut() {
					if let Delta::Set {
						key: set_key,
						bytes,
						..
					} = delta && *set_key == key
					{
						*bytes = rebased.clone();
					}
				}
			}
			Ok(())
		}))
	}

	fn clear_present_tags(&mut self) {
		for entry in &mut self.delta_log {
			if let Delta::Set {
				pre: pre @ SetPre::Present(_),
				..
			} = &mut entry.delta
			{
				*pre = SetPre::Unknown;
			}
		}
	}

	#[inline]
	fn clear_pending_state(&mut self) {
		let _ = mem::take(&mut self.pending_writes);
		let _ = mem::take(&mut self.delta_log);
		let _ = mem::take(&mut self.removed_after_set);
		let _ = mem::take(&mut self.committed_pres);
	}
}

impl MultiWriteTransaction {
	#[instrument(name = "transaction::multi::commit", level = "debug", skip(self), fields(pending_count = self.pending_writes().len()))]
	pub fn commit(&mut self) -> Result<CommitVersion, ValueError> {
		self.commit_with(|_| {})
	}

	pub fn commit_with(&mut self, before_publish: impl FnOnce(CommitVersion)) -> Result<CommitVersion, ValueError> {
		if self.pending_writes.is_empty() {
			self.discard();
			before_publish(CommitVersion(0));
			return Ok(CommitVersion(0));
		}
		let deltas = self.prepare_commit()?;
		self.commit_prepared(deltas, before_publish)
	}

	fn prepare_commit(&mut self) -> Result<CowVec<Delta>, ValueError> {
		self.resolve_removed_after_set()?;
		Ok(self.build_deltas())
	}

	fn commit_prepared(
		&mut self,
		deltas: CowVec<Delta>,
		before_publish: impl FnOnce(CommitVersion),
	) -> Result<CommitVersion, ValueError> {
		let (commit_version, lsn, at, deltas) = self.commit_pending(deltas)?;
		self.finalize_commit(commit_version, lsn, at, deltas, before_publish)
	}

	#[instrument(name = "transaction::multi::commit_unchecked", level = "debug", skip(self), fields(pending_count = self.pending_writes().len()))]
	pub(crate) fn commit_unchecked(&mut self) -> Result<Committed, ValueError> {
		self.commit_unchecked_with(|_| {})
	}

	pub(crate) fn commit_unchecked_with(
		&mut self,
		before_publish: impl FnOnce(CommitVersion),
	) -> Result<Committed, ValueError> {
		if self.pending_writes.is_empty() {
			self.discard();
			before_publish(CommitVersion(0));
			return Ok(Committed {
				version: CommitVersion(0),
				lsn: None,
			});
		}
		self.clear_present_tags();
		self.resolve_removed_after_set()?;
		let deltas = self.build_deltas();
		let (commit_version, lsn, at, deltas) = self.commit_pending_unchecked(deltas)?;
		let version = self.finalize_commit(commit_version, lsn, at, deltas, before_publish)?;
		Ok(Committed {
			version,
			lsn: Some(lsn),
		})
	}

	#[inline]
	fn finalize_commit(
		&mut self,
		commit_version: CommitVersion,
		lsn: Lsn,
		at: DateTime,
		deltas: CowVec<Delta>,
		before_publish: impl FnOnce(CommitVersion),
	) -> Result<CommitVersion, ValueError> {
		reifydb_assertions! {
			assert_ne!(
				commit_version, 0,
				"finalize_commit reached with commit_version=0 but {} non-empty deltas; \
				 CommitVersion(0) is the empty/discarded sentinel callers read as 'nothing \
				 committed', so committing real deltas at it would silently drop them",
				deltas.len()
			);
		}
		let self_lease = self.oracle.leases.try_acquire(commit_version, self.oracle.query.done_until()).ok();
		reifydb_assertions! {
			assert!(
				self_lease.is_some(),
				"self-version lease on freshly-committed version {} must succeed: it is the newest \
				 version so query.done_until() < it; failing means the historical-GC cutoff passed our \
				 own commit version before its post-commit hooks ran",
				commit_version.0
			);
		}
		self.self_lease = self_lease;
		if let Some(v) = self.pending_query_pin.take() {
			self.oracle.query.mark_finished(v);
		}
		self.discard();
		if self.oracle.wal.mode() == WalMode::Sync && self.oracle.wal.durable() < Some(lsn) {
			self.oracle.wal.sync().unwrap_or_else(|err| {
				panic!("commit {} failed to flush the commit log: {err}", commit_version.0)
			});
		}
		before_publish(commit_version);
		self.publish(commit_version, lsn, at, deltas);
		Ok(commit_version)
	}

	#[inline]
	fn publish(&self, commit_version: CommitVersion, lsn: Lsn, at: DateTime, deltas: CowVec<Delta>) {
		self.oracle.done_commit(commit_version);
		let version = ChangeVersion {
			commit: commit_version,
			source: SourceVersion::from(commit_version),
		};
		self.engine.event_bus.emit(PostCommitEvent::new(deltas, version, lsn, at, CowVec::new(Vec::new())));
	}
}

impl MultiWriteTransaction {
	#[instrument(name = "transaction::command::discard", level = "trace", skip(self), fields(txn_id = %self.id))]
	pub fn discard(&mut self) {
		if let Some(v) = self.pending_query_pin.take() {
			self.oracle.query.mark_finished(v);
		}
		match self.phase {
			Phase::Discarded => return,
			Phase::Active => self.oracle.query.mark_finished(self.version),
			Phase::QueryDone => {}
		}
		self.transition_to(Phase::Discarded);
	}

	pub(crate) fn take_self_lease(&mut self) -> Option<VersionLeaseGuard> {
		self.self_lease.take()
	}
}

impl MultiWriteTransaction {
	pub fn range(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		#[cfg(feature = "testing")]
		self.op_counts.range_call();
		let multi_scope = scope.into_multi(self.version());
		let encoded = range.encode();
		let (mut marker, pw) = self.marker_with_pending_writes();

		marker.mark_range(range.clone());

		let pending: Vec<(TaggedKey, DeltaEntry)> = pw
			.range((range.start.as_ref(), range.end.as_ref()))
			.map(|(_, v)| (v.delta.key().clone(), v.clone()))
			.collect();

		let storage_iter = self.engine.store.range(ctx, encoded, multi_scope, batch_size);

		Box::new(MergePendingIterator::new(pending, storage_iter, false))
	}

	pub fn range_row(
		&mut self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StorageRowKey>,
		end: Bound<StorageRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<StorageRowKey>, ValueError>> + Send + '_> {
		#[cfg(feature = "testing")]
		self.op_counts.range_call();
		let multi_scope = scope.into_multi(self.version());
		let range = row_bounds_to_typed(storage, &start, &end);
		let (mut marker, pw) = self.marker_with_pending_writes();

		marker.mark_range(range.clone());

		let pending: Vec<(StorageRowKey, DeltaEntry)> = pw
			.range((range.start.as_ref(), range.end.as_ref()))
			.filter_map(|(k, v)| {
				let TaggedKeyBound::Key(TaggedKey::Row(decoded)) = k else {
					return None;
				};
				(decoded.storage == storage).then(|| (StorageRowKey::new(decoded.row), v.clone()))
			})
			.collect();

		let storage_iter = self.engine.store.range_row(ctx, storage, start, end, multi_scope, batch_size);

		Box::new(MergePendingIterator::new(pending, storage_iter, false))
	}

	pub fn range_partitioned_row(
		&mut self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StoragePartitionedRowKey>,
		end: Bound<StoragePartitionedRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<StoragePartitionedRowKey>, ValueError>> + Send + '_> {
		#[cfg(feature = "testing")]
		self.op_counts.range_call();
		let multi_scope = scope.into_multi(self.version());
		let range = partitioned_row_bounds_to_typed(storage, &start, &end);
		let whole_partition = whole_partition(&start, &end);
		let (mut marker, pw) = self.marker_with_pending_writes();

		match whole_partition {
			Some(partition) => marker.mark_member(storage, partition),
			None => marker.mark_range(range.clone()),
		}

		let pending: Vec<(StoragePartitionedRowKey, DeltaEntry)> = pw
			.range((range.start.as_ref(), range.end.as_ref()))
			.filter_map(|(k, v)| {
				let TaggedKeyBound::Key(TaggedKey::PartitionedRow(decoded)) = k else {
					return None;
				};
				(decoded.storage == storage).then(|| {
					(StoragePartitionedRowKey::new(decoded.partition, decoded.row), v.clone())
				})
			})
			.collect();

		let storage_iter =
			self.engine.store.range_partitioned_row(ctx, storage, start, end, multi_scope, batch_size);

		Box::new(MergePendingIterator::new(pending, storage_iter, false))
	}

	pub fn range_persistence(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		#[cfg(feature = "testing")]
		self.op_counts.range_call();
		let multi_scope = scope.into_multi(self.version());
		let encoded = range.encode();
		let (mut marker, pw) = self.marker_with_pending_writes();

		marker.mark_range(range.clone());

		let pending: Vec<(TaggedKey, DeltaEntry)> = pw
			.range((range.start.as_ref(), range.end.as_ref()))
			.map(|(_, v)| (v.delta.key().clone(), v.clone()))
			.collect();

		let storage_iter = self.engine.store.range_persistence(ctx, encoded, multi_scope, batch_size);

		Box::new(MergePendingIterator::new(pending, storage_iter, false))
	}

	pub fn range_rev(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		#[cfg(feature = "testing")]
		self.op_counts.range_call();
		let multi_scope = scope.into_multi(self.version());
		let encoded = range.encode();
		let (mut marker, pw) = self.marker_with_pending_writes();

		marker.mark_range(range.clone());

		let pending: Vec<(TaggedKey, DeltaEntry)> = pw
			.range((range.start.as_ref(), range.end.as_ref()))
			.rev()
			.map(|(_, v)| (v.delta.key().clone(), v.clone()))
			.collect();

		let storage_iter = self.engine.store.range_rev(ctx, encoded, multi_scope, batch_size);

		Box::new(MergePendingIterator::new(pending, storage_iter, true))
	}

	pub fn range_rev_untracked(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		#[cfg(feature = "testing")]
		self.op_counts.range_call();
		let multi_scope = scope.into_multi(self.version());
		let encoded = range.encode();
		let (_, pw) = self.marker_with_pending_writes();

		let pending: Vec<(TaggedKey, DeltaEntry)> = pw
			.range((range.start.as_ref(), range.end.as_ref()))
			.rev()
			.map(|(_, v)| (v.delta.key().clone(), v.clone()))
			.collect();

		let storage_iter = self.engine.store.range_rev(ctx, encoded, multi_scope, batch_size);

		Box::new(MergePendingIterator::new(pending, storage_iter, true))
	}

	pub fn range_rev_persistence(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		#[cfg(feature = "testing")]
		self.op_counts.range_call();
		let multi_scope = scope.into_multi(self.version());
		let encoded = range.encode();
		let (mut marker, pw) = self.marker_with_pending_writes();

		marker.mark_range(range.clone());

		let pending: Vec<(TaggedKey, DeltaEntry)> = pw
			.range((range.start.as_ref(), range.end.as_ref()))
			.rev()
			.map(|(_, v)| (v.delta.key().clone(), v.clone()))
			.collect();

		let storage_iter = self.engine.store.range_rev_persistence(ctx, encoded, multi_scope, batch_size);

		Box::new(MergePendingIterator::new(pending, storage_iter, true))
	}
}

pub(crate) struct MergePendingIterator<I, K = EncodedKey> {
	pending_iter: iter::Peekable<vec::IntoIter<(K, DeltaEntry)>>,
	storage_iter: I,
	next_storage: Option<MultiVersionRow<K>>,
	reverse: bool,
}

impl<I, K> MergePendingIterator<I, K>
where
	K: Ord,
	I: Iterator<Item = Result<MultiVersionRow<K>, ValueError>>,
{
	pub(crate) fn new(pending: Vec<(K, DeltaEntry)>, storage_iter: I, reverse: bool) -> Self {
		Self {
			pending_iter: pending.into_iter().peekable(),
			storage_iter,
			next_storage: None,
			reverse,
		}
	}
}

impl<I, K> Iterator for MergePendingIterator<I, K>
where
	K: Ord,
	I: Iterator<Item = Result<MultiVersionRow<K>, ValueError>>,
{
	type Item = Result<MultiVersionRow<K>, ValueError>;

	fn next(&mut self) -> Option<Self::Item> {
		loop {
			if self.next_storage.is_none() {
				self.next_storage = match self.storage_iter.next() {
					Some(Ok(v)) => Some(v),
					Some(Err(e)) => return Some(Err(e)),
					None => None,
				};
			}

			match (self.pending_iter.peek(), &self.next_storage) {
				(Some((pending_key, _)), Some(storage_val)) => {
					let cmp = pending_key.cmp(&storage_val.key);
					let should_yield_pending = if self.reverse {
						matches!(cmp, Ordering::Greater)
					} else {
						matches!(cmp, Ordering::Less)
					};

					if should_yield_pending {
						let (key, value) = self.pending_iter.next().unwrap();
						if let Some(bytes) = value.bytes() {
							return Some(Ok(MultiVersionRow {
								key,
								bytes: bytes.clone(),
								version: value.version,
							}));
						}
					} else if matches!(cmp, Ordering::Equal) {
						let (key, value) = self.pending_iter.next().unwrap();
						self.next_storage = None;
						if let Some(bytes) = value.bytes() {
							return Some(Ok(MultiVersionRow {
								key,
								bytes: bytes.clone(),
								version: value.version,
							}));
						}
					} else {
						return Some(Ok(self.next_storage.take().unwrap()));
					}
				}
				(Some(_), None) => {
					let (key, value) = self.pending_iter.next().unwrap();
					if let Some(bytes) = value.bytes() {
						return Some(Ok(MultiVersionRow {
							key,
							bytes: bytes.clone(),
							version: value.version,
						}));
					}
				}
				(None, Some(_)) => {
					return Some(Ok(self.next_storage.take().unwrap()));
				}
				(None, None) => return None,
			}
		}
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
