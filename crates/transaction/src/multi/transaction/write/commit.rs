// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use core::mem;
use std::{collections::BTreeSet, slice::from_ref};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{
	event::transaction::PostCommitEvent,
	interface::{operator::OperatorSection, store::MultiVersionGet},
	wal::{CommitRecord, encoded::EncodedCommit},
};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion, SourceVersion},
	delta::{Delta, SetPre},
	key::any::TaggedKey,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store_multi::MultiStore;
use reifydb_value::{error::ValueError, reifydb_assertions, util::cowvec::CowVec, value::datetime::DateTime};
use reifydb_wal::{lsn::Lsn, sync::WalMode};
use tracing::{instrument, warn};

use crate::{
	commit::Committed,
	delta::optimize_deltas,
	error::TransactionError,
	multi::{
		lease::VersionLeaseGuard,
		oracle::{CreateCommitResult, Prepared},
		transaction::write::{MultiWriteTransaction, Phase, Rebase, Rewrite},
	},
	wal::check_record_size,
};

pub(crate) struct CommitRebase {
	store: MultiStore,
	context: TransactionContext,
	base: CommitVersion,
	rewrites: Vec<(TaggedKey, Rewrite)>,
	rebases: Vec<(TaggedKey, EncodedBytes, Vec<Rebase>)>,
}

impl MultiWriteTransaction {
	#[instrument(name = "transaction::command::commit_pending", level = "debug", skip(self), fields(
		txn_id = %self.id,
		pending_count = self.pending_writes.len()
	))]
	pub(crate) fn commit_pending(
		&mut self,
		mut deltas: CowVec<Delta>,
	) -> Result<(CommitVersion, Lsn, DateTime, CowVec<Delta>), ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		let base_version = self.base_version();
		let rebase = self.take_rebase();
		let prepared = match self.prepare_record(&mut deltas, base_version, rebase.is_some()) {
			Ok(prepared) => Prepared {
				before_visible: self.before_visible.take(),
				..prepared
			},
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
		let conflicts = mem::take(&mut self.conflicts);
		let base_version = self.base_version();

		let rebase = self.take_rebase();
		let result = self.oracle.advance_unchecked(deltas, rebase, conflicts);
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
			Some(EncodedCommit::pack(buf))
		};
		Ok(Prepared {
			snapshot_keys,
			buf,
			install: None,
			before_visible: None,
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
	pub(crate) fn build_deltas(&self) -> CowVec<Delta> {
		let deltas = self.delta_log.iter().map(|pending| pending.delta.clone());
		if self.delta_log.len() == self.pending_writes.len() {
			return CowVec::new(deltas.collect());
		}
		CowVec::new(optimize_deltas(deltas, &self.committed_pres))
	}

	pub(crate) fn resolve_removed_after_set(&mut self) -> Result<(), ValueError> {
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

	fn take_rebase(&mut self) -> Option<Box<CommitRebase>> {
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
		let context = TransactionContext::system(self.engine.runtime_context());
		let base = self.base_version();
		Some(Box::new(CommitRebase {
			store,
			context,
			base,
			rewrites,
			rebases,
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

	pub fn commit_before_visible(
		&mut self,
		before_visible: impl FnOnce(CommitVersion) + Send + Sync + 'static,
	) -> Result<CommitVersion, ValueError> {
		if self.pending_writes.is_empty() {
			self.discard();
			before_visible(CommitVersion(0));
			return Ok(CommitVersion(0));
		}
		self.before_visible = Some(Box::new(before_visible));
		self.commit()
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

	pub(crate) fn prepare_commit(&mut self) -> Result<CowVec<Delta>, ValueError> {
		self.resolve_removed_after_set()?;
		Ok(self.build_deltas())
	}

	pub(crate) fn commit_prepared(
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
	pub(crate) fn finalize_commit(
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

impl CommitRebase {
	pub(crate) fn run(self, deltas: &mut CowVec<Delta>, latest: CommitVersion) -> Result<(), ValueError> {
		for (key, rewrite) in self.rewrites {
			let at_base = MultiVersionGet::get(&self.store, &self.context, from_ref(&key), self.base)?
				.remove(0)
				.map(|row| row.bytes);
			let at_latest = MultiVersionGet::get(&self.store, &self.context, from_ref(&key), latest)?
				.remove(0)
				.map(|row| row.bytes);
			rewrite(deltas, at_base.as_ref(), at_latest.as_ref())?;
		}
		for (key, written, steps) in self.rebases {
			let Some(found) =
				MultiVersionGet::get(&self.store, &self.context, from_ref(&key), latest)?.remove(0)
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
	}
}
