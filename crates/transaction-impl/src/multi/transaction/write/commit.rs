// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use core::mem;
use std::collections::{BTreeMap, BTreeSet};

use reifydb_core::{
	event::transaction::PostCommitEvent,
	interface::operator::OperatorSection,
	wal::{CommitRecord, lsn::Lsn, sync::WalMode},
};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion, SourceVersion},
	delta::{Delta, SetPre},
	key::any::TaggedKey,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_transaction_api::{error::TransactionError, multi::lease::VersionLeaseGuard};
use reifydb_value::{error::ValueError, reifydb_assertions, util::cowvec::CowVec, value::datetime::DateTime};
use tracing::{instrument, warn};

use crate::{
	delta::optimize_deltas,
	multi::{
		oracle::{CreateCommitResult, Prepared, PreparedRecord},
		transaction::write::{MultiWriteTransactionImpl, Phase},
	},
	wal::check_record_size,
};

impl MultiWriteTransactionImpl {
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
		let prepared = match self.prepare_record(&mut deltas, base_version) {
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

		let result = self.oracle.new_commit(base_version, conflict_manager, deltas, Some(prepared));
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

	fn prepare_record(&self, deltas: &mut CowVec<Delta>, base: CommitVersion) -> Result<Prepared, ValueError> {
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
		let (plain, merged) = deltas.split_at(deltas.len() - self.merges.len());
		let persistent: Vec<&Delta> =
			plain.iter().filter(|delta| self.engine.store.is_persistent(delta.key())).collect();
		if !merged.is_empty() {
			let merged = merged.iter().filter(|delta| self.engine.store.is_persistent(delta.key())).count();
			let mut head = Vec::new();
			CommitRecord::encode_head(&persistent, merged, &mut head);
			check_record_size(&self.oracle.wal, &head)?;
			return Ok(Prepared {
				snapshot_keys,
				buf: Some(PreparedRecord::Open(head)),
				merges: self.merges.clone(),
				install: None,
				before_visible: None,
			});
		}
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
		Ok(Prepared {
			snapshot_keys,
			buf: Some(PreparedRecord::Closed(buf)),
			merges: BTreeMap::new(),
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
		if !self.merges.is_empty() {
			return self.build_merged_deltas();
		}
		let deltas = self.delta_log.iter().map(|pending| pending.delta.clone());
		if self.delta_log.len() == self.pending_writes.len() {
			return CowVec::new(deltas.collect());
		}
		CowVec::new(optimize_deltas(deltas, &self.committed_pres))
	}

	fn build_merged_deltas(&self) -> CowVec<Delta> {
		let plain = self
			.delta_log
			.iter()
			.filter(|pending| !self.merges.contains_key(pending.key()))
			.map(|pending| pending.delta.clone());
		let mut deltas = optimize_deltas(plain, &self.committed_pres);
		deltas.extend(self.merges.keys().map(|key| {
			self.pending_writes.get(key).expect("a merged key keeps its pending row").delta.clone()
		}));
		CowVec::new(deltas)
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

	#[inline]
	fn clear_pending_state(&mut self) {
		let _ = mem::take(&mut self.pending_writes);
		let _ = mem::take(&mut self.delta_log);
		let _ = mem::take(&mut self.removed_after_set);
		let _ = mem::take(&mut self.committed_pres);
		let _ = mem::take(&mut self.merges);
	}
}

impl MultiWriteTransactionImpl {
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
		self.oracle.wal.relieve().unwrap_or_else(|err| {
			panic!("commit {} failed to write the queued commit log: {err}", commit_version.0)
		});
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

impl MultiWriteTransactionImpl {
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
