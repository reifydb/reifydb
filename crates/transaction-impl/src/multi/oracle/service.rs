// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, HashMap};

use reifydb_core::{
	interface::{
		operator::OperatorSection,
		store::{MultiVersionCommit, MultiVersionGetPrevious},
	},
	wal::{CommitRecord, lsn::Lsn, sync::WalMode},
};
use reifydb_model::{
	common::{CommitVersion, SourceVersion},
	delta::{Delta, SetPre},
	key::any::TaggedKey,
	util::bloom::hash_item,
};
use reifydb_runtime::context::{RuntimeContext, spawner::Spawner, transaction::TransactionContext};
use reifydb_transaction_api::{error::TransactionError, multi::transaction::write::merge::Merged};
use reifydb_value::{
	epoch::EpochSeconds, error::ValueError, reifydb_assertions, util::cowvec::CowVec, value::datetime::DateTime,
};
use smallvec::SmallVec;
use tracing::Span;

use crate::{
	multi::{
		conflict::ConflictManager,
		oracle::{
			CommitShared, CommittedWindow, CreateCommitResult, MergeOutcome, OracleState, Prepared,
			PreparedRecord, SpanTiming, cleanup::cleanup_old_windows,
		},
		transaction::{version::CommitProgressProvider, write::merge::PendingMerge},
	},
	wal::check_record_size,
};

impl<L> CommitShared<L>
where
	L: CommitProgressProvider,
{
	pub(crate) fn service(
		&self,
		state: &mut OracleState,
		version: CommitVersion,
		conflicts: ConflictManager,
		deltas: &mut CowVec<Delta>,
		prepared: Option<Prepared>,
		window_size: u64,
		lsn_step: u64,
		timing: SpanTiming,
		evicted: &mut Vec<CommittedWindow>,
	) -> Result<CreateCommitResult, ValueError> {
		if version < state.evicted_up_through {
			return Ok(CreateCommitResult::TooOld);
		}

		if self.detect_conflicts(state, version, &conflicts, timing) {
			return Ok(CreateCommitResult::Conflict(conflicts));
		}

		if let Some(prepared) = &prepared
			&& let MergeOutcome::Conflict = self.apply_merges(deltas, &prepared.merges)?
		{
			return Ok(CreateCommitResult::Conflict(conflicts));
		}

		let fresh = state.last_unchecked <= version;
		let (commit_version, lsn, at) =
			self.allocate_commit_version(state, timing, deltas, prepared, None, fresh)?;
		state.note_lsn(commit_version, lsn, lsn_step);

		let add_start = timing.mark(&self.clock);
		state.add_committed_transaction(commit_version, conflicts, window_size);
		timing.record_micros(add_start, "add_txn_us");

		if state.time_windows.len() > 1 {
			let cleanup_start = timing.mark(&self.clock);
			let safe_evict_below = self.query.done_until();
			cleanup_old_windows(
				&mut state.time_windows,
				&mut state.evicted_up_through,
				safe_evict_below,
				evicted,
			);
			timing.record_micros(cleanup_start, "cleanup_us");
		}

		Ok(CreateCommitResult::Success {
			version: commit_version,
			lsn,
			at,
		})
	}

	fn detect_conflicts(
		&self,
		state: &OracleState,
		version: CommitVersion,
		conflicts: &ConflictManager,
		timing: SpanTiming,
	) -> bool {
		let read_keys = conflicts.get_read_keys();
		let write_keys = conflicts.get_write_keys();
		let merge_keys = conflicts.get_merge_keys();
		if timing.recording {
			Span::current().record("read_keys", read_keys.len());
			Span::current().record("write_keys", write_keys.len());
		}
		let member_reads = conflicts.get_member_reads();
		let has_keys = !read_keys.is_empty()
			|| !write_keys.is_empty()
			|| !merge_keys.is_empty()
			|| !member_reads.is_empty();
		let has_ranges = conflicts.has_range_operations();
		if !has_keys && !has_ranges {
			return false;
		}

		let mut key_hashes: SmallVec<[u64; 8]> = SmallVec::new();
		let mut merge_hashes: SmallVec<[u64; 8]> = SmallVec::new();
		if !has_ranges {
			for key in read_keys.iter().chain(write_keys) {
				key_hashes.push(hash_item(key));
			}
			for key in merge_keys {
				merge_hashes.push(hash_item(key));
			}
			for member in member_reads {
				key_hashes.push(hash_item(member));
			}
		}

		let conflict_start = timing.mark(&self.clock);
		let mut windows_checked = 0u64;
		let mut txns_checked = 0u64;
		for window in state.time_windows.values() {
			if window.version_max <= version {
				continue;
			}
			if !has_ranges
				&& !key_hashes.iter().any(|hash| window.might_have_key_hash(*hash))
				&& !merge_hashes.iter().any(|hash| window.might_have_written_hash(*hash))
			{
				continue;
			}
			windows_checked += 1;

			for committed_txn in &window.transactions {
				txns_checked += 1;
				if committed_txn.version <= version {
					continue;
				}

				if let Some(old_conflicts) = &committed_txn.conflict_manager
					&& conflicts.has_conflict(old_conflicts)
				{
					timing.record_micros(conflict_start, "conflict_check_us");
					if timing.recording {
						Span::current().record("windows_checked", windows_checked);
						Span::current().record("txns_checked", txns_checked);
						Span::current().record("has_conflict", true);
					}
					return true;
				}
			}
		}
		timing.record_micros(conflict_start, "conflict_check_us");
		if timing.recording {
			Span::current().record("windows_checked", windows_checked);
			Span::current().record("txns_checked", txns_checked);
		}
		false
	}

	pub(crate) fn apply_merges(
		&self,
		deltas: &mut CowVec<Delta>,
		merges: &BTreeMap<TaggedKey, PendingMerge>,
	) -> Result<MergeOutcome, ValueError> {
		if merges.is_empty() {
			return Ok(MergeOutcome::Applied);
		}
		let first = deltas.len() - merges.len();
		let keys: Vec<TaggedKey> = merges.keys().cloned().collect();
		let next = CommitVersion(self.versions.current()?.0 + 1);
		let newest = self.store.get_previous(&self.system_context(), &keys, next)?;
		for (slot, ((key, merge), newest)) in merges.iter().zip(newest).enumerate() {
			let newest = newest.map(|row| row.bytes);
			if newest == merge.base {
				continue;
			}
			let delta = match merge.apply(newest.as_ref())? {
				Merged::Set(bytes) => Delta::Set {
					key: key.clone(),
					bytes,
					pre: newest.map_or(SetPre::Absent, SetPre::Present),
				},
				Merged::Remove => match newest {
					Some(pre) => Delta::remove_announced(key.clone(), pre),
					None => Delta::remove_silent(key.clone()),
				},
				Merged::Conflict => return Ok(MergeOutcome::Conflict),
			};
			deltas.make_mut()[first + slot] = delta;
		}
		Ok(MergeOutcome::Applied)
	}

	#[inline]
	pub(crate) fn allocate_commit_version(
		&self,
		state: &OracleState,
		timing: SpanTiming,
		deltas: &mut CowVec<Delta>,
		prepared: Option<Prepared>,
		source: Option<SourceVersion>,
		fresh: bool,
	) -> Result<(CommitVersion, Lsn, DateTime), ValueError> {
		if state.commits_stopped {
			return Err(TransactionError::ShuttingDown.into());
		}
		let clock_start = timing.mark(&self.clock);
		let commit_version = self.versions.reserve()?;
		let source = source.unwrap_or(SourceVersion::from(commit_version));
		let merged = prepared.as_ref().map_or(0, |prepared| prepared.merges.len());
		let (buf, install, before_visible) = match prepared {
			Some(prepared) if fresh => (prepared.buf, prepared.install, prepared.before_visible),
			Some(prepared) => {
				self.resolve_keys(deltas, &prepared.snapshot_keys, commit_version)?;
				(None, prepared.install, prepared.before_visible)
			}
			None => (None, None, None),
		};
		let encoded = match buf {
			Some(PreparedRecord::Open(mut buf)) => {
				let mut tail = Vec::new();
				CommitRecord::encode_tail(
					&self.persistent(&deltas[deltas.len() - merged..]),
					&mut tail,
				);
				buf.extend_from_slice(&tail);
				check_record_size(&self.wal, &buf)?;
				CommitRecord::stamp(&mut buf, commit_version, source);
				buf
			}
			Some(PreparedRecord::Closed(mut buf)) => {
				CommitRecord::stamp(&mut buf, commit_version, source);
				buf
			}
			None if self.wal.mode() == WalMode::Off => {
				self.resolve_unknown_pres(deltas, commit_version)?;
				Vec::new()
			}
			None => {
				self.resolve_unknown_pres(deltas, commit_version)?;
				let persistent = self.persistent(deltas);
				let mut encoded = Vec::new();
				CommitRecord::encode_refs(
					commit_version,
					source,
					&persistent,
					&OperatorSection::default(),
					&[],
					&mut encoded,
				);
				check_record_size(&self.wal, &encoded)?;
				encoded
			}
		};
		self.query.register_in_flight(commit_version);
		self.command.register_in_flight(commit_version);
		reifydb_assertions! {
			assert!(
				self.command.done_until() < commit_version,
				"the done-until mark already passed version {} before it was registered; a \
				 snapshot opened at or above it would tear, and commit log consumers checkpointed \
				 past it would permanently skip its changes",
				commit_version.0
			);
		}
		let at = self.clock.now();
		let lsn = self.wal.append_encoded(at, CommitRecord::KIND, encoded).unwrap_or_else(|err| {
			panic!("commit {} failed to append to the commit log: {err}", commit_version.0)
		});
		let installed = match install {
			Some(install) => self.store.commit_prepared(install, commit_version),
			None => MultiVersionCommit::commit(&self.store, deltas.clone(), commit_version),
		};
		if let Err(err) = installed {
			panic!(
				"commit {} is in the commit log but failed to install in the store: {err}",
				commit_version.0
			);
		}
		if let Some(before_visible) = before_visible {
			before_visible(commit_version);
		}
		self.versions.track(commit_version, lsn);
		self.versions.publish(commit_version);
		timing.record_micros(clock_start, "clock_next_us");

		self.version_epoch.record(
			EpochSeconds::new(
				u64::try_from(at.to_secs()).expect("system clock is never before the Unix epoch"),
			),
			commit_version.0,
		);

		Ok((commit_version, lsn, at))
	}

	fn persistent<'d>(&self, deltas: &'d [Delta]) -> Vec<&'d Delta> {
		deltas.iter().filter(|delta| self.store.is_persistent(delta.key())).collect()
	}

	pub(crate) fn system_context(&self) -> TransactionContext {
		TransactionContext::system(
			RuntimeContext::builder(Spawner::inline())
				.clock(self.clock.clone())
				.rng(self.rng.clone())
				.version_epoch(self.version_epoch.clone())
				.build(),
		)
	}

	fn resolve_keys(
		&self,
		deltas: &mut CowVec<Delta>,
		keys: &[TaggedKey],
		version: CommitVersion,
	) -> Result<(), ValueError> {
		if keys.is_empty() {
			return Ok(());
		}
		let mut previous: HashMap<&TaggedKey, SetPre> = keys
			.iter()
			.zip(self.store.get_previous(&self.system_context(), keys, version)?)
			.map(|(key, row)| {
				let pre = match row {
					Some(row) => SetPre::Present(row.bytes),
					None => SetPre::Absent,
				};
				(key, pre)
			})
			.collect();
		for delta in deltas.make_mut() {
			if let Delta::Set {
				key,
				pre,
				..
			} = delta && let Some(found) = previous.remove(key)
			{
				*pre = found;
			}
		}
		Ok(())
	}

	fn resolve_unknown_pres(&self, deltas: &mut CowVec<Delta>, version: CommitVersion) -> Result<(), ValueError> {
		let unknown: Vec<TaggedKey> = deltas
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
		if unknown.is_empty() {
			return Ok(());
		}
		let mut previous = self.store.get_previous(&self.system_context(), &unknown, version)?.into_iter();
		for delta in deltas.make_mut() {
			if let Delta::Set {
				pre,
				..
			} = delta && matches!(pre, SetPre::Unknown)
			{
				*pre = match previous.next().expect("one previous entry per unknown pre") {
					Some(row) => SetPre::Present(row.bytes),
					None => SetPre::Absent,
				};
			}
		}
		Ok(())
	}
}
