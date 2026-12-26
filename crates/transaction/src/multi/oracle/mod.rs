// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashSet, VecDeque},
	hash::{BuildHasherDefault, Hasher},
	ops::Deref,
	sync::Arc,
};

use cleanup::cleanup_old_windows;
use commit_queue::CommitQueue;
#[cfg(not(reifydb_single_threaded))]
use commit_queue::spawn_sequencer;
use reifydb_core::wal::encoded::EncodedCommit;
#[cfg(reifydb_assertions)]
use reifydb_model::delta::SetPre;
use reifydb_model::{
	common::{CommitVersion, SourceVersion},
	delta::Delta,
	interface::catalog::config::{ConfigKey, GetConfig},
	key::any::TaggedKey,
};
#[cfg(not(reifydb_single_threaded))]
use reifydb_runtime::sync::thread::JoinHandle;
use reifydb_runtime::{
	actor::system::ActorSpawner,
	context::{
		clock::{Clock, Instant},
		rng::Rng,
	},
	sync::rwlock::RwLock,
	version_epoch::VersionEpoch,
};
use reifydb_store_commit::TierBatch;
use reifydb_store_multi::MultiStore;
use reifydb_value::{error::ValueError, reifydb_assertions, util::cowvec::CowVec, value::datetime::DateTime};
use reifydb_wal::{lsn::Lsn, sync::WalMode};
use tracing::{Span, field, instrument};

use crate::{
	multi::{
		conflict::ConflictManager,
		done_until::done_until::DoneUntil,
		lease::VersionLeases,
		transaction::{version::VersionProvider, write::commit::CommitRebase},
	},
	wal::CommitWal,
};

pub(crate) mod service;
pub(crate) mod state;

pub mod cleanup;
mod commit_queue;

const WINDOW_KEY_CAPACITY: usize = 500;
const WINDOW_KEY_CAPACITY_MAX: usize = 1 << 22;
const _: fn() = || {
	fn sendable<T: Send>() {}
	sendable::<CommittedWindow>();
};

#[derive(Clone, Copy)]
pub(crate) struct SpanTiming {
	recording: bool,
}

impl SpanTiming {
	#[inline]
	fn current() -> Self {
		Self {
			recording: !Span::current().is_disabled(),
		}
	}

	#[inline]
	fn mark(&self, clock: &Clock) -> Option<Instant> {
		self.recording.then(|| clock.instant())
	}

	#[inline]
	fn record_micros(&self, start: Option<Instant>, field: &'static str) {
		if let Some(start) = start {
			Span::current().record(field, start.elapsed().as_micros() as u64);
		}
	}
}

pub(crate) type OracleLock = RwLock<OracleState>;

pub(crate) struct ModifiedKeyIndex {
	hashes: HashSet<u64, BuildHasherDefault<PrehashedHasher>>,
}

#[derive(Default)]
pub(crate) struct PrehashedHasher(u64);

impl Hasher for PrehashedHasher {
	fn finish(&self) -> u64 {
		self.0
	}

	fn write(&mut self, _bytes: &[u8]) {
		unreachable!("prehashed sets only take u64 hashes")
	}

	fn write_u64(&mut self, hash: u64) {
		self.0 = hash;
	}
}

pub(crate) struct CommittedWindow {
	transactions: Vec<CommittedTxn>,
	modified_keys: ModifiedKeyIndex,
	version_max: CommitVersion,
}

pub(crate) struct OracleState {
	pub time_windows: BTreeMap<CommitVersion, CommittedWindow>,

	pub evicted_up_through: CommitVersion,

	commits_stopped: bool,

	pub last_unchecked: CommitVersion,

	pub lsns: VecDeque<(CommitVersion, Lsn)>,
}

pub(crate) type BeforeVisible = Box<dyn FnOnce(CommitVersion) + Send + Sync>;

pub(crate) struct Prepared {
	pub(crate) snapshot_keys: Vec<TaggedKey>,
	pub(crate) buf: Option<EncodedCommit>,
	pub(crate) install: Option<TierBatch>,
	pub(crate) before_visible: Option<BeforeVisible>,
}

#[derive(Debug)]
pub(crate) struct CommittedTxn {
	version: CommitVersion,
	conflict_manager: Option<ConflictManager>,
}

pub(crate) enum CreateCommitResult {
	Success {
		version: CommitVersion,
		lsn: Lsn,
		at: DateTime,
	},
	Conflict(ConflictManager),
	TooOld,
}

pub(crate) struct CommitShared<L>
where
	L: VersionProvider,
{
	pub(crate) versions: L,
	pub(crate) inner: OracleLock,
	pub(crate) query: DoneUntil,
	pub(crate) command: DoneUntil,
	store: MultiStore,
	clock: Clock,
	version_epoch: VersionEpoch,
	rng: Rng,
	config: Arc<dyn GetConfig>,
	queue: CommitQueue,
	pub(crate) wal: CommitWal,
}

pub(crate) struct Oracle<L>
where
	L: VersionProvider,
{
	shared: Arc<CommitShared<L>>,
	#[cfg(not(reifydb_single_threaded))]
	sequencer_join: Option<JoinHandle<()>>,
	pub(crate) leases: Arc<VersionLeases>,
	shutdown_signal: Arc<RwLock<bool>>,
	spawner: ActorSpawner,
	rng: Rng,
}

impl<L> Deref for Oracle<L>
where
	L: VersionProvider,
{
	type Target = CommitShared<L>;

	fn deref(&self) -> &CommitShared<L> {
		&self.shared
	}
}

impl<L> Oracle<L>
where
	L: VersionProvider,
{
	#[allow(clippy::too_many_arguments)]
	pub fn new(
		versions: L,
		spawner: ActorSpawner,
		store: MultiStore,
		clock: Clock,
		version_epoch: VersionEpoch,
		rng: Rng,
		config: Arc<dyn GetConfig>,
		wal: CommitWal,
		lsns: VecDeque<(CommitVersion, Lsn)>,
	) -> Self
	where
		L: 'static,
	{
		let shared = Arc::new(CommitShared {
			versions,
			inner: OracleLock::new(OracleState {
				time_windows: BTreeMap::new(),
				evicted_up_through: CommitVersion(0),
				commits_stopped: false,
				last_unchecked: CommitVersion(0),
				lsns,
			}),
			query: DoneUntil::with_advancer("txn-mark-query".into(), &spawner),
			command: DoneUntil::with_advancer("txn-mark-cmd".into(), &spawner),
			store,
			clock,
			version_epoch,
			rng: rng.clone(),
			config,
			queue: CommitQueue::new(),
			wal,
		});

		Self {
			#[cfg(not(reifydb_single_threaded))]
			sequencer_join: spawner.has_threads().then(|| spawn_sequencer(&shared)),
			shared,
			leases: VersionLeases::new(),
			shutdown_signal: Arc::new(RwLock::new(false)),
			spawner,
			rng,
		}
	}

	pub fn config(&self) -> Arc<dyn GetConfig> {
		self.config.clone()
	}

	pub(crate) fn shared(&self) -> &Arc<CommitShared<L>> {
		&self.shared
	}

	pub fn spawner(&self) -> ActorSpawner {
		self.spawner.clone()
	}

	pub fn clock(&self) -> &Clock {
		&self.clock
	}

	pub fn rng(&self) -> &Rng {
		&self.rng
	}

	pub fn window_count(&self) -> usize {
		self.inner.read().time_windows.len()
	}

	#[instrument(name = "transaction::oracle::new_commit", level = "debug", skip(self, conflicts, deltas, prepared), fields(
		%version,
		read_keys = field::Empty,
		write_keys = field::Empty,
		windows_checked = field::Empty,
		txns_checked = field::Empty,
		conflict_check_us = field::Empty,
		clock_next_us = field::Empty,
		add_txn_us = field::Empty,
		cleanup_us = field::Empty,
		has_conflict = field::Empty
	))]
	pub(crate) fn new_commit(
		&self,
		version: CommitVersion,
		conflicts: ConflictManager,
		deltas: CowVec<Delta>,
		prepared: Option<Prepared>,
	) -> Result<(CreateCommitResult, CowVec<Delta>), ValueError> {
		let window_size = self.shared.config.get_config_uint64(ConfigKey::OracleWindowSize);
		let lsn_step = self.shared.config.get_config_uint64(ConfigKey::OracleLsnStep);
		self.shared.commit(version, conflicts, deltas, None, prepared, window_size, lsn_step)
	}

	#[instrument(name = "transaction::oracle::new_commit_rebased", level = "debug", skip(self, conflicts, deltas, rebase, prepared), fields(
		%version,
		read_keys = field::Empty,
		write_keys = field::Empty,
		windows_checked = field::Empty,
		txns_checked = field::Empty,
		conflict_check_us = field::Empty,
		clock_next_us = field::Empty,
		add_txn_us = field::Empty,
		cleanup_us = field::Empty,
		has_conflict = field::Empty
	))]
	pub(crate) fn new_commit_rebased(
		&self,
		version: CommitVersion,
		conflicts: ConflictManager,
		deltas: CowVec<Delta>,
		rebase: Box<CommitRebase>,
		prepared: Option<Prepared>,
	) -> Result<(CreateCommitResult, CowVec<Delta>), ValueError> {
		let window_size = self.shared.config.get_config_uint64(ConfigKey::OracleWindowSize);
		let lsn_step = self.shared.config.get_config_uint64(ConfigKey::OracleLsnStep);
		self.shared.commit(version, conflicts, deltas, Some(rebase), prepared, window_size, lsn_step)
	}
	pub(crate) fn bootstrapping_completed(&self) {
		let mut inner = self.inner.write();
		inner.time_windows.clear();
		inner.last_unchecked = self.versions.current().expect("the current version is readable");
	}

	pub(crate) fn version(&self) -> Result<CommitVersion, ValueError> {
		self.versions.current()
	}

	pub(crate) fn stop_commits(&self) -> Result<CommitVersion, ValueError> {
		let mut state = self.inner.write();
		state.commits_stopped = true;
		self.versions.current()
	}

	pub fn stop(&mut self) {
		{
			let mut shutdown = self.shutdown_signal.write();
			*shutdown = true;
		}
		#[cfg(not(reifydb_single_threaded))]
		if let Some(handle) = self.sequencer_join.take() {
			self.shared.queue.stop_sequencer();
			let _ = handle.join();
		}
		self.query.drain();
		self.command.drain();
		{
			let mut inner = self.inner.write();
			inner.time_windows.clear();
			inner.last_unchecked = self.versions.current().expect("the current version is readable");
		}
	}

	pub(crate) fn done_query(&self, version: CommitVersion) {
		self.query.mark_finished(version);
	}

	pub(crate) fn done_commit(&self, version: CommitVersion) {
		self.command.mark_finished(version);
	}

	pub(crate) fn advance_unchecked(
		&self,
		mut deltas: CowVec<Delta>,
		rebase: Option<Box<CommitRebase>>,
		conflicts: ConflictManager,
	) -> Result<(CreateCommitResult, CowVec<Delta>), ValueError> {
		let window_size = self.config.get_config_uint64(ConfigKey::OracleWindowSize);
		let lsn_step = self.config.get_config_uint64(ConfigKey::OracleLsnStep);
		let mut inner = self.inner.write();
		if let Some(rebase) = rebase {
			rebase.run(&mut deltas, self.versions.current()?)?;
		}
		let (version, lsn, at) =
			self.allocate_commit_version(&inner, SpanTiming::current(), &mut deltas, None, None, false)?;
		inner.note_lsn(version, lsn, lsn_step);
		inner.last_unchecked = version;
		let mut evicted = Vec::new();
		if !conflicts.get_member_writes().is_empty() {
			inner.add_committed_transaction(version, conflicts, window_size);
			if inner.time_windows.len() > 1 {
				let state = &mut *inner;
				cleanup_old_windows(
					&mut state.time_windows,
					&mut state.evicted_up_through,
					self.query.done_until(),
					&mut evicted,
				);
			}
		}
		drop(inner);
		drop(evicted);

		Ok((
			CreateCommitResult::Success {
				version,
				lsn,
				at,
			},
			deltas,
		))
	}

	pub(crate) fn commit_deferred_flow(
		&self,
		mut deltas: CowVec<Delta>,
		encoded: Option<EncodedCommit>,
		source: Option<SourceVersion>,
	) -> Result<(CommitVersion, Lsn, DateTime, CowVec<Delta>), ValueError> {
		reifydb_assertions! {
			assert!(
				!deltas.iter().any(|delta| matches!(delta, Delta::Set { pre: SetPre::Unknown, .. })),
				"commit_deferred_flow got a set with an unresolved pre: its old value would be read under the commit lock while every user commit waits"
			);
		}
		assert!(
			encoded.is_some() || self.wal.mode() == WalMode::Off,
			"commit_deferred_flow got no encoded record while the WAL is on: its operator state would never reach the commit log"
		);
		let lsn_step = self.config.get_config_uint64(ConfigKey::OracleLsnStep);
		let install = Some(self.store.prepare_commit(&deltas));
		let mut inner = self.inner.write();
		let (version, lsn, at) = self.allocate_commit_version(
			&inner,
			SpanTiming::current(),
			&mut deltas,
			Some(Prepared {
				snapshot_keys: Vec::new(),
				buf: encoded,
				install,
				before_visible: None,
			}),
			source,
			true,
		)?;
		inner.note_lsn(version, lsn, lsn_step);
		drop(inner);
		Ok((version, lsn, at, deltas))
	}
}

pub(crate) fn note_lsn(lsns: &mut VecDeque<(CommitVersion, Lsn)>, version: CommitVersion, lsn: Lsn, step: u64) {
	if lsns.back().is_none_or(|(last, _)| last.0 / step < version.0 / step) {
		lsns.push_back((version, lsn));
	}
}

impl<L> Drop for Oracle<L>
where
	L: VersionProvider,
{
	fn drop(&mut self) {
		self.stop();
	}
}

#[cfg(test)]
mod tests;
