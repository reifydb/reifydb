// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(not(reifydb_single_threaded))]
use std::thread::JoinHandle;
use std::{
	collections::{BTreeMap, HashMap, HashSet, VecDeque},
	ops::Deref,
	sync::Arc,
};

use cleanup::cleanup_old_windows;
use commit_queue::CommitQueue;
#[cfg(not(reifydb_single_threaded))]
use commit_queue::spawn_sequencer;
use reifydb_core::{
	common::{CommitVersion, SourceVersion},
	delta::{Delta, SetPre},
	interface::{
		catalog::config::{ConfigKey, GetConfig},
		operator::OperatorSection,
		store::{MultiVersionCommit, MultiVersionGetPrevious},
	},
	key::any::TaggedKey,
	util::bloom::hash_item,
	wal::CommitRecord,
};
use reifydb_runtime::{
	actor::system::ActorSpawner,
	context::{
		RuntimeContext,
		clock::{Clock, Instant},
		rng::Rng,
		spawner::Spawner,
		transaction::TransactionContext,
	},
	sync::rwlock::RwLock,
	version_epoch::{EpochSeconds, VersionEpoch},
};
use reifydb_store_multi::MultiStore;
use reifydb_value::{error::ValueError, reifydb_assertions, util::cowvec::CowVec, value::datetime::DateTime};
use reifydb_wal::{lsn::Lsn, sync::WalMode};
use smallvec::SmallVec;
use tracing::{Span, field, instrument};

use crate::{
	error::TransactionError,
	multi::{
		conflict::{ConflictManager, PartitionMember},
		done_until::done_until::DoneUntil,
		lease::VersionLeases,
		transaction::version::VersionProvider,
	},
	wal::{CommitWal, check_record_size},
};

pub mod cleanup;
mod commit_queue;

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

const WINDOW_KEY_CAPACITY: usize = 500;

const WINDOW_KEY_CAPACITY_MAX: usize = 1 << 22;

pub(crate) struct ModifiedKeyIndex {
	hashes: HashSet<u64>,
}

impl ModifiedKeyIndex {
	fn with_capacity(capacity: usize) -> Self {
		Self {
			hashes: HashSet::with_capacity(capacity.clamp(WINDOW_KEY_CAPACITY, WINDOW_KEY_CAPACITY_MAX)),
		}
	}

	fn len(&self) -> usize {
		self.hashes.len()
	}

	#[inline]
	fn insert(&mut self, key: &TaggedKey) {
		self.hashes.insert(hash_item(key));
	}

	fn insert_member(&mut self, member: &PartitionMember) {
		self.hashes.insert(hash_item(member));
	}

	#[inline]
	fn might_contain_hash(&self, hash: u64) -> bool {
		self.hashes.contains(&hash)
	}

	#[cfg(test)]
	pub(crate) fn contains(&self, key: &TaggedKey) -> bool {
		self.hashes.contains(&hash_item(key))
	}

	#[cfg(test)]
	pub(crate) fn capacity(&self) -> usize {
		self.hashes.capacity()
	}
}

const _: fn() = || {
	fn sendable<T: Send>() {}
	sendable::<CommittedWindow>();
};

pub(crate) struct CommittedWindow {
	transactions: Vec<CommittedTxn>,
	modified_keys: ModifiedKeyIndex,
	max_version: CommitVersion,
}

impl CommittedWindow {
	fn new(min_version: CommitVersion, key_capacity: usize) -> Self {
		Self {
			transactions: Vec::with_capacity(200),
			modified_keys: ModifiedKeyIndex::with_capacity(key_capacity),
			max_version: min_version,
		}
	}

	fn add_transaction(&mut self, txn: CommittedTxn) {
		self.max_version = self.max_version.max(txn.version);

		if let Some(ref conflicts) = txn.conflict_manager {
			for key in conflicts.get_write_keys() {
				self.modified_keys.insert(key);
			}
			for member in conflicts.get_member_writes() {
				self.modified_keys.insert_member(member);
			}
		}

		self.transactions.push(txn);
	}

	fn might_have_key_hash(&self, hash: u64) -> bool {
		self.modified_keys.might_contain_hash(hash)
	}

	pub(super) fn max_version(&self) -> CommitVersion {
		self.max_version
	}
}

pub(crate) struct OracleState {
	pub time_windows: BTreeMap<CommitVersion, CommittedWindow>,

	pub evicted_up_through: CommitVersion,

	commits_stopped: bool,

	pub last_unchecked: CommitVersion,

	pub lsns: VecDeque<(CommitVersion, Lsn)>,
}

pub(crate) struct Prepared {
	pub(crate) snapshot_keys: Vec<TaggedKey>,
	pub(crate) buf: Option<Vec<u8>>,
}

#[derive(Debug)]
pub(crate) struct CommittedTxn {
	version: CommitVersion,
	conflict_manager: Option<ConflictManager>,
}

pub(crate) type CommitRebase = Box<dyn FnOnce(&mut CowVec<Delta>, CommitVersion) -> Result<(), ValueError> + Send>;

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
			sequencer_join: Some(spawn_sequencer(&shared)),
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
		let window_size = self.shared.config.get_config_uint8(ConfigKey::OracleWindowSize);
		let lsn_step = self.shared.config.get_config_uint8(ConfigKey::OracleLsnStep);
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
		rebase: CommitRebase,
		prepared: Option<Prepared>,
	) -> Result<(CreateCommitResult, CowVec<Delta>), ValueError> {
		let window_size = self.shared.config.get_config_uint8(ConfigKey::OracleWindowSize);
		let lsn_step = self.shared.config.get_config_uint8(ConfigKey::OracleLsnStep);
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
		rebase: Option<CommitRebase>,
	) -> Result<(CreateCommitResult, CowVec<Delta>), ValueError> {
		let lsn_step = self.config.get_config_uint8(ConfigKey::OracleLsnStep);
		let mut inner = self.inner.write();
		if let Some(rebase) = rebase {
			rebase(&mut deltas, self.versions.current()?)?;
		}
		let (version, lsn, at) =
			self.allocate_commit_version(&inner, SpanTiming::current(), &mut deltas, None, None, false)?;
		inner.note_lsn(version, lsn, lsn_step);
		inner.last_unchecked = version;
		drop(inner);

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
		encoded: Option<Vec<u8>>,
		source: Option<SourceVersion>,
	) -> Result<(CommitVersion, Lsn, DateTime, CowVec<Delta>), ValueError> {
		reifydb_assertions! {
			assert!(
				!deltas.iter().any(|delta| matches!(delta, Delta::Set { pre: SetPre::Unknown, .. })),
				"commit_deferred_flow got a set with an unresolved pre: its old value would be read under the commit lock while every user commit waits"
			);
			assert!(
				encoded.is_some() || self.wal.mode() == WalMode::Off,
				"commit_deferred_flow got no encoded record while the WAL is on: the record would be encoded under the commit lock while every user commit waits"
			);
		}
		let lsn_step = self.config.get_config_uint8(ConfigKey::OracleLsnStep);
		let mut inner = self.inner.write();
		let (version, lsn, at) = self.allocate_commit_version(
			&inner,
			SpanTiming::current(),
			&mut deltas,
			Some(Prepared {
				snapshot_keys: Vec::new(),
				buf: encoded,
			}),
			source,
			true,
		)?;
		inner.note_lsn(version, lsn, lsn_step);
		drop(inner);
		Ok((version, lsn, at, deltas))
	}
}

impl<L> CommitShared<L>
where
	L: VersionProvider,
{
	fn service(
		&self,
		state: &mut OracleState,
		version: CommitVersion,
		conflicts: ConflictManager,
		deltas: &mut CowVec<Delta>,
		rebase: Option<CommitRebase>,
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

		if let Some(rebase) = rebase {
			rebase(deltas, self.versions.current()?)?;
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
		if timing.recording {
			Span::current().record("read_keys", read_keys.len());
			Span::current().record("write_keys", write_keys.len());
		}
		let member_reads = conflicts.get_member_reads();
		let has_keys = !read_keys.is_empty() || !write_keys.is_empty() || !member_reads.is_empty();
		let has_ranges = conflicts.has_range_operations();
		if !has_keys && !has_ranges {
			return false;
		}

		let mut key_hashes: SmallVec<[u64; 8]> = SmallVec::new();
		if !has_ranges {
			for key in read_keys.iter().chain(write_keys.iter()) {
				key_hashes.push(hash_item(key));
			}
			for member in member_reads {
				key_hashes.push(hash_item(member));
			}
		}

		let conflict_start = timing.mark(&self.clock);
		let mut windows_checked = 0u64;
		let mut txns_checked = 0u64;
		for window in state.time_windows.values() {
			if window.max_version <= version {
				continue;
			}
			if !has_ranges && !key_hashes.iter().any(|hash| window.might_have_key_hash(*hash)) {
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

	#[inline]
	fn allocate_commit_version(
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
		let buf = match prepared {
			Some(prepared) if fresh => prepared.buf,
			Some(prepared) => {
				self.resolve_keys(deltas, &prepared.snapshot_keys, commit_version)?;
				None
			}
			None => None,
		};
		let encoded = match buf {
			Some(mut buf) => {
				CommitRecord::stamp(&mut buf, commit_version, source);
				buf
			}
			None if self.wal.mode() == WalMode::Off => {
				self.resolve_unknown_pres(deltas, commit_version)?;
				Vec::new()
			}
			None => {
				self.resolve_unknown_pres(deltas, commit_version)?;
				let persistent: Vec<&Delta> =
					deltas.iter().filter(|delta| self.store.is_persistent(delta.key())).collect();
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
		if let Err(err) = MultiVersionCommit::commit(&self.store, deltas.clone(), commit_version) {
			panic!(
				"commit {} is in the commit log but failed to install in the store: {err}",
				commit_version.0
			);
		}
		self.versions.publish(commit_version);
		timing.record_micros(clock_start, "clock_next_us");

		self.version_epoch.record(
			EpochSeconds::new(
				u64::try_from(self.clock.now().to_secs())
					.expect("system clock is never before the Unix epoch"),
			),
			commit_version.0,
		);

		Ok((commit_version, lsn, at))
	}

	fn system_context(&self) -> TransactionContext {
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

pub(crate) fn note_lsn(lsns: &mut VecDeque<(CommitVersion, Lsn)>, version: CommitVersion, lsn: Lsn, step: u64) {
	if lsns.back().is_none_or(|(last, _)| last.0 / step < version.0 / step) {
		lsns.push_back((version, lsn));
	}
}

impl OracleState {
	fn note_lsn(&mut self, version: CommitVersion, lsn: Lsn, step: u64) {
		note_lsn(&mut self.lsns, version, lsn, step);
	}

	pub(crate) fn lsn_through(&mut self, version: CommitVersion) -> Option<Lsn> {
		let found = self.lsns.partition_point(|(noted, _)| *noted <= version);
		if found == 0 {
			return None;
		}
		self.lsns.drain(..found - 1);
		self.lsns.front().map(|(_, lsn)| *lsn)
	}

	fn add_committed_transaction(&mut self, version: CommitVersion, conflicts: ConflictManager, window_size: u64) {
		let window_start = CommitVersion((version.0 / window_size) * window_size);

		let key_capacity =
			self.time_windows.last_key_value().map_or(0, |(_, window)| window.modified_keys.len());
		let window = self
			.time_windows
			.entry(window_start)
			.or_insert_with(|| CommittedWindow::new(window_start, key_capacity));

		let txn = CommittedTxn {
			version,
			conflict_manager: Some(conflicts),
		};

		window.add_transaction(txn);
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
