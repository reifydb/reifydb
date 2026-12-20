// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	env,
	fs::{remove_dir_all, remove_file},
	ops::{Deref, DerefMut},
	path::{Path, PathBuf},
	process,
	sync::Arc,
};

use reifydb_core::{
	commit::queue::{CommitPull, CommitQueue, CommitQueuePosition},
	common::CommitVersion,
	interface::{
		catalog::{config::ConfigKey, flow::OperatorId},
		commit::{CommitEntry, CommitLog},
		store::WalkStep,
	},
	key::operator::state::{KeyspaceId, range::node_range},
};
use reifydb_engine::engine::StandardEngine;
use reifydb_runtime::{
	RuntimeConfig,
	context::clock::{Clock, MockClock},
	fatal::FatalConfig,
};
use reifydb_sqlite::SqliteTempPathGuard;
use reifydb_store_operator::api::StateRead;
use reifydb_test_harness::engine::AsEngine;
use reifydb_testkit::seed::Seeds;
use reifydb_transaction::wal::WalCommitLog;
use reifydb_value::{
	byte_size::ByteSize,
	error::ValueError,
	value::{Value, datetime::DateTime, duration::Duration as ValueDuration},
};
use reifydb_wal::lsn::Lsn;

use self::wait::Wait;
#[cfg(not(reifydb_dst))]
use self::wait::advance_mock;
use crate::{Database, EmbeddedBuilder, Engine, Frame, Memory, Sqlite, SqliteConfig, embedded};

mod wait;

const MOCK_EPOCH_NANOS: i64 = 1_700_000_000_000_000_000;
const POLL_STEP: ValueDuration = ValueDuration::from_milliseconds_const(20);

pub struct TestDb {
	db: Database,
	_guard: Option<SqliteTempPathGuard>,
	held: Option<(CommitQueuePosition, CommitVersion, Lsn)>,
}

impl TestDb {
	pub fn builder() -> TestDbBuilder {
		TestDbBuilder::new()
	}

	pub fn memory() -> Self {
		Self::builder().memory(|builder| builder)
	}

	pub fn hold_commits(&mut self) {
		let queue =
			self.db.engine()
				.ioc()
				.resolve::<CommitQueue>()
				.expect("the builder registers the commit queue");
		let (start, start_lsn) = queue.released();
		self.held = Some((queue.position("test-history"), start, start_lsn));
	}

	pub fn commit_history(&self) -> Vec<Arc<CommitEntry>> {
		let queue =
			self.db.engine()
				.ioc()
				.resolve::<CommitQueue>()
				.expect("the builder registers the commit queue");
		let released = queue.released_through();
		let Some((_, start, start_lsn)) = self.held.as_ref() else {
			let log = WalCommitLog::new(self.db.engine().multi().wal().clone(), "test-history");
			return log
				.read((CommitVersion(0), Lsn::new(0)), released, ByteSize::from_bytes(u64::MAX))
				.expect("a database without hold_commits reads its history from the commit log")
				.entries;
		};
		match queue.pull(*start, released, ByteSize::from_bytes(u64::MAX)) {
			CommitPull::Hit {
				entries,
				..
			} => entries,
			CommitPull::Behind => {
				WalCommitLog::new(self.db.engine().multi().wal().clone(), "test-history")
					.read((*start, *start_lsn), released, ByteSize::from_bytes(u64::MAX))
					.expect(
						"a held commit history past the queue cap reads the rest from the commit log",
					)
					.entries
			}
		}
	}

	pub fn mock_clock(&self) -> &MockClock {
		self.db.engine().clock().as_mock().expect("TestDb was not built with a mock clock")
	}

	pub fn sqlite(config: SqliteConfig) -> Self {
		Self::builder().sqlite(config, |builder| builder)
	}

	pub fn sqlite_at(path: impl AsRef<Path>) -> Self {
		Self::builder().sqlite_at(path, |builder| builder)
	}

	pub fn sqlite_memory() -> Self {
		Self::builder().sqlite_memory(|builder| builder)
	}

	fn wrap(db: Database, guard: Option<SqliteTempPathGuard>) -> Self {
		Self {
			db,
			_guard: guard,
			held: None,
		}
	}

	pub fn admin(&self, rql: &str) -> Vec<Frame> {
		self.db.admin_as_root(rql, ()).unwrap()
	}

	pub fn command(&self, rql: &str) -> Vec<Frame> {
		self.db.command_as_root(rql, ()).unwrap()
	}

	pub fn query(&self, rql: &str) -> Vec<Frame> {
		self.db.query_as_root(rql, ()).unwrap()
	}

	pub fn try_admin(&self, rql: &str) -> Result<Vec<Frame>, ValueError> {
		self.db.admin_as_root(rql, ())
	}

	pub fn try_command(&self, rql: &str) -> Result<Vec<Frame>, ValueError> {
		self.db.command_as_root(rql, ())
	}

	pub fn try_query(&self, rql: &str) -> Result<Vec<Frame>, ValueError> {
		self.db.query_as_root(rql, ())
	}

	pub fn row_count(&self, rql: &str) -> usize {
		self.query(rql).iter().map(|frame| frame.row_count()).sum()
	}

	pub fn await_row_count(&self, rql: &str, want: usize, timeout: impl Into<ValueDuration>) -> usize {
		let mut wait = Wait::new(&self.db, timeout.into(), true);
		loop {
			let got = self.row_count(rql);
			if got >= want || wait.expired() {
				return got;
			}
			wait.step();
		}
	}

	pub fn await_exact_row_count(&self, rql: &str, want: usize, timeout: impl Into<ValueDuration>) -> usize {
		self.await_value(want, timeout, || self.row_count(rql))
	}

	pub fn await_value<T: PartialEq>(
		&self,
		want: T,
		timeout: impl Into<ValueDuration>,
		mut poll: impl FnMut() -> T,
	) -> T {
		let mut wait = Wait::new(&self.db, timeout.into(), false);
		loop {
			let got = poll();
			if got == want || wait.expired() {
				return got;
			}
			wait.step();
		}
	}

	pub fn poll_until<T>(
		&self,
		mut poll: impl FnMut() -> Option<T>,
		timeout: impl Into<ValueDuration>,
	) -> Option<T> {
		let mut wait = Wait::new(&self.db, timeout.into(), false);
		loop {
			if let Some(value) = poll() {
				return Some(value);
			}
			if wait.expired() {
				return None;
			}
			wait.step();
		}
	}

	pub fn idle_for(&self, window: impl Into<ValueDuration>) {
		let mut wait = Wait::new(&self.db, window.into(), true);
		while !wait.expired() {
			wait.step();
		}
	}

	pub fn await_all_flows(&self, timeout: impl Into<ValueDuration>) -> bool {
		await_flows_caught_up(&self.db, timeout)
			.unwrap_or_else(|e| panic!("awaiting deferred flows failed: {e}"))
	}

	pub fn state_keys(&self, operator: OperatorId, keyspace: Option<KeyspaceId>) -> u64 {
		self.db.engine()
			.operator_state()
			.walk(node_range(operator), WalkStep::of(1024))
			.map(|row| {
				row.unwrap_or_else(|e| panic!("reading the state of operator {operator} failed: {e}"))
			})
			.filter(|(key, _)| {
				let held = key.keyspace().expect("a stored operator state key names its keyspace");
				keyspace.is_none_or(|wanted| wanted == held)
			})
			.count() as u64
	}

	pub fn operator_queue_entries(&self, operator: OperatorId, queue: KeyspaceId) -> u64 {
		self.db.engine().operator_state().operator_queue_snapshot(operator, queue).entries() as u64
	}

	pub fn stop(&mut self) {
		self.db.stop().unwrap()
	}
}

enum TestClock {
	Mock(DateTime),
	Shared(MockClock),
	Real,
}

pub struct TestDbBuilder {
	clock: TestClock,
	seed: Option<u64>,
	schedule: Option<u64>,
	fatal_armed: bool,
	lifecycle_manual: bool,
}

impl TestDbBuilder {
	fn new() -> Self {
		Self {
			clock: TestClock::Mock(DateTime::from_nanos(MOCK_EPOCH_NANOS)),
			seed: None,
			schedule: None,
			fatal_armed: false,
			lifecycle_manual: true,
		}
	}

	pub fn mock_time(mut self, at: DateTime) -> Self {
		self.clock = TestClock::Mock(at);
		self
	}

	pub fn mock_clock(mut self, clock: MockClock) -> Self {
		self.clock = TestClock::Shared(clock);
		self
	}

	pub fn running_clock(mut self) -> Self {
		self.clock = TestClock::Real;
		self
	}

	pub fn seeded(mut self, seed: u64) -> Self {
		self.seed = Some(seed);
		self
	}

	pub fn seeds(mut self, seeds: Seeds) -> Self {
		self.schedule = Some(seeds.schedule);
		self.seeded(seeds.workload)
	}

	pub fn fatal_armed(mut self) -> Self {
		self.fatal_armed = true;
		self
	}

	pub fn lifecycle_auto(mut self) -> Self {
		self.lifecycle_manual = false;
		self
	}

	fn runtime_config(&self) -> RuntimeConfig {
		let config = RuntimeConfig::default().fatal(match self.fatal_armed {
			true => FatalConfig::armed(true),
			false => FatalConfig::disarmed(),
		});
		let config = match self.seed {
			Some(seed) => config.seeded(seed),
			None => config,
		};
		let config = match &self.clock {
			TestClock::Mock(at) => config.clock(Clock::Mock(MockClock::new(
				u64::try_from(at.to_nanos()).expect("mock clock cannot start before the Unix epoch"),
			))),
			TestClock::Shared(clock) => config.clock(Clock::Mock(clock.clone())),
			#[cfg(not(reifydb_dst))]
			TestClock::Real => config.clock(Clock::Real),
			#[cfg(reifydb_dst)]
			TestClock::Real => config.clock(Clock::Mock(MockClock::new(MOCK_EPOCH_NANOS as u64))),
		};
		match self.schedule {
			Some(seed) => config.schedule(seed),
			None => config,
		}
	}

	fn build<E, F>(
		self,
		base: EmbeddedBuilder<E>,
		configure: F,
		guard: Option<SqliteTempPathGuard>,
	) -> Result<TestDb, ValueError>
	where
		E: Engine,
		F: FnOnce(EmbeddedBuilder<E>) -> EmbeddedBuilder<E>,
	{
		let builder = configure(base);
		assert!(
			!builder.has_runtime_config(),
			"set the clock and seed on TestDb::builder(), not with with_runtime_config in the closure"
		);
		let builder = match self.lifecycle_manual {
			true => builder
				.with_config(ConfigKey::LifecycleStartupDelay, Value::Duration(ValueDuration::MAX)),
			false => builder,
		};
		Ok(TestDb::wrap(builder.with_runtime_config(self.runtime_config()).build()?, guard))
	}

	pub fn try_memory<F>(self, configure: F) -> Result<TestDb, ValueError>
	where
		F: FnOnce(EmbeddedBuilder<Memory>) -> EmbeddedBuilder<Memory>,
	{
		self.build(embedded::memory(), configure, None)
	}

	pub fn memory<F>(self, configure: F) -> TestDb
	where
		F: FnOnce(EmbeddedBuilder<Memory>) -> EmbeddedBuilder<Memory>,
	{
		self.try_memory(configure).unwrap()
	}

	pub fn try_sqlite<F>(self, config: SqliteConfig, configure: F) -> Result<TestDb, ValueError>
	where
		F: FnOnce(EmbeddedBuilder<Sqlite>) -> EmbeddedBuilder<Sqlite>,
	{
		self.build(embedded::sqlite(config), configure, None)
	}

	pub fn sqlite<F>(self, config: SqliteConfig, configure: F) -> TestDb
	where
		F: FnOnce(EmbeddedBuilder<Sqlite>) -> EmbeddedBuilder<Sqlite>,
	{
		self.try_sqlite(config, configure).unwrap()
	}

	pub fn sqlite_at<F>(self, path: impl AsRef<Path>, configure: F) -> TestDb
	where
		F: FnOnce(EmbeddedBuilder<Sqlite>) -> EmbeddedBuilder<Sqlite>,
	{
		self.sqlite(SqliteConfig::new(path), configure)
	}

	pub fn sqlite_memory<F>(self, configure: F) -> TestDb
	where
		F: FnOnce(EmbeddedBuilder<Sqlite>) -> EmbeddedBuilder<Sqlite>,
	{
		let (config, guard) = SqliteConfig::in_memory();
		self.build(embedded::sqlite(config), configure, Some(guard)).unwrap()
	}
}

impl Deref for TestDb {
	type Target = Database;

	fn deref(&self) -> &Database {
		&self.db
	}
}

impl DerefMut for TestDb {
	fn deref_mut(&mut self) -> &mut Database {
		&mut self.db
	}
}

impl AsEngine for TestDb {
	fn engine(&self) -> &StandardEngine {
		self.db.engine()
	}
}

impl AsEngine for Database {
	fn engine(&self) -> &StandardEngine {
		self.engine()
	}
}

#[cfg(not(reifydb_dst))]
pub fn await_flows_caught_up(db: &Database, timeout: impl Into<ValueDuration>) -> Result<bool, ValueError> {
	let progress = db.progress();
	let target = progress.tx().current()?;
	let deadline = Clock::Real.instant() + timeout.into();
	loop {
		if progress.reader().wait_for_flow_caught_up(target, POLL_STEP)? {
			return Ok(true);
		}
		if Clock::Real.instant() >= deadline {
			return Ok(false);
		}
		advance_mock(db);
	}
}

#[cfg(reifydb_dst)]
pub fn await_flows_caught_up(db: &Database, timeout: impl Into<ValueDuration>) -> Result<bool, ValueError> {
	let progress = db.progress();
	let target = progress.tx().current()?;
	progress.reader().advance_until_flow_caught_up(target, POLL_STEP, timeout.into())
}

pub struct TempDbPath {
	path: PathBuf,
}

impl TempDbPath {
	pub fn new(tag: &str) -> Self {
		let nanos = Clock::Real.now().to_nanos();
		let path = env::temp_dir().join(format!("reifydb_{tag}_{}_{}.reifydb", process::id(), nanos));
		let _ = remove_file(&path);
		Self {
			path,
		}
	}
}

impl AsRef<Path> for TempDbPath {
	fn as_ref(&self) -> &Path {
		&self.path
	}
}

impl Deref for TempDbPath {
	type Target = Path;

	fn deref(&self) -> &Path {
		&self.path
	}
}

impl Drop for TempDbPath {
	fn drop(&mut self) {
		let _ = remove_file(&self.path);
		for suffix in ["-shm", "-wal", "-journal"] {
			let mut companion = self.path.clone().into_os_string();
			companion.push(suffix);
			let _ = remove_file(PathBuf::from(companion));
		}
		let derived_dir = self.path.with_extension("");
		if derived_dir != self.path {
			let _ = remove_dir_all(&derived_dir);
		}
	}
}

#[cfg(test)]
mod tests;
