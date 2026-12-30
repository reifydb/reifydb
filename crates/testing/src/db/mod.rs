// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	ops::{Deref, DerefMut},
	path::Path,
	sync::Arc,
};

use reifydb::{Database, ResultSet, SqliteConfig};
use reifydb_core::{
	commit::queue::{CommitPull, CommitQueue, CommitQueuePosition},
	interface::commit::{CommitEntry, CommitLog},
	wal::lsn::Lsn,
};
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::common::CommitVersion;
use reifydb_runtime::actor::system::ActorSpawner;
use reifydb_sqlite::SqliteTempPathGuard;
use reifydb_transaction_impl::{multi::transaction::api::MultiStorage, wal::WalCommitLog};
use reifydb_value::{byte_size::ByteSize, error::ValueError, value::duration::Duration};

use self::{builder::TestDbBuilder, wait::Wait};
use crate::{clock::AsSpawner, engine::AsEngine};

pub mod builder;
mod wait;

const POLL_STEP: Duration = Duration::from_milliseconds_const(20);
const NO_WAIT: Duration = Duration::from_milliseconds_const(0);
#[cfg(not(reifydb_dst))]
const SETTLE_WAIT: Duration = Duration::from_seconds_const(10);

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
		Self::builder().memory()
	}

	pub fn sqlite(config: SqliteConfig) -> Self {
		Self::builder().sqlite(config)
	}

	pub fn sqlite_at(path: impl AsRef<Path>) -> Self {
		Self::builder().sqlite_at(path)
	}

	pub fn sqlite_memory() -> Self {
		Self::builder().sqlite_memory()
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
			CommitPull::Behind {
				..
			} => {
				WalCommitLog::new(self.db.engine().multi().wal().clone(), "test-history")
					.read((*start, *start_lsn), released, ByteSize::from_bytes(u64::MAX))
					.expect(
						"a held commit history past the queue cap reads the rest from the commit log",
					)
					.entries
			}
		}
	}

	pub fn stop(&mut self) {
		self.db.stop().unwrap()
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

pub trait AsDatabase {
	fn database(&self) -> &Database;
}

impl AsDatabase for Database {
	fn database(&self) -> &Database {
		self
	}
}

impl AsDatabase for TestDb {
	fn database(&self) -> &Database {
		&self.db
	}
}

impl AsSpawner for Database {
	fn spawner(&self) -> ActorSpawner {
		StandardEngine::spawner(self.engine())
	}
}

impl AsSpawner for TestDb {
	fn spawner(&self) -> ActorSpawner {
		AsSpawner::spawner(&self.db)
	}
}

impl AsEngine for Database {
	fn engine(&self) -> &StandardEngine {
		Database::engine(self)
	}
}

impl AsEngine for TestDb {
	fn engine(&self) -> &StandardEngine {
		self.db.engine()
	}
}

pub trait DbExt: AsDatabase {
	fn admin(&self, rql: &str) -> Vec<ResultSet> {
		self.database().admin_as_root(rql, ()).unwrap()
	}

	fn command(&self, rql: &str) -> Vec<ResultSet> {
		self.database().command_as_root(rql, ()).unwrap()
	}

	fn query(&self, rql: &str) -> Vec<ResultSet> {
		self.database().query_as_root(rql, ()).unwrap()
	}

	fn try_admin(&self, rql: &str) -> Result<Vec<ResultSet>, ValueError> {
		self.database().admin_as_root(rql, ())
	}

	fn try_command(&self, rql: &str) -> Result<Vec<ResultSet>, ValueError> {
		self.database().command_as_root(rql, ())
	}

	fn try_query(&self, rql: &str) -> Result<Vec<ResultSet>, ValueError> {
		self.database().query_as_root(rql, ())
	}

	fn row_count(&self, rql: &str) -> usize {
		self.query(rql).iter().map(|result_set| result_set.row_count()).sum()
	}

	fn await_all_flows(&self, timeout: impl Into<Duration>) {
		self.try_await_all_flows(timeout).unwrap_or_else(|e| panic!("waiting for flows failed: {e}"));
	}

	fn try_await_all_flows(&self, timeout: impl Into<Duration>) -> Result<(), ValueError> {
		await_flows(self.database(), timeout.into(), false)
	}

	fn await_all_flows_advancing(&self, timeout: impl Into<Duration>) {
		await_flows(self.database(), timeout.into(), true)
			.unwrap_or_else(|e| panic!("waiting for flows failed: {e}"));
	}

	fn await_flow_ticks(&self, timeout: impl Into<Duration>) {
		let db = self.database();
		let progress = db.progress();
		let Some(flow) = progress.flow() else {
			return;
		};
		let timeout = timeout.into();
		let targets: Vec<_> = flow.ticks().into_iter().map(|(flow_id, ticks)| (flow_id, ticks + 2)).collect();
		let mut wait = Wait::new(db, timeout, false);
		loop {
			let ticks: HashMap<_, _> = flow.ticks().into_iter().collect();
			let stalled: Vec<_> = targets
				.iter()
				.filter(|(flow_id, target)| ticks.get(flow_id).is_none_or(|ticks| ticks < target))
				.map(|(flow_id, _)| flow_id.0)
				.collect();
			if stalled.is_empty() {
				return;
			}
			if wait.expired() {
				panic!("flows {stalled:?} did not complete two ticks within {timeout}");
			}
			flow.tick_all();
			wait.step();
		}
	}

	fn await_ephemeral_subscriptions_completion(&self, timeout: impl Into<Duration>) {
		let timeout = timeout.into();
		self.await_all_flows(timeout);
		let progress = self.database().progress();
		if progress.ephemeral_subscription().is_none() {
			return;
		}
		let target =
			progress.tx().current().unwrap_or_else(|e| panic!("reading the current version failed: {e}"));
		if !progress.reader().wait_for_ephemeral_subscription(target, timeout) {
			panic!("ephemeral subscriptions did not reach version {target:?} within {timeout}");
		}
	}

	fn await_startup_quiescence(&self, timeout: impl Into<Duration>) {
		let timeout = timeout.into();
		let db = self.database();
		let has_flow = db.progress().flow().is_some();
		loop {
			let progress = db.progress();
			let target = progress
				.tx()
				.current()
				.unwrap_or_else(|e| panic!("reading the current version failed: {e}"));
			let reader = progress.reader();
			if !reader.wait_for_ephemeral_subscription(target, timeout) {
				panic!(
					"startup did not quiesce within {timeout}: target {target:?}, subscription {:?}",
					reader.ephemeral_subscription()
				);
			}
			if has_flow
				&& !reader
					.wait_for_flow_caught_up(target, timeout)
					.unwrap_or_else(|e| panic!("waiting for flows at startup failed: {e}"))
			{
				panic!(
					"startup did not quiesce within {timeout}: target {target:?}, flow caught up {:?}",
					reader.flow_caught_up()
				);
			}
			if reader.released() < target {
				panic!("startup did not quiesce: target {target:?}, released {:?}", reader.released());
			}
			let now = progress
				.tx()
				.current()
				.unwrap_or_else(|e| panic!("reading the current version failed: {e}"));
			if now == target {
				return;
			}
		}
	}

	fn run_maintenance(&self, timeout: impl Into<Duration>) {
		let db = self.database();
		db.engine().multi().store().flush_pending_blocking();
		db.progress().lifecycle().expect("run_maintenance requires the lifecycle subsystem").run_all();
		self.await_all_flows(timeout);
	}

	fn await_row_count(&self, rql: &str, want: usize, timeout: impl Into<Duration>) -> usize {
		await_count_at_least(self.database(), rql, want, timeout.into(), false)
	}

	fn await_row_count_advancing(&self, rql: &str, want: usize, timeout: impl Into<Duration>) -> usize {
		await_count_at_least(self.database(), rql, want, timeout.into(), true)
	}

	fn await_exact_row_count(&self, rql: &str, want: usize, timeout: impl Into<Duration>) -> usize {
		let timeout = timeout.into();
		self.await_all_flows(timeout);
		let db = self.database();
		let mut wait = Wait::new(db, timeout, false);
		loop {
			let got = self.row_count(rql);
			if got == want || wait.expired() {
				return got;
			}
			kick_background_work(db);
			wait.step();
		}
	}

	fn await_value<T: PartialEq>(&self, want: T, timeout: impl Into<Duration>, poll: impl FnMut() -> T) -> T {
		let mut poll = poll;
		let mut wait = Wait::new(self.database(), timeout.into(), false);
		loop {
			let got = poll();
			if got == want || wait.expired() {
				return got;
			}
			wait.step();
		}
	}

	#[cfg(not(reifydb_dst))]
	fn settle(&self) {
		let system = self.database().runtime().actor_system();
		if let Err(busy) = system.wait_until_idle(SETTLE_WAIT.to_std()) {
			panic!("actors were still busy after {SETTLE_WAIT}: {:?}", busy.actors);
		}
	}

	#[cfg(reifydb_dst)]
	fn settle(&self) {
		self.database().spawner().system().run_until_idle_or_panic();
	}

	fn poll_until<T>(&self, poll: impl FnMut() -> Option<T>, timeout: impl Into<Duration>) -> Option<T> {
		let mut poll = poll;
		let mut wait = Wait::new(self.database(), timeout.into(), false);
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

	fn poll_until_advancing<T>(&self, poll: impl FnMut() -> Option<T>, timeout: impl Into<Duration>) -> Option<T> {
		let mut poll = poll;
		let mut wait = Wait::new(self.database(), timeout.into(), true);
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

	fn idle_for_advancing(&self, window: impl Into<Duration>) {
		let mut wait = Wait::new(self.database(), window.into(), true);
		while !wait.expired() {
			wait.step();
		}
	}
}

impl<T: AsDatabase + ?Sized> DbExt for T {}

fn await_flows(db: &Database, timeout: Duration, moves_time: bool) -> Result<(), ValueError> {
	let progress = db.progress();
	let Some(flow) = progress.flow() else {
		return Ok(());
	};
	let mut wait = Wait::new(db, timeout, moves_time);
	loop {
		let target = progress.tx().current()?;
		let step = if wait.expired() {
			NO_WAIT
		} else {
			POLL_STEP
		};
		if progress.reader().wait_for_flow_caught_up(target, step)? {
			if progress.tx().current()? == target {
				return Ok(());
			}
			continue;
		}
		if wait.expired() {
			panic!("flows did not catch up to version {target:?} within {timeout}");
		}
		#[cfg(reifydb_dst)]
		{
			let missed = flow.unread();
			assert!(
				missed.is_empty(),
				"flows {missed:?} have unread work at version {target:?} but no actor will run: a wake was missed"
			);
		}
		flow.wake_all();
		wait.step();
	}
}

fn await_count_at_least(db: &Database, rql: &str, want: usize, timeout: Duration, moves_time: bool) -> usize {
	let mut wait = Wait::new(db, timeout, moves_time);
	loop {
		let got = db.row_count(rql);
		if got >= want || wait.expired() {
			return got;
		}
		kick_background_work(db);
		wait.step();
	}
}

fn kick_background_work(db: &Database) {
	let progress = db.progress();
	if let Some(flow) = progress.flow() {
		flow.wake_all();
	}
}
