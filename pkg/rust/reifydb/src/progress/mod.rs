// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::marker::PhantomData;
#[cfg(not(reifydb_dst))]
use std::thread;

use reifydb_model::{
	commit::position::FlowCaughtUpPosition,
	common::{CommitVersion, progress::CommitProgress},
	interface::{
		catalog::flow::FlowId,
		ephemeral_subscription::{EphemeralSubscriptionPositionRow, EphemeralSubscriptionPositionSampler},
		flow::{FlowPositionRow, FlowPositionSampler, FlowTickSampler, FlowUnreadSampler, FlowWakeTrigger},
		lifecycle::LifecycleTrigger,
		store_trigger::StoreTrigger,
	},
};
#[cfg(not(reifydb_dst))]
use reifydb_runtime::context::clock::Clock;
use reifydb_value::{error::ValueError, value::duration::Duration};

use crate::Database;

#[cfg(not(reifydb_dst))]
const POLL_MIN: Duration = Duration::from_microseconds_const(50);
#[cfg(not(reifydb_dst))]
const POLL_MAX: Duration = Duration::from_milliseconds_const(2);

pub struct Progress<'a> {
	db: &'a Database,
}

impl<'a> Progress<'a> {
	pub(crate) fn new(db: &'a Database) -> Self {
		Self {
			db,
		}
	}

	pub fn tx(&self) -> TxProgress<'a> {
		TxProgress {
			db: self.db,
		}
	}

	pub fn reader(&self) -> ReaderProgress<'a> {
		ReaderProgress {
			db: self.db,
			#[cfg(not(reifydb_dst))]
			clock: Clock::Real,
		}
	}

	pub fn flow(&self) -> Option<FlowPositions<'a>> {
		let source = self.db.engine().ioc().resolve::<FlowPositionSampler>().ok()?;
		let ticks = self.db.engine().ioc().resolve::<FlowTickSampler>().ok()?;
		let unread = self.db.engine().ioc().resolve::<FlowUnreadSampler>().ok()?;
		let wake = self.db.engine().ioc().resolve::<FlowWakeTrigger>().ok()?;
		Some(FlowPositions {
			source,
			ticks,
			unread,
			wake,
			_marker: PhantomData,
		})
	}

	pub fn lifecycle(&self) -> Option<LifecycleTrigger> {
		self.db.engine().ioc().resolve::<LifecycleTrigger>().ok()
	}

	pub fn store(&self) -> Option<StoreTrigger> {
		self.db.engine().ioc().resolve::<StoreTrigger>().ok()
	}

	pub fn ephemeral_subscription(&self) -> Option<EphemeralSubscriptionPositions<'a>> {
		let source = self.db.engine().ioc().resolve::<EphemeralSubscriptionPositionSampler>().ok()?;
		Some(EphemeralSubscriptionPositions {
			source,
			_marker: PhantomData,
		})
	}

	/// The only fallible read is `tx().current()`.
	pub fn snapshot(&self) -> Result<ProgressSnapshot, ValueError> {
		let tx = self.tx();
		let reader = self.reader();
		Ok(ProgressSnapshot {
			tx: TxSnapshot {
				current: tx.current()?,
				done_until: tx.done_until(),
			},
			reader: ReaderSnapshot {
				released: reader.released(),
				subscription: reader.ephemeral_subscription(),
				flow_caught_up: reader.flow_caught_up(),
			},
			flow: self.flow().map(|f| f.all()),
		})
	}
}

pub struct TxProgress<'a> {
	db: &'a Database,
}

impl TxProgress<'_> {
	/// Highest committed version on the engine. Advances on every successful commit.
	pub fn current(&self) -> Result<CommitVersion, ValueError> {
		self.db.engine().current_version()
	}

	pub fn commit_progress(&self) -> Result<CommitProgress, ValueError> {
		self.db.engine().commit_progress()
	}

	/// Largest version V such that every commit `<= V` has finished. Safe
	/// boundary for commit readers and snapshot reads.
	pub fn done_until(&self) -> CommitVersion {
		self.db.engine().done_until()
	}
}

pub struct ReaderProgress<'a> {
	db: &'a Database,
	#[cfg(not(reifydb_dst))]
	clock: Clock,
}

impl ReaderProgress<'_> {
	/// Highest commit version the commit queue has released in order. Advances even for commits
	/// whose deltas are all excluded by `is_commit_excluded`, so it is the done-until mark every reader
	/// is measured against.
	pub fn released(&self) -> CommitVersion {
		self.db.engine().commit_released()
	}

	/// How far the subscription reader has read the commit queue.
	pub fn ephemeral_subscription(&self) -> CommitVersion {
		self.db.engine().reader_position()
	}

	/// The version up to which every deferred flow has materialized its output, for chains of any
	/// depth: a hop's cursor passing a version is not enough, every flow must also have consumed
	/// the output any flow produced from it. `0` when no flow subsystem is running.
	pub fn flow_caught_up(&self) -> CommitVersion {
		self.db.engine()
			.ioc()
			.try_resolve::<FlowCaughtUpPosition>()
			.map(|w| w.get())
			.unwrap_or(CommitVersion(0))
	}

	/// Waits for the subscription reader to reach `version`, returning whether it got there.
	///
	/// `timeout` is wall-clock, deliberately not the database clock: a caller that builds with
	/// `RuntimeConfig::seeded(..)` gets a stopped `MockClock`, and a deadline derived from it can
	/// never be reached, turning a position that never arrives into a permanent hang instead of
	/// a bounded `false`.
	pub fn wait_for_ephemeral_subscription(&self, version: CommitVersion, timeout: Duration) -> bool {
		self.await_until(timeout, |reader| Ok(reader.ephemeral_subscription() >= version))
			.expect("the subscription probe never errs")
	}

	/// Waits for every deferred flow to have materialized output covering `version`, returning
	/// whether they got there. Wall-clock `timeout`, for the reason given on
	/// [`Self::wait_for_ephemeral_subscription`].
	pub fn wait_for_flow_caught_up(&self, version: CommitVersion, timeout: Duration) -> Result<bool, ValueError> {
		let caught_up = self.db.engine().ioc().try_resolve::<FlowCaughtUpPosition>();
		self.await_until(timeout, |reader| {
			if let Some(caught_up) = &caught_up {
				caught_up.ensure_healthy()?;
			}
			Ok(reader.flow_caught_up() >= version)
		})
	}

	pub fn advance_until_ephemeral_subscription(
		&self,
		version: CommitVersion,
		step: Duration,
		timeout: Duration,
	) -> bool {
		self.advance_until(step, timeout, |reader| Ok(reader.ephemeral_subscription() >= version))
			.expect("the subscription probe never errs")
	}

	pub fn advance_until_flow_caught_up(
		&self,
		version: CommitVersion,
		step: Duration,
		timeout: Duration,
	) -> Result<bool, ValueError> {
		let caught_up = self.db.engine().ioc().try_resolve::<FlowCaughtUpPosition>();
		self.advance_until(step, timeout, |reader| {
			if let Some(caught_up) = &caught_up {
				caught_up.ensure_healthy()?;
			}
			Ok(reader.flow_caught_up() >= version)
		})
	}

	#[cfg(not(reifydb_dst))]
	pub fn await_until(
		&self,
		timeout: Duration,
		mut probe: impl FnMut(&Self) -> Result<bool, ValueError>,
	) -> Result<bool, ValueError> {
		let started = self.clock.instant();
		let deadline = started.clone() + timeout.to_std();
		loop {
			if probe(self)? {
				return Ok(true);
			}
			if self.clock.instant() >= deadline {
				return probe(self);
			}
			thread::sleep((started.elapsed() / 4).clamp(POLL_MIN.to_std(), POLL_MAX.to_std()));
		}
	}

	#[cfg(reifydb_dst)]
	pub fn await_until(
		&self,
		timeout: Duration,
		mut probe: impl FnMut(&Self) -> Result<bool, ValueError>,
	) -> Result<bool, ValueError> {
		if probe(self)? {
			return Ok(true);
		}
		if timeout.to_std().is_zero() {
			return Ok(false);
		}
		self.db.spawner().system().run_until_idle_or_panic();
		probe(self)
	}

	#[cfg(not(reifydb_dst))]
	pub fn advance_until(
		&self,
		_step: Duration,
		timeout: Duration,
		probe: impl FnMut(&Self) -> Result<bool, ValueError>,
	) -> Result<bool, ValueError> {
		self.await_until(timeout, probe)
	}

	#[cfg(reifydb_dst)]
	pub fn advance_until(
		&self,
		step: Duration,
		timeout: Duration,
		mut probe: impl FnMut(&Self) -> Result<bool, ValueError>,
	) -> Result<bool, ValueError> {
		let system = self.db.spawner().system();
		let start = system.clock().now().to_nanos();
		let budget =
			i64::try_from(timeout.to_std().as_nanos()).expect("a wait timeout fits in i64 nanoseconds");
		loop {
			if probe(self)? {
				return Ok(true);
			}
			system.run_until_idle_or_panic();
			if probe(self)? {
				return Ok(true);
			}
			if system.clock().now().to_nanos() - start >= budget {
				return Ok(false);
			}
			system.advance_time(step);
		}
	}
}

pub struct FlowPositions<'a> {
	source: FlowPositionSampler,
	ticks: FlowTickSampler,
	unread: FlowUnreadSampler,
	wake: FlowWakeTrigger,
	_marker: PhantomData<&'a Database>,
}

impl FlowPositions<'_> {
	pub fn all(&self) -> Vec<FlowPositionRow> {
		self.source.all()
	}

	pub fn ticks(&self) -> Vec<(FlowId, u64)> {
		self.ticks.all()
	}

	pub fn unread(&self) -> Vec<FlowId> {
		self.unread.all()
	}

	pub fn wake_all(&self) {
		self.wake.wake_all()
	}

	pub fn tick_all(&self) {
		self.wake.tick_all()
	}
}

pub struct EphemeralSubscriptionPositions<'a> {
	source: EphemeralSubscriptionPositionSampler,
	_marker: PhantomData<&'a Database>,
}

impl EphemeralSubscriptionPositions<'_> {
	pub fn all(&self) -> Vec<EphemeralSubscriptionPositionRow> {
		self.source.all()
	}
}

#[derive(Debug, Clone)]
pub struct ProgressSnapshot {
	pub tx: TxSnapshot,
	pub reader: ReaderSnapshot,
	pub flow: Option<Vec<FlowPositionRow>>,
}

#[derive(Debug, Clone, Copy)]
pub struct TxSnapshot {
	pub current: CommitVersion,
	pub done_until: CommitVersion,
}

#[derive(Debug, Clone, Copy)]
pub struct ReaderSnapshot {
	pub released: CommitVersion,
	pub subscription: CommitVersion,
	pub flow_caught_up: CommitVersion,
}
