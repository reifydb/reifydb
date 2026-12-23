// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::Database;
#[cfg(not(reifydb_dst))]
use reifydb_runtime::{
	context::clock::{Clock, Instant},
	sync::waiter::WaiterHandle,
};
use reifydb_value::value::duration::Duration as ValueDuration;

use super::POLL_STEP;

pub(crate) struct Wait<'a> {
	db: &'a Database,
	moves_time: bool,
	#[cfg(not(reifydb_dst))]
	deadline: Instant,
	#[cfg(not(reifydb_dst))]
	pause: WaiterHandle,
	#[cfg(reifydb_dst)]
	steps_left: u64,
}

impl<'a> Wait<'a> {
	#[cfg(not(reifydb_dst))]
	pub(crate) fn new(db: &'a Database, timeout: ValueDuration, moves_time: bool) -> Self {
		Self {
			db,
			moves_time,
			deadline: Clock::Real.instant() + timeout,
			pause: WaiterHandle::on_clock(Clock::Real),
		}
	}

	#[cfg(reifydb_dst)]
	pub(crate) fn new(db: &'a Database, timeout: ValueDuration, moves_time: bool) -> Self {
		let steps = timeout.to_std().as_nanos().div_ceil(POLL_STEP.to_std().as_nanos());
		Self {
			db,
			moves_time,
			steps_left: u64::try_from(steps).expect("a wait timeout fits in u64 poll steps"),
		}
	}

	#[cfg(not(reifydb_dst))]
	pub(crate) fn expired(&self) -> bool {
		Clock::Real.instant() >= self.deadline
	}

	#[cfg(reifydb_dst)]
	pub(crate) fn expired(&self) -> bool {
		self.steps_left == 0
	}

	#[cfg(not(reifydb_dst))]
	pub(crate) fn step(&mut self) {
		self.pause.wait_timeout(POLL_STEP);
		if self.moves_time {
			advance_mock(self.db);
		}
	}

	#[cfg(reifydb_dst)]
	pub(crate) fn step(&mut self) {
		let system = self.db.spawner().system();
		system.run_until_idle_or_panic();
		system.advance_time(if self.moves_time {
			POLL_STEP
		} else {
			ValueDuration::from_milliseconds_const(0)
		});
		system.run_until_idle_or_panic();
		self.steps_left -= 1;
	}
}

#[cfg(not(reifydb_dst))]
pub(crate) fn advance_mock(db: &Database) {
	if let Some(mock) = db.engine().clock().as_mock() {
		mock.advance_millis(POLL_STEP.to_std().as_millis() as u64);
	}
}
