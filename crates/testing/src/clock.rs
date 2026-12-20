// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::{actor::system::ActorSpawner, context::clock::MockClock};
use reifydb_value::value::duration::Duration;

pub trait AsSpawner {
	fn spawner(&self) -> ActorSpawner;
}

pub trait ClockExt: AsSpawner {
	fn advance_clock(&self, by: Duration) {
		advance(&self.spawner(), by);
	}

	fn mock_clock(&self) -> MockClock {
		self.spawner().clock().as_mock().expect("mock_clock needs a mock clock").clone()
	}
}

impl<T: AsSpawner + ?Sized> ClockExt for T {}

impl AsSpawner for ActorSpawner {
	fn spawner(&self) -> ActorSpawner {
		self.clone()
	}
}

#[cfg(reifydb_dst)]
fn advance(spawner: &ActorSpawner, by: Duration) {
	let system = spawner.system();
	system.run_until_idle_or_panic();
	system.advance_time(by);
	system.run_until_idle_or_panic();
}

#[cfg(not(reifydb_dst))]
fn advance(spawner: &ActorSpawner, by: Duration) {
	let nanos = u64::try_from(by.to_std().as_nanos()).expect("advance_clock step overflows u64 nanoseconds");
	spawner.clock().as_mock().expect("advance_clock needs a mock clock").advance_nanos(nanos);
}
