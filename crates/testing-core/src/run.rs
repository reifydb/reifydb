// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_dst)]
use std::panic::resume_unwind;
#[cfg(not(reifydb_dst))]
use std::thread::yield_now;
use std::{env, sync::mpsc::Receiver};

#[cfg(reifydb_dst)]
use reifydb_runtime::actor::system::dst::StepResult;
use reifydb_runtime::{actor::system::ActorSystem, config::RuntimeConfig};
#[cfg(not(reifydb_dst))]
use reifydb_runtime::{context::clock::Clock, sync::waiter::WaiterHandle};
use reifydb_value::value::duration::Duration;

use crate::seed::{Seeds, resolve};

const WAIT_LIMIT: Duration = Duration::from_seconds_const(5);
#[cfg(not(reifydb_dst))]
const POLL_EVERY: Duration = Duration::from_milliseconds_const(1);
#[cfg(not(reifydb_dst))]
const LOOK_EVERY: Duration = Duration::from_milliseconds_const(10);
#[cfg(not(reifydb_dst))]
const MESSAGE_LIMIT: Duration = Duration::from_seconds_const(10);
#[cfg(not(reifydb_dst))]
const QUIET_FOR: Duration = Duration::from_milliseconds_const(200);
#[cfg(reifydb_dst)]
const STEP_LIMIT: u64 = 1_000_000;

pub enum Test {}

pub type TestRuntimeConfig = RuntimeConfig<Test>;

pub fn each_seed(name: &str, body: impl Fn(Seeds)) {
	for index in 0..iterations() {
		let seeds = resolve(name, index);
		println!(
			"{name}: seed {}, iteration {index}\n  replay: SEED={} with test {name}",
			seeds.workload, seeds.workload
		);
		body(seeds);
	}
}

#[cfg(reifydb_dst)]
pub fn runtime_config(seeds: Seeds) -> TestRuntimeConfig {
	TestRuntimeConfig::default().seeded(seeds.workload).schedule(seeds.schedule)
}

#[cfg(not(reifydb_dst))]
pub fn runtime_config(_seeds: Seeds) -> TestRuntimeConfig {
	TestRuntimeConfig::default()
}

pub trait ActorSystemExt {
	fn poll_until<T>(&self, probe: impl FnMut() -> Option<T>, timeout: impl Into<Duration>) -> Option<T>;

	fn spin_until<T>(&self, probe: impl FnMut() -> Option<T>, timeout: impl Into<Duration>) -> Option<T>;

	fn idle_for(&self, window: impl Into<Duration>);

	fn idle_for_advancing(&self, window: impl Into<Duration>, step: Duration);

	fn await_until<T>(&self, what: &str, probe: impl FnMut() -> Option<T>) -> T;

	fn await_until_advancing<T>(&self, what: &str, probe: impl FnMut() -> Option<T>, step: Duration) -> T;

	#[cfg(reifydb_dst)]
	fn step_until<T>(&self, what: &str, probe: impl FnMut() -> Option<T>) -> T;

	fn await_message<T>(&self, receiver: &Receiver<T>, what: &str) -> T;

	fn no_message<T>(&self, receiver: &Receiver<T>) -> bool;
}

#[cfg(reifydb_dst)]
impl ActorSystemExt for ActorSystem {
	fn poll_until<T>(&self, mut probe: impl FnMut() -> Option<T>, _timeout: impl Into<Duration>) -> Option<T> {
		self.run_until_idle_or_panic();
		probe()
	}

	fn spin_until<T>(&self, mut probe: impl FnMut() -> Option<T>, _timeout: impl Into<Duration>) -> Option<T> {
		loop {
			if let Some(value) = probe() {
				return Some(value);
			}
			match self.step() {
				StepResult::Processed {
					..
				}
				| StepResult::Stopped {
					..
				} => {}
				StepResult::Panicked {
					payload,
					..
				} => resume_unwind(payload),
				StepResult::Idle => return None,
			}
		}
	}

	fn idle_for(&self, _window: impl Into<Duration>) {
		self.run_until_idle_or_panic();
	}

	fn idle_for_advancing(&self, window: impl Into<Duration>, step: Duration) {
		let end = self.clock().now() + window.into();
		self.run_until_idle_or_panic();
		while self.clock().now() < end {
			self.advance_time(step);
			self.run_until_idle_or_panic();
		}
	}

	fn await_until<T>(&self, what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
		self.run_until_idle_or_panic();
		probe().unwrap_or_else(|| panic!("{what}: not true once every actor was idle"))
	}

	fn await_until_advancing<T>(&self, what: &str, mut probe: impl FnMut() -> Option<T>, step: Duration) -> T {
		let deadline = self.clock().now() + WAIT_LIMIT;
		loop {
			if let Some(value) = probe() {
				return value;
			}
			if self.clock().now() >= deadline {
				panic!(
					"{what}: not true within {} seconds of simulated time",
					WAIT_LIMIT.to_std().as_secs()
				);
			}
			self.run_until_idle_or_panic();
			self.advance_time(step);
			self.run_until_idle_or_panic();
		}
	}

	fn step_until<T>(&self, what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
		let mut steps = 0;
		loop {
			if let Some(value) = probe() {
				return value;
			}
			if steps >= STEP_LIMIT {
				panic!("{what}: not true within {STEP_LIMIT} steps");
			}
			steps += 1;
			match self.step() {
				StepResult::Processed {
					..
				}
				| StepResult::Stopped {
					..
				} => {}
				StepResult::Panicked {
					payload,
					..
				} => resume_unwind(payload),
				StepResult::Idle => panic!("{what}: not true once every actor was idle"),
			}
		}
	}

	fn await_message<T>(&self, receiver: &Receiver<T>, what: &str) -> T {
		self.run_until_idle_or_panic();
		receiver.try_recv().unwrap_or_else(|err| panic!("{what}: {err} once every actor was idle"))
	}

	fn no_message<T>(&self, receiver: &Receiver<T>) -> bool {
		self.run_until_idle_or_panic();
		receiver.try_recv().is_err()
	}
}

#[cfg(not(reifydb_dst))]
impl ActorSystemExt for ActorSystem {
	fn poll_until<T>(&self, mut probe: impl FnMut() -> Option<T>, timeout: impl Into<Duration>) -> Option<T> {
		let clock = Clock::Real;
		let pause = WaiterHandle::on_clock(clock.clone());
		let deadline = clock.instant() + timeout.into();
		loop {
			if let Some(value) = probe() {
				return Some(value);
			}
			if clock.instant() >= deadline {
				return None;
			}
			pause.wait_timeout(LOOK_EVERY);
		}
	}

	fn spin_until<T>(&self, mut probe: impl FnMut() -> Option<T>, timeout: impl Into<Duration>) -> Option<T> {
		let deadline = Clock::Real.instant() + timeout.into();
		loop {
			if let Some(value) = probe() {
				return Some(value);
			}
			if Clock::Real.instant() >= deadline {
				return None;
			}
			yield_now();
		}
	}

	fn idle_for(&self, window: impl Into<Duration>) {
		WaiterHandle::on_clock(Clock::Real).wait_timeout(window.into());
	}

	fn idle_for_advancing(&self, window: impl Into<Duration>, _step: Duration) {
		self.idle_for(window);
	}

	fn await_until<T>(&self, what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
		let clock = Clock::Real;
		let pause = WaiterHandle::on_clock(clock.clone());
		let deadline = clock.instant() + WAIT_LIMIT;
		loop {
			if let Some(value) = probe() {
				return value;
			}
			if clock.instant() >= deadline {
				panic!("{what}: not true within {} seconds", WAIT_LIMIT.to_std().as_secs());
			}
			pause.wait_timeout(POLL_EVERY);
		}
	}

	fn await_until_advancing<T>(&self, what: &str, probe: impl FnMut() -> Option<T>, _step: Duration) -> T {
		self.await_until(what, probe)
	}

	fn await_message<T>(&self, receiver: &Receiver<T>, what: &str) -> T {
		receiver.recv_timeout(MESSAGE_LIMIT.to_std()).unwrap_or_else(|err| panic!("{what}: {err}"))
	}

	fn no_message<T>(&self, receiver: &Receiver<T>) -> bool {
		receiver.recv_timeout(QUIET_FOR.to_std()).is_err()
	}
}

fn iterations() -> u64 {
	let Ok(raw) = env::var("ITERATIONS") else {
		return 1;
	};
	match raw.trim().parse::<u64>() {
		Ok(count) if count > 0 => count,
		_ => panic!("ITERATIONS must be a positive integer, got '{raw}'"),
	}
}
