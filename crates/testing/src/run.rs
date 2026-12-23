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

#[cfg(reifydb_dst)]
pub fn await_until<T>(system: &ActorSystem, what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
	system.run_until_idle_or_panic();
	probe().unwrap_or_else(|| panic!("{what}: not true once every actor was idle"))
}

#[cfg(not(reifydb_dst))]
pub fn await_until<T>(_system: &ActorSystem, what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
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

#[cfg(reifydb_dst)]
pub fn await_message<T>(system: &ActorSystem, receiver: &Receiver<T>, what: &str) -> T {
	system.run_until_idle_or_panic();
	receiver.try_recv().unwrap_or_else(|err| panic!("{what}: {err} once every actor was idle"))
}

#[cfg(not(reifydb_dst))]
pub fn await_message<T>(_system: &ActorSystem, receiver: &Receiver<T>, what: &str) -> T {
	receiver.recv_timeout(MESSAGE_LIMIT.to_std()).unwrap_or_else(|err| panic!("{what}: {err}"))
}

#[cfg(reifydb_dst)]
pub fn no_message<T>(system: &ActorSystem, receiver: &Receiver<T>) -> bool {
	system.run_until_idle_or_panic();
	receiver.try_recv().is_err()
}

#[cfg(not(reifydb_dst))]
pub fn no_message<T>(_system: &ActorSystem, receiver: &Receiver<T>) -> bool {
	receiver.recv_timeout(QUIET_FOR.to_std()).is_err()
}

#[cfg(reifydb_dst)]
pub fn poll_until<T>(system: &ActorSystem, _timeout: Duration, mut probe: impl FnMut() -> Option<T>) -> Option<T> {
	system.run_until_idle_or_panic();
	probe()
}

#[cfg(not(reifydb_dst))]
pub fn poll_until<T>(_system: &ActorSystem, timeout: Duration, mut probe: impl FnMut() -> Option<T>) -> Option<T> {
	let clock = Clock::Real;
	let pause = WaiterHandle::on_clock(clock.clone());
	let deadline = clock.instant() + timeout;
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

#[cfg(reifydb_dst)]
pub fn spin_until<T>(system: &ActorSystem, _timeout: Duration, mut probe: impl FnMut() -> Option<T>) -> Option<T> {
	loop {
		if let Some(value) = probe() {
			return Some(value);
		}
		match system.step() {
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

#[cfg(not(reifydb_dst))]
pub fn spin_until<T>(_system: &ActorSystem, timeout: Duration, mut probe: impl FnMut() -> Option<T>) -> Option<T> {
	let deadline = Clock::Real.instant() + timeout;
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

#[cfg(reifydb_dst)]
pub fn settle(system: &ActorSystem, _window: Duration) {
	system.run_until_idle_or_panic();
}

#[cfg(not(reifydb_dst))]
pub fn settle(_system: &ActorSystem, window: Duration) {
	WaiterHandle::on_clock(Clock::Real).wait_timeout(window);
}

#[cfg(reifydb_dst)]
pub fn settle_advancing(system: &ActorSystem, step: Duration, window: Duration) {
	let end = system.clock().now() + window;
	system.run_until_idle_or_panic();
	while system.clock().now() < end {
		system.advance_time(step);
		system.run_until_idle_or_panic();
	}
}

#[cfg(not(reifydb_dst))]
pub fn settle_advancing(system: &ActorSystem, _step: Duration, window: Duration) {
	settle(system, window);
}

#[cfg(reifydb_dst)]
pub fn step_until<T>(system: &ActorSystem, what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
	let mut steps = 0;
	loop {
		if let Some(value) = probe() {
			return value;
		}
		if steps >= STEP_LIMIT {
			panic!("{what}: not true within {STEP_LIMIT} steps");
		}
		steps += 1;
		match system.step() {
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

#[cfg(reifydb_dst)]
pub fn await_until_advancing<T>(
	system: &ActorSystem,
	step: Duration,
	what: &str,
	mut probe: impl FnMut() -> Option<T>,
) -> T {
	let deadline = system.clock().now() + WAIT_LIMIT;
	loop {
		if let Some(value) = probe() {
			return value;
		}
		if system.clock().now() >= deadline {
			panic!("{what}: not true within {} seconds of simulated time", WAIT_LIMIT.to_std().as_secs());
		}
		system.run_until_idle_or_panic();
		system.advance_time(step);
		system.run_until_idle_or_panic();
	}
}

#[cfg(not(reifydb_dst))]
pub fn await_until_advancing<T>(
	system: &ActorSystem,
	_step: Duration,
	what: &str,
	probe: impl FnMut() -> Option<T>,
) -> T {
	await_until(system, what, probe)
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
