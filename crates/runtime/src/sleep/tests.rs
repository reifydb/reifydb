// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	task::{Context, Poll, Waker},
	time::Duration,
};

#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)))]
use super::SchedulerSleeper;
use super::{ClockSleeper, Sleep, Sleeper};
#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)))]
use crate::actor::system::ActorSystem;
use crate::context::{
	clock::{Clock, MockClock},
	spawner::TaskError,
};

fn poll(sleep: &mut Sleep) -> Poll<Result<(), TaskError>> {
	sleep.as_mut().poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn a_clock_sleep_on_a_mock_clock_ends_only_once_the_driver_advances_past_the_deadline() {
	// The sleeper must never move the mock clock itself, otherwise test time would jump behind the test's back.
	let mock = MockClock::from_millis(1000);
	let mut sleep = ClockSleeper::new(Clock::Mock(mock.clone()))
		.sleep(Duration::from_millis(50))
		.expect("a running clock sleeps");
	assert_eq!(poll(&mut sleep), Poll::Pending);
	assert_eq!(poll(&mut sleep), Poll::Pending);
	mock.advance_millis(49);
	assert_eq!(poll(&mut sleep), Poll::Pending);
	mock.advance_millis(1);
	assert_eq!(poll(&mut sleep), Poll::Ready(Ok(())));
	assert_eq!(mock.now().to_nanos(), 1_050_000_000);
}

#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)))]
#[test]
fn a_scheduler_sleep_on_a_mock_clock_ends_only_once_the_driver_advances_past_the_deadline() {
	// A scheduler sleep that fired on real time would make mock-clock tests depend on wall time.
	let mock = MockClock::from_millis(1000);
	let system = ActorSystem::testing(Clock::Mock(mock.clone()));
	let mut sleep =
		SchedulerSleeper::new(&system).sleep(Duration::from_millis(50)).expect("a running scheduler sleeps");
	assert_eq!(poll(&mut sleep), Poll::Pending);
	mock.advance_millis(49);
	assert_eq!(poll(&mut sleep), Poll::Pending);
	mock.advance_millis(1);
	assert_eq!(poll(&mut sleep), Poll::Ready(Ok(())));
}
