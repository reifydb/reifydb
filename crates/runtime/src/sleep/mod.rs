// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	future::Future,
	pin::Pin,
	task::{Context, Poll},
	time::Duration,
};
#[cfg(any(
	all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)),
	all(any(reifydb_target = "wasm", reifydb_target = "wasi"), not(reifydb_dst))
))]
use std::{sync::Arc, task::Waker};

#[cfg(all(reifydb_target = "wasi", not(reifydb_dst)))]
use crate::actor::timers::wasi::schedule_once;
#[cfg(all(reifydb_target = "wasm", not(reifydb_dst)))]
use crate::actor::timers::wasm::schedule_once;
#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)))]
use crate::actor::{system::ActorSystem, timers::scheduler::SchedulerHandle};
use crate::context::{
	clock::{Clock, Instant},
	spawner::TaskError,
};
#[cfg(any(
	all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)),
	all(any(reifydb_target = "wasm", reifydb_target = "wasi"), not(reifydb_dst))
))]
use crate::sync::mutex::Mutex;

pub type Sleep = Pin<Box<dyn Future<Output = Result<(), TaskError>> + Send>>;

pub trait Sleeper: Send + Sync {
	fn sleep(&self, duration: Duration) -> Result<Sleep, TaskError>;
}

pub struct ClockSleeper {
	clock: Clock,
}

impl ClockSleeper {
	pub fn new(clock: Clock) -> Self {
		Self {
			clock,
		}
	}
}

impl Sleeper for ClockSleeper {
	fn sleep(&self, duration: Duration) -> Result<Sleep, TaskError> {
		Ok(Box::pin(ClockSleep {
			deadline: self.clock.instant() + duration,
			clock: self.clock.clone(),
		}))
	}
}

struct ClockSleep {
	clock: Clock,
	deadline: Instant,
}

impl Future for ClockSleep {
	type Output = Result<(), TaskError>;

	fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
		if self.clock.instant() >= self.deadline {
			return Poll::Ready(Ok(()));
		}
		cx.waker().wake_by_ref();
		Poll::Pending
	}
}

#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)))]
pub struct SchedulerSleeper {
	scheduler: SchedulerHandle,
}

#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)))]
impl SchedulerSleeper {
	pub fn new(system: &ActorSystem) -> Self {
		Self {
			scheduler: system.scheduler().shared(system.cancellation_token(), system.clock().clone()),
		}
	}
}

#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)))]
impl Sleeper for SchedulerSleeper {
	fn sleep(&self, duration: Duration) -> Result<Sleep, TaskError> {
		let wakeup = Arc::new(Wakeup::default());
		let fire = Fire(wakeup.clone());
		self.scheduler.schedule_once(duration, move || fire.fire())?;
		Ok(Box::pin(TimerSleep(wakeup)))
	}
}

#[cfg(all(reifydb_target = "wasm", not(reifydb_dst)))]
pub struct TimerSleeper;

#[cfg(all(reifydb_target = "wasi", not(reifydb_dst)))]
pub struct TimerSleeper {
	clock: Clock,
}

#[cfg(all(reifydb_target = "wasi", not(reifydb_dst)))]
impl TimerSleeper {
	pub fn new(clock: Clock) -> Self {
		Self {
			clock,
		}
	}
}

#[cfg(all(reifydb_target = "wasm", not(reifydb_dst)))]
impl Sleeper for TimerSleeper {
	fn sleep(&self, duration: Duration) -> Result<Sleep, TaskError> {
		let wakeup = Arc::new(Wakeup::default());
		let fire = Fire(wakeup.clone());
		schedule_once(duration, move || fire.fire());
		Ok(Box::pin(TimerSleep(wakeup)))
	}
}

#[cfg(all(reifydb_target = "wasi", not(reifydb_dst)))]
impl Sleeper for TimerSleeper {
	fn sleep(&self, duration: Duration) -> Result<Sleep, TaskError> {
		let wakeup = Arc::new(Wakeup::default());
		let fire = Fire(wakeup.clone());
		schedule_once(&self.clock, duration, move || fire.fire());
		Ok(Box::pin(TimerSleep(wakeup)))
	}
}

#[cfg(any(
	all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)),
	all(any(reifydb_target = "wasm", reifydb_target = "wasi"), not(reifydb_dst))
))]
#[derive(Default)]
struct Wakeup(Mutex<WakeupState>);

#[cfg(any(
	all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)),
	all(any(reifydb_target = "wasm", reifydb_target = "wasi"), not(reifydb_dst))
))]
#[derive(Default)]
struct WakeupState {
	outcome: Option<Result<(), TaskError>>,
	waker: Option<Waker>,
}

#[cfg(any(
	all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)),
	all(any(reifydb_target = "wasm", reifydb_target = "wasi"), not(reifydb_dst))
))]
impl Wakeup {
	fn settle(&self, outcome: Result<(), TaskError>) {
		let mut state = self.0.lock();
		if state.outcome.is_some() {
			return;
		}
		state.outcome = Some(outcome);
		let waker = state.waker.take();
		drop(state);
		if let Some(waker) = waker {
			waker.wake();
		}
	}
}

#[cfg(any(
	all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)),
	all(any(reifydb_target = "wasm", reifydb_target = "wasi"), not(reifydb_dst))
))]
struct Fire(Arc<Wakeup>);

#[cfg(any(
	all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)),
	all(any(reifydb_target = "wasm", reifydb_target = "wasi"), not(reifydb_dst))
))]
impl Fire {
	fn fire(self) {
		self.0.settle(Ok(()));
	}
}

#[cfg(any(
	all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)),
	all(any(reifydb_target = "wasm", reifydb_target = "wasi"), not(reifydb_dst))
))]
impl Drop for Fire {
	fn drop(&mut self) {
		self.0.settle(Err(TaskError::Shutdown));
	}
}

#[cfg(any(
	all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)),
	all(any(reifydb_target = "wasm", reifydb_target = "wasi"), not(reifydb_dst))
))]
struct TimerSleep(Arc<Wakeup>);

#[cfg(any(
	all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)),
	all(any(reifydb_target = "wasm", reifydb_target = "wasi"), not(reifydb_dst))
))]
impl Future for TimerSleep {
	type Output = Result<(), TaskError>;

	fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
		let mut state = self.0.0.lock();
		if let Some(outcome) = state.outcome {
			return Poll::Ready(outcome);
		}
		state.waker = Some(cx.waker().clone());
		Poll::Pending
	}
}

#[cfg(test)]
mod tests;
