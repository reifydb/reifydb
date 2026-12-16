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
use std::{
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	task::Waker,
};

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

pub type Sleep = Pin<Box<dyn Future<Output = ()> + Send>>;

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
	type Output = ();

	fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
		if self.clock.instant() >= self.deadline {
			return Poll::Ready(());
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
		let fire = wakeup.clone();
		self.scheduler.schedule_once(duration, move || fire.fire())?;
		Ok(Box::pin(TimerSleep(wakeup)))
	}
}

#[cfg(all(any(reifydb_target = "wasm", reifydb_target = "wasi"), not(reifydb_dst)))]
pub struct TimerSleeper;

#[cfg(all(reifydb_target = "wasm", not(reifydb_dst)))]
impl Sleeper for TimerSleeper {
	fn sleep(&self, duration: Duration) -> Result<Sleep, TaskError> {
		let wakeup = Arc::new(Wakeup::default());
		let fire = wakeup.clone();
		schedule_once(duration, move || fire.fire());
		Ok(Box::pin(TimerSleep(wakeup)))
	}
}

#[cfg(all(reifydb_target = "wasi", not(reifydb_dst)))]
impl Sleeper for TimerSleeper {
	fn sleep(&self, duration: Duration) -> Result<Sleep, TaskError> {
		let wakeup = Arc::new(Wakeup::default());
		let fire = wakeup.clone();
		schedule_once(duration, move || fire.fire());
		Ok(Box::pin(TimerSleep(wakeup)))
	}
}

#[cfg(any(
	all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)),
	all(any(reifydb_target = "wasm", reifydb_target = "wasi"), not(reifydb_dst))
))]
#[derive(Default)]
struct Wakeup {
	fired: AtomicBool,
	waker: Mutex<Option<Waker>>,
}

#[cfg(any(
	all(not(reifydb_single_threaded), not(reifydb_dst), not(reifydb_loom)),
	all(any(reifydb_target = "wasm", reifydb_target = "wasi"), not(reifydb_dst))
))]
impl Wakeup {
	fn fire(&self) {
		self.fired.store(true, Ordering::SeqCst);
		if let Some(waker) = self.waker.lock().take() {
			waker.wake();
		}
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
	type Output = ();

	fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
		if self.0.fired.load(Ordering::SeqCst) {
			return Poll::Ready(());
		}
		*self.0.waker.lock() = Some(cx.waker().clone());
		if self.0.fired.load(Ordering::SeqCst) {
			return Poll::Ready(());
		}
		Poll::Pending
	}
}

#[cfg(test)]
mod tests;
