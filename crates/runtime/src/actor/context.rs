// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicBool, Ordering},
};
#[cfg(all(not(reifydb_single_threaded), not(reifydb_loom)))]
use std::{sync::Weak, time::Duration as StdDuration};

use reifydb_value::value::duration::Duration;

#[cfg(all(not(reifydb_single_threaded), not(reifydb_loom)))]
use crate::actor::timers::Repeat;
#[cfg(reifydb_dst)]
use crate::actor::timers::dst as dst_timers;
#[cfg(reifydb_target = "wasi")]
use crate::actor::timers::wasi::{schedule_once_fn, schedule_repeat, schedule_repeat_fn};
#[cfg(reifydb_target = "wasm")]
use crate::actor::timers::wasm::{schedule_once_fn, schedule_repeat, schedule_repeat_fn};
use crate::actor::{mailbox::ActorRef, system::ActorSystem, timers::TimerHandle};
#[cfg(all(not(reifydb_single_threaded), not(reifydb_loom)))]
use crate::{
	actor::{
		mailbox::SendError,
		timers::{next_timer_id, scheduler::SchedulerHandle},
	},
	context::spawner::TaskError,
};

#[cfg(all(not(reifydb_single_threaded), not(reifydb_loom)))]
const FULL_MAILBOX_RETRY: StdDuration = StdDuration::from_millis(10);

#[derive(Clone)]
pub struct CancellationToken {
	cancelled: Arc<AtomicBool>,
	parent: Option<Arc<AtomicBool>>,
}

impl CancellationToken {
	pub fn new() -> Self {
		Self {
			cancelled: Arc::new(AtomicBool::new(false)),
			parent: None,
		}
	}

	pub fn child_token(&self) -> Self {
		Self {
			cancelled: Arc::new(AtomicBool::new(false)),
			parent: Some(Arc::clone(&self.cancelled)),
		}
	}

	pub fn cancel(&self) {
		self.cancelled.store(true, Ordering::SeqCst);
	}

	pub fn is_cancelled(&self) -> bool {
		self.cancelled.load(Ordering::SeqCst) || self.parent.as_ref().is_some_and(|p| p.load(Ordering::SeqCst))
	}
}

impl Default for CancellationToken {
	fn default() -> Self {
		Self::new()
	}
}

pub struct Context<M> {
	self_ref: ActorRef<M>,
	system: ActorSystem,
	cancel: CancellationToken,
}

impl<M: Send + 'static> Context<M> {
	pub fn new(self_ref: ActorRef<M>, system: ActorSystem, cancel: CancellationToken) -> Self {
		Self {
			self_ref,
			system,
			cancel,
		}
	}

	pub fn self_ref(&self) -> ActorRef<M> {
		self.self_ref.clone()
	}

	pub fn system(&self) -> &ActorSystem {
		&self.system
	}

	pub fn is_cancelled(&self) -> bool {
		self.cancel.is_cancelled()
	}

	pub fn cancellation_token(&self) -> CancellationToken {
		self.cancel.clone()
	}
}

impl<M: Send + 'static> Context<M> {
	#[cfg(all(not(reifydb_single_threaded), not(reifydb_loom)))]
	pub fn schedule_once<F: FnOnce() -> M + Send + 'static>(
		&self,
		delay: impl Into<Duration>,
		factory: F,
	) -> TimerHandle {
		let delay = delay.into().to_std();
		let actor_ref = self.self_ref.clone();
		let scheduler = self.system.scheduler_weak();
		let handle = TimerHandle::new(next_timer_id());
		let timer = handle.clone();
		let scheduled = self
			.system
			.scheduler()
			.schedule_once_as(handle, delay, move || deliver_once(scheduler, timer, actor_ref, factory()));
		self.accepted_timer(scheduled)
	}

	#[cfg(all(not(reifydb_single_threaded), not(reifydb_loom)))]
	fn accepted_timer(&self, scheduled: Result<TimerHandle, TaskError>) -> TimerHandle {
		match scheduled {
			Ok(handle) => handle,
			Err(TaskError::Shutdown) if self.system.cancellation_token().is_cancelled() => {
				let handle = TimerHandle::new(next_timer_id());
				handle.cancel();
				handle
			}
			Err(error) => {
				panic!("actor timer refused by the scheduler of a running actor system: {error:?}")
			}
		}
	}

	#[cfg(all(reifydb_loom, not(reifydb_single_threaded)))]
	pub fn schedule_once<F: FnOnce() -> M + Send + 'static>(
		&self,
		_delay: impl Into<Duration>,
		_factory: F,
	) -> TimerHandle {
		panic!("actors never run under the loom backend, so no timer can fire")
	}

	#[cfg(all(reifydb_single_threaded, not(reifydb_dst)))]
	pub fn schedule_once<F: FnOnce() -> M + Send + 'static>(
		&self,
		delay: impl Into<Duration>,
		factory: F,
	) -> TimerHandle {
		let delay = delay.into().to_std();
		#[cfg(reifydb_target = "wasi")]
		{
			schedule_once_fn(self.system.clock(), self.self_ref.clone(), delay, factory)
		}
		#[cfg(reifydb_target = "wasm")]
		{
			schedule_once_fn(self.self_ref.clone(), delay, factory)
		}
	}

	#[cfg(reifydb_dst)]
	pub fn schedule_once<F: FnOnce() -> M + Send + 'static>(
		&self,
		delay: impl Into<Duration>,
		factory: F,
	) -> TimerHandle {
		let delay = delay.into().to_std();
		dst_timers::schedule_once_fn(
			self.system.timer_heap(),
			self.system.mock_clock(),
			self.self_ref.clone(),
			delay,
			factory,
		)
	}
}

#[cfg(all(not(reifydb_single_threaded), not(reifydb_loom)))]
fn deliver_once<M: Send + 'static>(
	scheduler: Weak<SchedulerHandle>,
	timer: TimerHandle,
	actor_ref: ActorRef<M>,
	msg: M,
) {
	let msg = match actor_ref.send(msg) {
		Ok(()) | Err(SendError::Closed(_)) => return,
		Err(SendError::Full(msg)) => msg,
	};
	let Some(live) = scheduler.upgrade() else {
		return;
	};
	let retry = timer.clone();
	match live.schedule_once_as(retry, FULL_MAILBOX_RETRY, move || deliver_once(scheduler, timer, actor_ref, msg)) {
		Ok(_) | Err(TaskError::Shutdown) => {}
	}
}

impl<M: Send + Sync + Clone + 'static> Context<M> {
	#[cfg(all(not(reifydb_single_threaded), not(reifydb_loom)))]
	pub fn schedule_repeat(&self, interval: impl Into<Duration>, msg: M) -> TimerHandle {
		let interval = interval.into().to_std();
		let actor_ref = self.self_ref.clone();
		let scheduled = self
			.system
			.scheduler()
			.schedule_repeat(interval, move || Repeat::after_send(actor_ref.send(msg.clone())));
		self.accepted_timer(scheduled)
	}

	#[cfg(all(reifydb_loom, not(reifydb_single_threaded)))]
	pub fn schedule_repeat(&self, _interval: impl Into<Duration>, _msg: M) -> TimerHandle {
		panic!("actors never run under the loom backend, so no timer can fire")
	}

	#[cfg(all(reifydb_single_threaded, not(reifydb_dst)))]
	pub fn schedule_repeat(&self, interval: impl Into<Duration>, msg: M) -> TimerHandle {
		let interval = interval.into().to_std();
		#[cfg(reifydb_target = "wasi")]
		{
			schedule_repeat(self.system.clock(), self.self_ref.clone(), interval, msg)
		}
		#[cfg(reifydb_target = "wasm")]
		{
			schedule_repeat(self.self_ref.clone(), interval, msg)
		}
	}

	#[cfg(reifydb_dst)]
	pub fn schedule_repeat(&self, interval: impl Into<Duration>, msg: M) -> TimerHandle {
		let interval = interval.into().to_std();
		dst_timers::schedule_repeat(
			self.system.timer_heap(),
			self.system.mock_clock(),
			self.self_ref.clone(),
			interval,
			msg,
		)
	}
}

impl<M: Send + 'static> Context<M> {
	#[cfg(all(not(reifydb_single_threaded), not(reifydb_loom)))]
	pub fn schedule_repeat_fn<F: Fn() -> M + Send + Sync + 'static>(
		&self,
		interval: impl Into<Duration>,
		factory: F,
	) -> TimerHandle {
		let interval = interval.into().to_std();
		let actor_ref = self.self_ref.clone();
		let scheduled = self
			.system
			.scheduler()
			.schedule_repeat(interval, move || Repeat::after_send(actor_ref.send(factory())));
		self.accepted_timer(scheduled)
	}

	#[cfg(all(reifydb_loom, not(reifydb_single_threaded)))]
	pub fn schedule_repeat_fn<F: Fn() -> M + Send + Sync + 'static>(
		&self,
		_interval: impl Into<Duration>,
		_factory: F,
	) -> TimerHandle {
		panic!("actors never run under the loom backend, so no timer can fire")
	}

	#[cfg(all(reifydb_single_threaded, not(reifydb_dst)))]
	pub fn schedule_repeat_fn<F: Fn() -> M + Send + Sync + 'static>(
		&self,
		interval: impl Into<Duration>,
		factory: F,
	) -> TimerHandle {
		let interval = interval.into().to_std();
		#[cfg(reifydb_target = "wasi")]
		{
			schedule_repeat_fn(self.system.clock(), self.self_ref.clone(), interval, factory)
		}
		#[cfg(reifydb_target = "wasm")]
		{
			schedule_repeat_fn(self.self_ref.clone(), interval, factory)
		}
	}

	#[cfg(reifydb_dst)]
	pub fn schedule_repeat_fn<F: Fn() -> M + Send + Sync + 'static>(
		&self,
		interval: impl Into<Duration>,
		factory: F,
	) -> TimerHandle {
		let interval = interval.into().to_std();
		dst_timers::schedule_repeat_fn(
			self.system.timer_heap(),
			self.system.mock_clock(),
			self.self_ref.clone(),
			interval,
			factory,
		)
	}

	#[cfg(not(all(reifydb_loom, not(reifydb_single_threaded))))]
	pub fn schedule_tick<F: Fn(i64) -> M + Send + Sync + 'static>(
		&self,
		interval: impl Into<Duration>,
		factory: F,
	) -> TimerHandle {
		let interval = interval.into().to_std();
		let actor_ref = self.self_ref.clone();
		let clock = self.system.clock().clone();

		#[cfg(not(reifydb_single_threaded))]
		{
			let scheduled = self.system.scheduler().schedule_repeat(interval, move || {
				let now = clock.now().to_nanos();
				Repeat::after_send(actor_ref.send(factory(now)))
			});
			self.accepted_timer(scheduled)
		}

		#[cfg(all(reifydb_target = "wasi", not(reifydb_dst)))]
		{
			schedule_repeat_fn(self.system.clock(), actor_ref, interval, move || {
				let now = clock.now().to_nanos();
				factory(now)
			})
		}

		#[cfg(all(reifydb_target = "wasm", not(reifydb_dst)))]
		{
			schedule_repeat_fn(actor_ref, interval, move || {
				let now = clock.now().to_nanos();
				factory(now)
			})
		}

		#[cfg(reifydb_dst)]
		{
			dst_timers::schedule_repeat_fn(
				self.system.timer_heap(),
				self.system.mock_clock(),
				actor_ref,
				interval,
				move || {
					let now = clock.now().to_nanos();
					factory(now)
				},
			)
		}
	}

	#[cfg(all(reifydb_loom, not(reifydb_single_threaded)))]
	pub fn schedule_tick<F: Fn(i64) -> M + Send + Sync + 'static>(
		&self,
		_interval: impl Into<Duration>,
		_factory: F,
	) -> TimerHandle {
		panic!("actors never run under the loom backend, so no timer can fire")
	}
}

impl<M> Clone for Context<M> {
	fn clone(&self) -> Self {
		Self {
			self_ref: self.self_ref.clone(),
			system: self.system.clone(),
			cancel: self.cancel.clone(),
		}
	}
}
