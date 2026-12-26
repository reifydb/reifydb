// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::{Cell, RefCell},
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	time::Duration,
};

use super::{Repeat, TimerHandle, next_timer_id, repeat_interval};
use crate::{
	actor::mailbox::ActorRef,
	context::clock::{Clock, Instant},
};

struct TimerEntry {
	clock: Clock,
	fire_at: Instant,
	callback: Box<dyn FnOnce()>,
	cancelled: Arc<AtomicBool>,
}

thread_local! {
	static TIMER_QUEUE: RefCell<Vec<TimerEntry>> = RefCell::new(Vec::new());
	static DRAINING: Cell<bool> = const { Cell::new(false) };
}

pub fn schedule_once<F: FnOnce() + 'static>(clock: &Clock, delay: Duration, callback: F) {
	let fire_at = clock.instant() + delay;
	TIMER_QUEUE.with(|q| {
		q.borrow_mut().push(TimerEntry {
			clock: clock.clone(),
			fire_at,
			callback: Box::new(callback),
			cancelled: Arc::new(AtomicBool::new(false)),
		});
	});
}

pub fn schedule_once_fn<M: Send + 'static, F: FnOnce() -> M + Send + 'static>(
	clock: &Clock,
	actor_ref: ActorRef<M>,
	delay: Duration,
	factory: F,
) -> TimerHandle {
	let handle = TimerHandle::new(next_timer_id());
	let cancelled = handle.cancelled_flag();
	let fire_at = clock.instant() + delay;

	TIMER_QUEUE.with(|q| {
		q.borrow_mut().push(TimerEntry {
			clock: clock.clone(),
			fire_at,
			callback: Box::new(move || {
				let _ = actor_ref.send(factory());
			}),
			cancelled,
		});
	});

	handle
}

pub fn schedule_repeat_fn<M: Send + 'static, F: Fn() -> M + Send + 'static>(
	clock: &Clock,
	actor_ref: ActorRef<M>,
	interval: Duration,
	factory: F,
) -> TimerHandle {
	let handle = TimerHandle::new(next_timer_id());
	let cancelled = handle.cancelled_flag();

	enqueue_repeat_fn(clock.clone(), actor_ref, repeat_interval(interval), factory, cancelled);

	handle
}

fn enqueue_repeat_fn<M: Send + 'static, F: Fn() -> M + Send + 'static>(
	clock: Clock,
	actor_ref: ActorRef<M>,
	interval: Duration,
	factory: F,
	cancelled: Arc<AtomicBool>,
) {
	let fire_at = clock.instant() + interval;
	let cancelled_for_reschedule = cancelled.clone();

	let callback: Box<dyn FnOnce()> = Box::new({
		let actor_ref_clone = actor_ref.clone();
		let rearm_clock = clock.clone();
		move || {
			if Repeat::after_send(actor_ref.send(factory())).is_keep() {
				enqueue_repeat_fn(
					rearm_clock,
					actor_ref_clone,
					interval,
					factory,
					cancelled_for_reschedule,
				);
			}
		}
	});

	TIMER_QUEUE.with(|q| {
		q.borrow_mut().push(TimerEntry {
			clock,
			fire_at,
			callback,
			cancelled,
		});
	});
}

pub fn schedule_repeat<M: Send + Clone + 'static>(
	clock: &Clock,
	actor_ref: ActorRef<M>,
	interval: Duration,
	msg: M,
) -> TimerHandle {
	let handle = TimerHandle::new(next_timer_id());
	let cancelled = handle.cancelled_flag();

	enqueue_repeat(clock.clone(), actor_ref, repeat_interval(interval), msg, cancelled);

	handle
}

fn enqueue_repeat<M: Send + Clone + 'static>(
	clock: Clock,
	actor_ref: ActorRef<M>,
	interval: Duration,
	msg: M,
	cancelled: Arc<AtomicBool>,
) {
	let fire_at = clock.instant() + interval;
	let cancelled_for_reschedule = cancelled.clone();

	let callback: Box<dyn FnOnce()> = Box::new({
		let actor_ref_clone = actor_ref.clone();
		let msg_clone = msg.clone();
		let rearm_clock = clock.clone();
		move || {
			if actor_ref.send(msg).is_ok() {
				enqueue_repeat(
					rearm_clock,
					actor_ref_clone,
					interval,
					msg_clone,
					cancelled_for_reschedule,
				);
			}
		}
	});

	TIMER_QUEUE.with(|q| {
		q.borrow_mut().push(TimerEntry {
			clock,
			fire_at,
			callback,
			cancelled,
		});
	});
}

pub fn drain_due_timers() {
	if DRAINING.with(|d| d.get()) {
		return;
	}
	DRAINING.with(|d| d.set(true));

	loop {
		let entry = TIMER_QUEUE.with(|q| {
			let mut queue = q.borrow_mut();

			queue.retain(|e| !e.cancelled.load(Ordering::SeqCst));

			if let Some(idx) = queue.iter().position(|e| e.fire_at <= e.clock.instant()) {
				Some(queue.swap_remove(idx))
			} else {
				None
			}
		});

		match entry {
			Some(entry) => (entry.callback)(),
			None => break,
		}
	}

	DRAINING.with(|d| d.set(false));
}
