// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{atomic::AtomicUsize, mpsc};

use super::*;
use crate::sync::mutex::Mutex;

#[test]
fn test_schedule_once() {
	let scheduler = SchedulerHandle::new(Clock::Real);

	let (tx, rx) = mpsc::channel();
	scheduler
		.schedule_once(Duration::from_millis(10), move || {
			tx.send(()).unwrap();
		})
		.expect("the scheduler is running");

	rx.recv_timeout(Duration::from_secs(1)).unwrap();
	scheduler.shutdown();
}

#[test]
fn test_schedule_once_zero_delay() {
	let scheduler = SchedulerHandle::new(Clock::Real);

	let (tx, rx) = mpsc::channel();
	scheduler
		.schedule_once(Duration::ZERO, move || {
			tx.send(()).unwrap();
		})
		.expect("the scheduler is running");

	rx.recv_timeout(Duration::from_secs(1)).unwrap();
	scheduler.shutdown();
}

#[test]
fn test_schedule_repeat() {
	let scheduler = SchedulerHandle::new(Clock::Real);

	let counter = Arc::new(AtomicUsize::new(0));
	let counter_clone = counter.clone();

	let handle = scheduler
		.schedule_repeat(Duration::from_millis(10), move || {
			counter_clone.fetch_add(1, Ordering::SeqCst);
			Repeat::Keep
		})
		.expect("the scheduler is running");

	let deadline = Instant::now() + Duration::from_secs(5);
	while counter.load(Ordering::SeqCst) < 3 && Instant::now() < deadline {
		thread::sleep(Duration::from_millis(10));
	}
	handle.cancel();

	let count = counter.load(Ordering::SeqCst);
	assert!(count >= 3, "Expected at least 3 iterations, got {}", count);

	scheduler.shutdown();
}

#[test]
fn test_schedule_repeat_stops_on_cancel() {
	let scheduler = SchedulerHandle::new(Clock::Real);

	let counter = Arc::new(AtomicUsize::new(0));
	let counter_clone = counter.clone();

	scheduler
		.schedule_repeat(Duration::from_millis(10), move || {
			let count = counter_clone.fetch_add(1, Ordering::SeqCst);

			match count < 3 {
				true => Repeat::Keep,
				false => Repeat::Cancel,
			}
		})
		.expect("the scheduler is running");

	thread::sleep(Duration::from_millis(100));

	let count = counter.load(Ordering::SeqCst);
	assert!(count <= 4, "Expected at most 4 iterations, got {}", count);

	scheduler.shutdown();
}

#[test]
fn test_cancel_before_fire() {
	let scheduler = SchedulerHandle::new(Clock::Real);

	let (tx, rx) = mpsc::channel();
	let handle = scheduler
		.schedule_once(Duration::from_millis(50), move || {
			tx.send(()).unwrap();
		})
		.expect("the scheduler is running");

	handle.cancel();

	assert!(rx.recv_timeout(Duration::from_millis(100)).is_err());

	scheduler.shutdown();
}

#[test]
fn test_multiple_timers() {
	let scheduler = SchedulerHandle::new(Clock::Real);

	let results = Arc::new(Mutex::new(Vec::new()));

	for i in 0..5 {
		let results_clone = results.clone();

		let delay = Duration::from_millis((5 - i) * 10);
		scheduler
			.schedule_once(delay, move || {
				results_clone.lock().push(i);
			})
			.expect("the scheduler is running");
	}

	thread::sleep(Duration::from_millis(100));

	let results = results.lock();
	assert_eq!(*results, vec![4, 3, 2, 1, 0]);

	scheduler.shutdown();
}

#[test]
fn test_callback_runs_on_scheduler_thread() {
	let scheduler = SchedulerHandle::new(Clock::Real);

	let (tx, rx) = mpsc::channel();
	scheduler
		.schedule_once(Duration::from_millis(5), move || {
			let name = thread::current().name().map(|n| n.to_string());
			tx.send(name).unwrap();
		})
		.expect("the scheduler is running");

	let name = rx.recv_timeout(Duration::from_secs(1)).unwrap();
	assert_eq!(name.as_deref(), Some("timer-scheduler"));
	scheduler.shutdown();
}

#[test]
fn a_scope_shutdown_drops_its_timers_at_once_not_at_their_deadline() {
	let scheduler = SchedulerHandle::new(Clock::Real);
	let scope = CancellationToken::new();
	let scoped = scheduler.shared(scope.clone(), Clock::Real);

	let stopped = Arc::new(());
	let in_stopped = Arc::clone(&stopped);
	scoped.schedule_repeat(Duration::from_secs(3600), move || {
		let _ = &in_stopped;
		Repeat::Keep
	})
	.expect("the scheduler is running");
	let live = Arc::new(());
	let in_live = Arc::clone(&live);
	scheduler
		.schedule_repeat(Duration::from_secs(3600), move || {
			let _ = &in_live;
			Repeat::Keep
		})
		.expect("the scheduler is running");

	scope.cancel();
	scoped.shutdown();

	let deadline = Instant::now() + Duration::from_secs(1);
	while Arc::strong_count(&stopped) > 1 && Instant::now() < deadline {
		thread::sleep(Duration::from_millis(1));
	}
	assert_eq!(Arc::strong_count(&stopped), 1, "a cancelled scope's timer must leave the heap on shutdown");
	assert_eq!(Arc::strong_count(&live), 2, "a timer outside the cancelled scope must stay armed");
	scheduler.shutdown();
}

#[test]
fn test_reentrant_schedule_from_callback() {
	let scheduler = SchedulerHandle::new(Clock::Real);
	let shared = scheduler.shared(CancellationToken::new(), Clock::Real);

	let (tx, rx) = mpsc::channel();
	scheduler
		.schedule_once(Duration::from_millis(5), move || {
			shared.schedule_once(Duration::from_millis(5), move || {
				tx.send(()).unwrap();
			})
			.expect("the scheduler is running");
		})
		.expect("the scheduler is running");

	rx.recv_timeout(Duration::from_secs(1)).unwrap();
	scheduler.shutdown();
}

#[test]
fn test_drop_from_callback_detaches_instead_of_self_joining() {
	let owner = Arc::new(Mutex::new(Some(SchedulerHandle::new(Clock::Real))));
	let (tx, rx) = mpsc::channel();

	let callback_owner = Arc::clone(&owner);
	owner.lock()
		.as_ref()
		.unwrap()
		.schedule_once(Duration::from_millis(5), move || {
			callback_owner.lock().take();
			tx.send(()).unwrap();
		})
		.expect("the scheduler is running");

	rx.recv_timeout(Duration::from_secs(1)).unwrap();
	assert!(owner.lock().is_none());
}

#[test]
fn a_repeat_after_the_scheduler_stopped_is_refused() {
	// A repeat the stopped scheduler accepted silently would never tick and nobody would learn why.
	let scheduler = SchedulerHandle::new(Clock::Real);
	scheduler.shutdown();
	let refused = scheduler.schedule_repeat(Duration::from_millis(10), || Repeat::Keep);
	assert_eq!(refused.err(), Some(TaskError::Shutdown));
}
