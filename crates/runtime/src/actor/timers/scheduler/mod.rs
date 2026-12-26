// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![allow(clippy::disallowed_methods)]
#![allow(clippy::disallowed_types)]

use std::{
	cmp::Ordering as CmpOrdering,
	collections::BinaryHeap,
	fmt,
	ops::ControlFlow,
	sync::{
		Arc, Weak,
		atomic::{AtomicBool, Ordering},
	},
	thread::{self, JoinHandle},
	time::{Duration, Instant},
};

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, unbounded};
use reifydb_value::reifydb_assertions;

use super::{Repeat, TimerHandle, next_timer_id, repeat_interval};
use crate::{
	actor::context::CancellationToken,
	context::{
		clock::{Clock, MockClock, TimerWake},
		spawner::TaskError,
	},
	sync::mutex::Mutex,
};

struct TimerEntry {
	id: u64,

	deadline: Instant,

	kind: TimerKind,

	cancelled: Arc<AtomicBool>,

	scope: CancellationToken,
}

enum TimerKind {
	Once {
		callback: Box<dyn FnOnce() + Send>,
	},

	Repeat {
		callback: Arc<dyn Fn() -> Repeat + Send + Sync>,
		interval: Duration,
	},
}

impl Eq for TimerEntry {}

impl PartialEq for TimerEntry {
	fn eq(&self, other: &Self) -> bool {
		self.deadline == other.deadline && self.id == other.id
	}
}

impl Ord for TimerEntry {
	fn cmp(&self, other: &Self) -> CmpOrdering {
		other.deadline.cmp(&self.deadline).then_with(|| other.id.cmp(&self.id))
	}
}

impl PartialOrd for TimerEntry {
	fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
		Some(self.cmp(other))
	}
}

enum SchedulerCommand {
	ScheduleOnce {
		id: u64,
		deadline: Instant,
		callback: Box<dyn FnOnce() + Send>,
		cancelled: Arc<AtomicBool>,
		scope: CancellationToken,
	},

	ScheduleRepeat {
		id: u64,
		deadline: Instant,
		interval: Duration,
		callback: Arc<dyn Fn() -> Repeat + Send + Sync>,
		cancelled: Arc<AtomicBool>,
		scope: CancellationToken,
	},

	Purge,

	Shutdown,
}

pub struct SchedulerHandle {
	command_tx: Sender<SchedulerCommand>,
	join_handle: Mutex<Option<JoinHandle<()>>>,
	scope: CancellationToken,
	owns_scope: bool,
	clock: Clock,
}

struct MockOnce {
	callback: Mutex<Option<Box<dyn FnOnce() + Send>>>,
	cancelled: Arc<AtomicBool>,
	scope: CancellationToken,
}

impl fmt::Debug for MockOnce {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("MockOnce")
	}
}

impl TimerWake for MockOnce {
	fn is_cancelled(&self) -> bool {
		self.cancelled.load(Ordering::SeqCst) || self.scope.is_cancelled()
	}

	fn wake(&self) {
		if self.is_cancelled() {
			return;
		}
		if let Some(callback) = self.callback.lock().take() {
			callback();
		}
	}
}

struct MockRepeat {
	clock: MockClock,
	interval_nanos: u64,
	callback: Arc<dyn Fn() -> Repeat + Send + Sync>,
	cancelled: Arc<AtomicBool>,
	scope: CancellationToken,
	me: Mutex<Weak<MockRepeat>>,
}

impl fmt::Debug for MockRepeat {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("MockRepeat")
	}
}

impl TimerWake for MockRepeat {
	fn is_cancelled(&self) -> bool {
		self.cancelled.load(Ordering::SeqCst) || self.scope.is_cancelled()
	}

	fn wake(&self) {
		if self.is_cancelled() {
			return;
		}
		if (self.callback)() == Repeat::Cancel {
			self.cancelled.store(true, Ordering::SeqCst);
			return;
		}
		let next = mock_now(&self.clock) + self.interval_nanos;
		if let Some(me) = self.me.lock().upgrade() {
			self.clock.register_timer(next, me);
		}
	}
}

fn mock_now(clock: &MockClock) -> u64 {
	u64::try_from(clock.now().to_nanos()).expect("mock clock is never before the Unix epoch")
}

impl SchedulerHandle {
	#[cfg(not(reifydb_loom))]
	pub(crate) fn without_thread(clock: MockClock) -> Self {
		let (command_tx, _) = unbounded();
		Self {
			command_tx,
			join_handle: Mutex::new(None),
			scope: CancellationToken::new(),
			owns_scope: true,
			clock: Clock::Mock(clock),
		}
	}

	pub fn new(clock: Clock) -> Self {
		let (command_tx, command_rx) = unbounded();

		let join_handle = thread::Builder::new()
			.name("timer-scheduler".to_string())
			.spawn(move || {
				scheduler_loop(command_rx);
			})
			.expect("failed to spawn timer scheduler thread");

		Self {
			command_tx,
			join_handle: Mutex::new(Some(join_handle)),
			scope: CancellationToken::new(),
			owns_scope: true,
			clock,
		}
	}

	pub fn schedule_once<F>(&self, delay: Duration, callback: F) -> Result<TimerHandle, TaskError>
	where
		F: FnOnce() + Send + 'static,
	{
		self.schedule_once_as(TimerHandle::new(next_timer_id()), delay, callback)
	}

	pub(crate) fn schedule_once_as<F>(
		&self,
		handle: TimerHandle,
		delay: Duration,
		callback: F,
	) -> Result<TimerHandle, TaskError>
	where
		F: FnOnce() + Send + 'static,
	{
		let id = handle.id();
		let cancelled = handle.cancelled_flag();

		if let Clock::Mock(clock) = &self.clock {
			let deadline = mock_now(clock) + delay.as_nanos() as u64;
			clock.register_timer(
				deadline,
				Arc::new(MockOnce {
					callback: Mutex::new(Some(Box::new(callback))),
					cancelled,
					scope: self.scope.clone(),
				}),
			);
			return Ok(handle);
		}

		self.command_tx
			.send(SchedulerCommand::ScheduleOnce {
				id,
				deadline: Instant::now() + delay,
				callback: Box::new(callback),
				cancelled,
				scope: self.scope.clone(),
			})
			.map_err(|_| TaskError::Shutdown)?;

		Ok(handle)
	}

	pub fn schedule_repeat<F>(&self, interval: Duration, callback: F) -> Result<TimerHandle, TaskError>
	where
		F: Fn() -> Repeat + Send + Sync + 'static,
	{
		let interval = repeat_interval(interval);
		let id = next_timer_id();
		let handle = TimerHandle::new(id);
		let cancelled = handle.cancelled_flag();

		if let Clock::Mock(clock) = &self.clock {
			let interval_nanos = interval.as_nanos() as u64;
			let deadline = mock_now(clock) + interval_nanos;
			let timer = Arc::new(MockRepeat {
				clock: clock.clone(),
				interval_nanos,
				callback: Arc::new(callback),
				cancelled,
				scope: self.scope.clone(),
				me: Mutex::new(Weak::new()),
			});
			*timer.me.lock() = Arc::downgrade(&timer);
			clock.register_timer(deadline, timer);
			return Ok(handle);
		}

		self.command_tx
			.send(SchedulerCommand::ScheduleRepeat {
				id,
				deadline: Instant::now() + interval,
				interval,
				callback: Arc::new(callback),
				cancelled,
				scope: self.scope.clone(),
			})
			.map_err(|_| TaskError::Shutdown)?;

		Ok(handle)
	}

	pub fn shared(&self, scope: CancellationToken, clock: Clock) -> Self {
		Self {
			command_tx: self.command_tx.clone(),
			join_handle: Mutex::new(None),
			scope,
			owns_scope: false,
			clock,
		}
	}

	pub fn shutdown(&self) {
		if let Clock::Mock(clock) = &self.clock {
			if self.owns_scope {
				self.scope.cancel();
			}
			clock.drop_cancelled_timers();
		}
		let Some(handle) = self.join_handle.lock().take() else {
			let _ = self.command_tx.send(SchedulerCommand::Purge);
			return;
		};

		let _ = self.command_tx.send(SchedulerCommand::Shutdown);

		if handle.thread().id() == thread::current().id() {
			return;
		}

		let _ = handle.join();
	}
}

impl Drop for SchedulerHandle {
	fn drop(&mut self) {
		self.shutdown();
	}
}

fn scheduler_loop(command_rx: Receiver<SchedulerCommand>) {
	let mut heap: BinaryHeap<TimerEntry> = BinaryHeap::new();

	loop {
		let command = match next_command(&command_rx, &heap) {
			ControlFlow::Break(()) => return,
			ControlFlow::Continue(command) => command,
		};

		if let Some(cmd) = command {
			match apply_command(cmd, &mut heap) {
				ControlFlow::Break(()) => return,
				ControlFlow::Continue(()) => {}
			}
		}

		drain_due_timers(&mut heap);
	}
}

#[inline]
fn next_command(
	command_rx: &Receiver<SchedulerCommand>,
	heap: &BinaryHeap<TimerEntry>,
) -> ControlFlow<(), Option<SchedulerCommand>> {
	let timeout = heap.peek().map(|entry| {
		let now = Instant::now();
		if entry.deadline <= now {
			Duration::ZERO
		} else {
			entry.deadline.duration_since(now)
		}
	});

	match timeout {
		Some(Duration::ZERO) => ControlFlow::Continue(command_rx.try_recv().ok()),
		Some(dur) => match command_rx.recv_timeout(dur) {
			Ok(cmd) => ControlFlow::Continue(Some(cmd)),
			Err(RecvTimeoutError::Timeout) => ControlFlow::Continue(None),
			Err(RecvTimeoutError::Disconnected) => ControlFlow::Break(()),
		},
		None => match command_rx.recv() {
			Ok(cmd) => ControlFlow::Continue(Some(cmd)),
			Err(_) => ControlFlow::Break(()),
		},
	}
}

#[inline]
fn apply_command(cmd: SchedulerCommand, heap: &mut BinaryHeap<TimerEntry>) -> ControlFlow<(), ()> {
	match cmd {
		SchedulerCommand::ScheduleOnce {
			id,
			deadline,
			callback,
			cancelled,
			scope,
		} => {
			heap.push(TimerEntry {
				id,
				deadline,
				kind: TimerKind::Once {
					callback,
				},
				cancelled,
				scope,
			});
			ControlFlow::Continue(())
		}
		SchedulerCommand::ScheduleRepeat {
			id,
			deadline,
			interval,
			callback,
			cancelled,
			scope,
		} => {
			heap.push(TimerEntry {
				id,
				deadline,
				kind: TimerKind::Repeat {
					callback,
					interval,
				},
				cancelled,
				scope,
			});
			ControlFlow::Continue(())
		}
		SchedulerCommand::Purge => {
			heap.retain(|entry| !entry.scope.is_cancelled());
			ControlFlow::Continue(())
		}
		SchedulerCommand::Shutdown => ControlFlow::Break(()),
	}
}

#[inline]
fn drain_due_timers(heap: &mut BinaryHeap<TimerEntry>) {
	let now = Instant::now();
	while let Some(entry) = heap.peek() {
		if entry.deadline > now {
			break;
		}

		reifydb_assertions! {
			let peeked = heap.peek().is_some();
			assert!(
				peeked,
				"timer heap.pop() relies on the immediately-preceding peek seeing a due entry; \
				 an empty heap here would unwrap None and panic the scheduler thread, killing every timer"
			);
		}
		let entry = heap.pop().unwrap();

		if entry.cancelled.load(Ordering::SeqCst) {
			continue;
		}

		match entry.kind {
			TimerKind::Once {
				callback,
			} => {
				callback();
			}
			TimerKind::Repeat {
				callback,
				interval,
			} => {
				if callback() == Repeat::Cancel {
					entry.cancelled.store(true, Ordering::SeqCst);
				}

				if !entry.cancelled.load(Ordering::SeqCst) {
					heap.push(TimerEntry {
						id: entry.id,
						deadline: now + interval,
						kind: TimerKind::Repeat {
							callback,
							interval,
						},
						cancelled: entry.cancelled,
						scope: entry.scope,
					});
				}
			}
		}
	}
}

#[cfg(test)]
mod tests;
