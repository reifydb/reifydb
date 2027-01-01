// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![allow(clippy::disallowed_types)]

use std::{mem, sync::Arc, thread};

use crossbeam_channel::{Receiver, Sender, select, unbounded};

#[cfg(not(reifydb_loom))]
use crate::pool::{
	actor_pool::{Pin, Runnable, Schedule, WorkerGroup},
	manual::ManualQueue,
};
use crate::{
	context::spawner::TaskError,
	pool::WORKER_STACK_BYTES,
	sync::{mutex::Mutex, rwlock::RwLock},
};

pub(crate) enum TaskItem {
	Job(Box<dyn FnOnce() + Send + 'static>),
	#[cfg(not(reifydb_loom))]
	Actor(Arc<dyn Runnable>),
}

pub(crate) struct TaskQueue {
	tx: Sender<TaskItem>,
	closed: RwLock<bool>,
}

impl TaskQueue {
	pub(crate) fn send(&self, item: TaskItem) -> Result<(), TaskItem> {
		let closed = self.closed.read();
		if *closed {
			return Err(item);
		}
		self.tx.send(item).map_err(|refused| refused.into_inner())
	}

	fn close(&self) -> bool {
		let mut closed = self.closed.write();
		!mem::replace(&mut *closed, true)
	}
}

#[cfg(not(reifydb_loom))]
struct SharedJob(Mutex<Option<Box<dyn FnOnce() + Send + 'static>>>);

#[cfg(not(reifydb_loom))]
impl Runnable for SharedJob {
	fn run(self: Arc<Self>) {
		let job = self.0.lock().take();
		if let Some(job) = job {
			job();
		}
	}

	fn abandon(self: Arc<Self>) {}
}

pub(crate) struct TaskPool {
	queue: Arc<TaskQueue>,
	shutdown_tx: Mutex<Option<Sender<()>>>,
	joins: Mutex<Vec<thread::JoinHandle<()>>>,
	threads: usize,
	#[cfg(not(reifydb_loom))]
	manual: Option<Arc<ManualQueue>>,
	#[cfg(not(reifydb_loom))]
	shared: Option<Pin>,
}

impl TaskPool {
	#[cfg(not(reifydb_loom))]
	pub(crate) fn shared(threads: usize, workers: &WorkerGroup) -> Self {
		let (tx, _) = unbounded::<TaskItem>();
		Self {
			queue: Arc::new(TaskQueue {
				tx,
				closed: RwLock::new(false),
			}),
			shutdown_tx: Mutex::new(None),
			joins: Mutex::new(Vec::new()),
			threads,
			manual: None,
			shared: Some(workers.assign()),
		}
	}

	#[cfg(not(reifydb_loom))]
	pub(crate) fn manual(queue: Arc<ManualQueue>) -> Self {
		let (tx, _) = unbounded::<TaskItem>();
		Self {
			queue: Arc::new(TaskQueue {
				tx,
				closed: RwLock::new(false),
			}),
			shutdown_tx: Mutex::new(None),
			joins: Mutex::new(Vec::new()),
			threads: 1,
			manual: Some(queue),
			shared: None,
		}
	}

	#[cfg(not(reifydb_loom))]
	pub(crate) fn schedule(&self) -> Schedule {
		match (&self.manual, &self.shared) {
			(Some(queue), _) => Schedule::Manual(Arc::clone(queue)),
			(None, Some(pin)) => Schedule::Pinned(pin.clone()),
			(None, None) => Schedule::Injector(self.injector()),
		}
	}

	pub(crate) fn new(threads: usize, name_prefix: &'static str) -> Self {
		let (tx, rx) = unbounded::<TaskItem>();
		let (shutdown_tx, shutdown_rx) = unbounded::<()>();

		let joins = (0..threads)
			.map(|i| {
				let rx = rx.clone();
				let shutdown_rx = shutdown_rx.clone();
				thread::Builder::new()
					.name(format!("{name_prefix}-{i}"))
					.stack_size(WORKER_STACK_BYTES)
					.spawn(move || task_loop(rx, shutdown_rx))
					.unwrap_or_else(|_| panic!("failed to spawn {name_prefix} worker thread"))
			})
			.collect();

		Self {
			queue: Arc::new(TaskQueue {
				tx,
				closed: RwLock::new(false),
			}),
			shutdown_tx: Mutex::new(Some(shutdown_tx)),
			joins: Mutex::new(joins),
			threads,
			#[cfg(not(reifydb_loom))]
			manual: None,
			#[cfg(not(reifydb_loom))]
			shared: None,
		}
	}

	pub(crate) fn spawn(&self, job: impl FnOnce() + Send + 'static) -> Result<(), TaskError> {
		#[cfg(not(reifydb_loom))]
		if self.manual.is_some() {
			if *self.queue.closed.read() {
				return Err(TaskError::Shutdown);
			}
			job();
			return Ok(());
		}
		#[cfg(not(reifydb_loom))]
		if let Some(pin) = &self.shared {
			let job = Arc::new(SharedJob(Mutex::new(Some(Box::new(job)))));
			return pin.try_push(job).map_err(|_| TaskError::Shutdown);
		}
		self.queue.send(TaskItem::Job(Box::new(job))).map_err(|_| TaskError::Shutdown)
	}

	#[cfg(not(reifydb_loom))]
	pub(crate) fn injector(&self) -> Arc<TaskQueue> {
		Arc::clone(&self.queue)
	}

	pub(crate) fn thread_count(&self) -> usize {
		self.threads
	}

	pub(crate) fn shutdown(&self) {
		if !self.queue.close() {
			return;
		}
		drop(self.shutdown_tx.lock().take());
		let joins = mem::take(&mut *self.joins.lock());
		let current = thread::current().id();
		for handle in joins {
			if handle.thread().id() != current {
				let _ = handle.join();
			}
		}
	}
}

fn task_loop(rx: Receiver<TaskItem>, shutdown_rx: Receiver<()>) {
	loop {
		select! {
			recv(rx) -> item => match item {
				Ok(item) => run_guarded(item),
				Err(_) => return,
			},
			recv(shutdown_rx) -> _ => break,
		}
	}
	for item in rx.try_iter() {
		run_guarded(item);
	}
}

fn run_guarded(item: TaskItem) {
	match item {
		TaskItem::Job(job) => job(),
		#[cfg(not(reifydb_loom))]
		TaskItem::Actor(actor) => actor.run(),
	}
}
