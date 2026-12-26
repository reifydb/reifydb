// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::VecDeque,
	mem,
	sync::{
		Arc,
		atomic::{AtomicBool, AtomicUsize, Ordering},
	},
	thread,
};

#[cfg(not(reifydb_loom))]
use crate::pool::{
	manual::ManualQueue,
	task::{TaskItem, TaskQueue},
};
use crate::{
	pool::{PoolConfig, WORKER_STACK_BYTES},
	sync::{condvar::Condvar, mutex::Mutex},
};

pub(crate) const SIGNAL_BATCH_SIZE: usize = 64;
pub(crate) const WAL_BATCH_SIZE: usize = 8;
pub(crate) const STORAGE_BATCH_SIZE: usize = 8;
pub(crate) const RELIEF_BATCH_SIZE: usize = 8;
pub(crate) const MAINTENANCE_BATCH_SIZE: usize = 64;
pub(crate) const FLOW_BATCH_SIZE: usize = 8;
pub(crate) const SUBSCRIPTION_BATCH_SIZE: usize = 8;
#[cfg(not(reifydb_loom))]
pub(crate) const EPHEMERAL_BATCH_SIZE: usize = 64;

pub(crate) trait Runnable: Send + Sync + 'static {
	fn run(self: Arc<Self>);

	fn abandon(self: Arc<Self>);
}

pub(crate) struct Worker {
	queue: Mutex<VecDeque<Arc<dyn Runnable>>>,
	condvar: Condvar,
	sleeping: AtomicBool,
	poked: AtomicBool,
}

impl Worker {
	fn new() -> Self {
		Self {
			queue: Mutex::new(VecDeque::new()),
			condvar: Condvar::new(),
			sleeping: AtomicBool::new(false),
			poked: AtomicBool::new(false),
		}
	}

	#[cfg(not(reifydb_loom))]
	fn push(&self, item: Arc<dyn Runnable>, shutdown: &AtomicBool) -> Result<(), Arc<dyn Runnable>> {
		let mut queue = self.queue.lock();
		if shutdown.load(Ordering::Acquire) {
			return Err(item);
		}
		queue.push_back(item);
		self.condvar.notify_one();
		Ok(())
	}

	fn try_steal(&self) -> Option<Arc<dyn Runnable>> {
		self.queue.try_lock().and_then(|mut queue| queue.pop_front())
	}

	fn steal(&self) -> Option<Arc<dyn Runnable>> {
		self.queue.lock().pop_front()
	}

	fn is_sleeping(&self) -> bool {
		self.sleeping.load(Ordering::SeqCst)
	}

	fn wake(&self) {
		let _guard = self.queue.lock();
		self.poked.store(true, Ordering::SeqCst);
		self.condvar.notify_one();
	}
}

#[cfg(not(reifydb_loom))]
#[derive(Clone)]
pub(crate) struct Pin {
	worker: Arc<Worker>,
	group: Arc<[Arc<Worker>]>,
	shutdown: Arc<AtomicBool>,
}

#[cfg(not(reifydb_loom))]
impl Pin {
	fn push(&self, item: Arc<dyn Runnable>) {
		if let Err(refused) = self.worker.push(item, &self.shutdown) {
			refused.abandon();
			return;
		}
		if self.worker.is_sleeping() {
			return;
		}
		wake_one_sleeping(self.group.iter().filter(|worker| !Arc::ptr_eq(worker, &self.worker)));
	}
}

#[cfg(not(reifydb_loom))]
#[derive(Clone)]
pub(crate) enum Schedule {
	Pinned(Pin),
	Injector(Arc<TaskQueue>),
	Manual(Arc<ManualQueue>),
}

#[cfg(not(reifydb_loom))]
impl Schedule {
	pub(crate) fn enqueue(&self, item: Arc<dyn Runnable>) {
		match self {
			Schedule::Pinned(pin) => pin.push(item),
			Schedule::Injector(queue) => {
				if let Err(TaskItem::Actor(refused)) = queue.send(TaskItem::Actor(item)) {
					refused.abandon();
				}
			}
			Schedule::Manual(queue) => queue.push(item),
		}
	}
}

pub(crate) struct WorkerGroup {
	workers: Arc<[Arc<Worker>]>,
	#[cfg_attr(reifydb_loom, allow(dead_code))]
	next: AtomicUsize,
	shutdown: Arc<AtomicBool>,
	joins: Mutex<Vec<thread::JoinHandle<()>>>,
	#[cfg_attr(reifydb_loom, allow(dead_code))]
	batch_size: usize,
	#[cfg(not(reifydb_loom))]
	manual: Option<Arc<ManualQueue>>,
}

impl WorkerGroup {
	#[cfg(not(reifydb_loom))]
	fn manual(queue: Arc<ManualQueue>, batch_size: usize) -> Self {
		Self {
			workers: Vec::new().into(),
			next: AtomicUsize::new(0),
			shutdown: Arc::new(AtomicBool::new(false)),
			joins: Mutex::new(Vec::new()),
			batch_size,
			manual: Some(queue),
		}
	}

	#[cfg(not(reifydb_loom))]
	pub(crate) fn schedule(&self) -> Schedule {
		match &self.manual {
			Some(queue) => Schedule::Manual(Arc::clone(queue)),
			None => Schedule::Pinned(self.assign()),
		}
	}

	fn new(threads: usize, name_prefix: &'static str, batch_size: usize) -> Self {
		let shutdown = Arc::new(AtomicBool::new(false));
		let workers: Arc<[Arc<Worker>]> = (0..threads).map(|_| Arc::new(Worker::new())).collect();

		let joins = workers
			.iter()
			.enumerate()
			.map(|(i, worker)| {
				let me = Arc::clone(worker);
				let siblings: Vec<Arc<Worker>> = workers
					.iter()
					.enumerate()
					.filter(|(j, _)| *j != i)
					.map(|(_, sibling)| Arc::clone(sibling))
					.collect();
				let shutdown = Arc::clone(&shutdown);
				thread::Builder::new()
					.name(format!("{name_prefix}-{i}"))
					.stack_size(WORKER_STACK_BYTES)
					.spawn(move || worker_loop(me, siblings, shutdown))
					.unwrap_or_else(|_| panic!("failed to spawn {name_prefix} worker thread"))
			})
			.collect();

		Self {
			workers,
			next: AtomicUsize::new(0),
			shutdown,
			joins: Mutex::new(joins),
			batch_size,
			#[cfg(not(reifydb_loom))]
			manual: None,
		}
	}

	#[cfg(not(reifydb_loom))]
	pub(crate) fn assign(&self) -> Pin {
		let i = self.next.fetch_add(1, Ordering::Relaxed) % self.workers.len();
		self.pin(i)
	}

	#[cfg(not(reifydb_loom))]
	fn pin(&self, i: usize) -> Pin {
		Pin {
			worker: Arc::clone(&self.workers[i]),
			group: Arc::clone(&self.workers),
			shutdown: Arc::clone(&self.shutdown),
		}
	}

	#[cfg(not(reifydb_loom))]
	pub(crate) fn batch_size(&self) -> usize {
		self.batch_size
	}

	pub(crate) fn thread_count(&self) -> usize {
		#[cfg(not(reifydb_loom))]
		if self.manual.is_some() {
			return 1;
		}
		self.workers.len()
	}

	fn shutdown_and_join(&self) {
		if self.shutdown.swap(true, Ordering::AcqRel) {
			return;
		}
		for worker in self.workers.iter() {
			let _guard = worker.queue.lock();
			worker.condvar.notify_all();
		}
		let joins = mem::take(&mut *self.joins.lock());
		let current = thread::current().id();
		for handle in joins {
			if handle.thread().id() != current {
				let _ = handle.join();
			}
		}
	}
}

pub(crate) struct ActorPool {
	signal: WorkerGroup,
	wal: WorkerGroup,
	storage: WorkerGroup,
	relief: WorkerGroup,
	flow: WorkerGroup,
	subscription: WorkerGroup,
	maintenance: WorkerGroup,
}

impl ActorPool {
	#[cfg(not(reifydb_loom))]
	pub(crate) fn manual(queue: Arc<ManualQueue>) -> Self {
		Self {
			signal: WorkerGroup::manual(Arc::clone(&queue), SIGNAL_BATCH_SIZE),
			wal: WorkerGroup::manual(Arc::clone(&queue), WAL_BATCH_SIZE),
			storage: WorkerGroup::manual(Arc::clone(&queue), STORAGE_BATCH_SIZE),
			relief: WorkerGroup::manual(Arc::clone(&queue), RELIEF_BATCH_SIZE),
			flow: WorkerGroup::manual(Arc::clone(&queue), FLOW_BATCH_SIZE),
			subscription: WorkerGroup::manual(Arc::clone(&queue), SUBSCRIPTION_BATCH_SIZE),
			maintenance: WorkerGroup::manual(queue, MAINTENANCE_BATCH_SIZE),
		}
	}

	pub(crate) fn new(config: &PoolConfig) -> Self {
		Self {
			signal: WorkerGroup::new(config.signal_threads.max(1), "signal", SIGNAL_BATCH_SIZE),
			wal: WorkerGroup::new(1, "wal", WAL_BATCH_SIZE),
			storage: WorkerGroup::new(config.storage_threads.max(1), "storage", STORAGE_BATCH_SIZE),
			relief: WorkerGroup::new(config.relief_threads.max(1), "relief", RELIEF_BATCH_SIZE),
			flow: WorkerGroup::new(config.flow_threads, "flow", FLOW_BATCH_SIZE),
			subscription: WorkerGroup::new(
				config.subscription_threads,
				"subscription",
				SUBSCRIPTION_BATCH_SIZE,
			),
			maintenance: WorkerGroup::new(
				config.maintenance_threads.max(1),
				"maintenance",
				MAINTENANCE_BATCH_SIZE,
			),
		}
	}

	pub(crate) fn signal(&self) -> &WorkerGroup {
		&self.signal
	}

	pub(crate) fn wal(&self) -> &WorkerGroup {
		&self.wal
	}

	pub(crate) fn storage(&self) -> &WorkerGroup {
		&self.storage
	}

	pub(crate) fn relief(&self) -> &WorkerGroup {
		&self.relief
	}

	pub(crate) fn flow(&self) -> &WorkerGroup {
		&self.flow
	}

	pub(crate) fn subscription(&self) -> &WorkerGroup {
		&self.subscription
	}

	pub(crate) fn maintenance(&self) -> &WorkerGroup {
		&self.maintenance
	}

	pub(crate) fn shutdown(&self) {
		self.signal.shutdown_and_join();
		self.wal.shutdown_and_join();
		self.storage.shutdown_and_join();
		self.relief.shutdown_and_join();
		self.flow.shutdown_and_join();
		self.subscription.shutdown_and_join();
		self.maintenance.shutdown_and_join();
	}
}

fn worker_loop(me: Arc<Worker>, siblings: Vec<Arc<Worker>>, shutdown: Arc<AtomicBool>) {
	loop {
		match next_item(&me, &siblings, &shutdown) {
			Some(item) => item.run(),
			None => return,
		}
	}
}

fn next_item(me: &Arc<Worker>, siblings: &[Arc<Worker>], shutdown: &Arc<AtomicBool>) -> Option<Arc<dyn Runnable>> {
	loop {
		{
			let mut guard = me.queue.lock();
			if let Some(item) = guard.pop_front() {
				return Some(item);
			}
			if shutdown.load(Ordering::Acquire) {
				return None;
			}
		}

		if let Some(stolen) = steal(siblings) {
			return Some(stolen);
		}

		me.sleeping.store(true, Ordering::SeqCst);
		if let Some(stolen) = siblings.iter().find_map(|sibling| sibling.steal()) {
			return Some(wake_up(me, siblings, stolen));
		}

		let mut guard = me.queue.lock();
		if let Some(item) = guard.pop_front() {
			drop(guard);
			return Some(wake_up(me, siblings, item));
		}
		if shutdown.load(Ordering::Acquire) {
			me.sleeping.store(false, Ordering::SeqCst);
			return None;
		}
		if !me.poked.swap(false, Ordering::SeqCst) {
			me.condvar.wait(&mut guard);
			me.poked.store(false, Ordering::SeqCst);
		}
		me.sleeping.store(false, Ordering::SeqCst);
	}
}

fn wake_up(me: &Worker, siblings: &[Arc<Worker>], item: Arc<dyn Runnable>) -> Arc<dyn Runnable> {
	me.sleeping.store(false, Ordering::SeqCst);
	if !me.queue.lock().is_empty() {
		wake_one_sleeping(siblings.iter());
	}
	item
}

fn wake_one_sleeping<'a>(mut workers: impl Iterator<Item = &'a Arc<Worker>>) {
	if let Some(sleeper) = workers.find(|worker| worker.is_sleeping()) {
		sleeper.wake();
	}
}

fn steal(siblings: &[Arc<Worker>]) -> Option<Arc<dyn Runnable>> {
	siblings.iter().find_map(|sibling| sibling.try_steal())
}

#[cfg(all(test, not(reifydb_loom)))]
mod tests;
