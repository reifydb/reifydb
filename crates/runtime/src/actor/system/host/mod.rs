// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![allow(clippy::disallowed_types)]

pub mod idle;
mod pool;

use std::{
	any::Any,
	collections::BTreeMap,
	error, fmt,
	fmt::{Debug, Formatter},
	mem,
	sync::{
		Arc, OnceLock, Weak,
		atomic::{AtomicU64, Ordering},
	},
	time,
	time::Duration,
};

use crossbeam_channel::{Receiver, RecvTimeoutError as CcRecvTimeoutError};

use crate::{
	actor::{
		context::CancellationToken,
		system::{
			host::{idle::Probe, pool::PoolActorHandle},
			testing::TestingSystem,
		},
		timers::scheduler::SchedulerHandle,
		traits::Actor,
	},
	context::clock::{Clock, MockClock},
	pool::{PoolConfig, Pools, actor_pool::EPHEMERAL_BATCH_SIZE},
	sync::mutex::Mutex,
};

static TESTING_ROOT: OnceLock<ActorSystem> = OnceLock::new();

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ActorId(u64);

struct ActorSystemInner {
	cancel: CancellationToken,
	scheduler: Arc<SchedulerHandle>,
	clock: Clock,
	pools: Pools,
	next_actor: AtomicU64,
	wakers: Mutex<BTreeMap<ActorId, Arc<dyn Fn() + Send + Sync>>>,
	keepalive: Mutex<BTreeMap<ActorId, Box<dyn Any + Send + Sync>>>,
	done_rxs: Mutex<BTreeMap<ActorId, Receiver<Result<(), String>>>>,
	probes: Mutex<BTreeMap<ActorId, Probe>>,
	wakes: AtomicU64,
	children: Mutex<Vec<ActorSystem>>,
	parent: Weak<ActorSystemInner>,
}

#[derive(Clone)]
pub struct ActorSystem {
	inner: Arc<ActorSystemInner>,
}

impl ActorSystem {
	pub fn new(pools: Pools, clock: Clock) -> Self {
		let scheduler = SchedulerHandle::new(clock.clone());
		Self::with_scheduler(pools, clock, scheduler)
	}

	fn with_scheduler(pools: Pools, clock: Clock, scheduler: SchedulerHandle) -> Self {
		Self {
			inner: Arc::new(ActorSystemInner {
				cancel: CancellationToken::new(),
				scheduler: Arc::new(scheduler),
				clock,
				pools,
				next_actor: AtomicU64::new(0),
				wakers: Mutex::new(BTreeMap::new()),
				keepalive: Mutex::new(BTreeMap::new()),
				done_rxs: Mutex::new(BTreeMap::new()),
				probes: Mutex::new(BTreeMap::new()),
				wakes: AtomicU64::new(0),
				children: Mutex::new(Vec::new()),
				parent: Weak::new(),
			}),
		}
	}

	pub fn without_threads(clock: MockClock) -> Self {
		let scheduler = SchedulerHandle::without_thread(clock.clone());
		Self::with_scheduler(Pools::without_threads(), Clock::Mock(clock), scheduler)
	}

	pub fn has_threads(&self) -> bool {
		self.inner.pools.manual_queue().is_none()
	}

	pub fn run_until_idle(&self) {
		let Some(queue) = self.inner.pools.manual_queue() else {
			panic!("run_until_idle needs a runtime without threads");
		};
		while let Some(item) = queue.pop() {
			item.run();
		}
	}

	pub fn testing(clock: Clock) -> TestingSystem {
		let root = TESTING_ROOT.get_or_init(|| Self::new(Pools::new(PoolConfig::default()), Clock::Real));
		TestingSystem::new(root.scope_with(clock))
	}

	pub fn scope(&self) -> Self {
		self.scope_with(self.inner.clock.clone())
	}

	fn scope_with(&self, clock: Clock) -> Self {
		let cancel = self.inner.cancel.child_token();
		let child = Self {
			inner: Arc::new(ActorSystemInner {
				scheduler: Arc::new(self.inner.scheduler.shared(cancel.clone(), clock.clone())),
				cancel,
				clock,
				pools: self.inner.pools.clone(),
				next_actor: AtomicU64::new(0),
				wakers: Mutex::new(BTreeMap::new()),
				keepalive: Mutex::new(BTreeMap::new()),
				done_rxs: Mutex::new(BTreeMap::new()),
				probes: Mutex::new(BTreeMap::new()),
				wakes: AtomicU64::new(0),
				children: Mutex::new(Vec::new()),
				parent: Arc::downgrade(&self.inner),
			}),
		};
		self.inner.children.lock().push(child.clone());
		child
	}

	pub fn pools(&self) -> Pools {
		self.inner.pools.clone()
	}

	pub fn spawner(&self) -> ActorSpawner {
		ActorSpawner {
			inner: Arc::downgrade(&self.inner),
			clock: self.inner.clock.clone(),
		}
	}

	pub fn cancellation_token(&self) -> CancellationToken {
		self.inner.cancel.clone()
	}

	pub fn is_cancelled(&self) -> bool {
		self.inner.cancel.is_cancelled()
	}

	pub fn shutdown(&self) {
		self.inner.cancel.cancel();

		let children = mem::take(&mut *self.inner.children.lock());
		for child in &children {
			child.shutdown();
		}
		drop(children);

		let wakers = mem::take(&mut *self.inner.wakers.lock());
		for waker in wakers.values() {
			waker();
		}
		drop(wakers);

		self.inner.scheduler.shutdown();

		let keepalive = mem::take(&mut *self.inner.keepalive.lock());
		drop(keepalive);

		if let Some(parent) = self.inner.parent.upgrade() {
			parent.children.lock().retain(|child| !Arc::ptr_eq(&child.inner, &self.inner));
		}
	}

	pub(crate) fn next_actor_id(&self) -> ActorId {
		ActorId(self.inner.next_actor.fetch_add(1, Ordering::Relaxed))
	}

	pub(crate) fn register_waker(&self, id: ActorId, f: Arc<dyn Fn() + Send + Sync>) {
		self.inner.wakers.lock().insert(id, f);
	}

	pub(crate) fn register_keepalive(&self, id: ActorId, cell: Box<dyn Any + Send + Sync>) {
		self.inner.keepalive.lock().insert(id, cell);
	}

	pub(crate) fn register_done_rx(&self, id: ActorId, rx: Receiver<Result<(), String>>) {
		self.inner.done_rxs.lock().insert(id, rx);
	}

	pub(crate) fn release(&self, id: ActorId) {
		let waker = self.inner.wakers.lock().remove(&id);
		let cell = self.inner.keepalive.lock().remove(&id);
		let done_rx = self.inner.done_rxs.lock().remove(&id);
		let probe = self.inner.probes.lock().remove(&id);
		drop((waker, cell, done_rx, probe));
	}

	pub(crate) fn release_crashed(&self, id: ActorId) {
		let waker = self.inner.wakers.lock().remove(&id);
		let cell = self.inner.keepalive.lock().remove(&id);
		let probe = self.inner.probes.lock().remove(&id);
		drop((waker, cell, probe));
	}

	pub fn join(&self) -> Result<(), JoinError> {
		self.join_timeout(Duration::from_secs(5))
	}

	#[allow(clippy::disallowed_methods)]
	pub fn join_timeout(&self, timeout: Duration) -> Result<(), JoinError> {
		if !self.has_threads() {
			self.run_until_idle();
		}
		let deadline = time::Instant::now() + timeout;
		let rxs = mem::take(&mut *self.inner.done_rxs.lock());
		for rx in rxs.into_values() {
			let remaining = deadline.saturating_duration_since(time::Instant::now());
			match rx.recv_timeout(remaining) {
				Ok(Ok(())) => {}
				Ok(Err(name)) => {
					return Err(JoinError::new(format!("actor {name} panicked")));
				}
				Err(CcRecvTimeoutError::Disconnected) => {}
				Err(CcRecvTimeoutError::Timeout) => {
					return Err(JoinError::new("timed out waiting for actors to stop"));
				}
			}
		}
		Ok(())
	}

	#[allow(clippy::disallowed_methods)]
	pub(crate) fn stop_and_release(&self) -> Result<(), JoinError> {
		let rxs = mem::take(&mut *self.inner.done_rxs.lock());
		self.shutdown();
		let deadline = time::Instant::now() + Duration::from_secs(5);
		let mut stopped = Ok(());
		for rx in rxs.into_values() {
			loop {
				let remaining = deadline.saturating_duration_since(time::Instant::now());
				match rx.recv_timeout(remaining) {
					Ok(Ok(())) => {}
					Ok(Err(name)) => {
						stopped = stopped
							.and(Err(JoinError::new(format!("actor {name} panicked"))));
					}
					Err(CcRecvTimeoutError::Disconnected) => break,
					Err(CcRecvTimeoutError::Timeout) => {
						return Err(JoinError::new(
							"timed out waiting for actors to be dropped",
						));
					}
				}
			}
		}
		stopped
	}

	pub fn scheduler(&self) -> &SchedulerHandle {
		&self.inner.scheduler
	}

	pub(crate) fn scheduler_weak(&self) -> Weak<SchedulerHandle> {
		Arc::downgrade(&self.inner.scheduler)
	}

	pub fn clock(&self) -> &Clock {
		&self.inner.clock
	}

	pub fn spawn_signal<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message>
	where
		A::State: Send,
	{
		let group = self.inner.pools.actor_pool().signal();
		pool::spawn_on_schedule(self, "signal", name, actor, group.schedule(), group.batch_size())
	}

	pub fn spawn_wal<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message>
	where
		A::State: Send,
	{
		let group = self.inner.pools.actor_pool().wal();
		pool::spawn_on_schedule(self, "wal", name, actor, group.schedule(), group.batch_size())
	}

	pub fn spawn_storage<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message>
	where
		A::State: Send,
	{
		let group = self.inner.pools.actor_pool().storage();
		pool::spawn_on_schedule(self, "storage", name, actor, group.schedule(), group.batch_size())
	}

	pub fn spawn_relief<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message>
	where
		A::State: Send,
	{
		let group = self.inner.pools.actor_pool().relief();
		pool::spawn_on_schedule(self, "relief", name, actor, group.schedule(), group.batch_size())
	}

	pub fn spawn_flow<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message>
	where
		A::State: Send,
	{
		let group = self.inner.pools.actor_pool().flow();
		pool::spawn_on_schedule(self, "flow", name, actor, group.schedule(), group.batch_size())
	}

	pub fn spawn_subscription<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message>
	where
		A::State: Send,
	{
		let group = self.inner.pools.actor_pool().subscription();
		pool::spawn_on_schedule(self, "subscription", name, actor, group.schedule(), group.batch_size())
	}

	pub fn spawn_maintenance<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message>
	where
		A::State: Send,
	{
		let group = self.inner.pools.actor_pool().maintenance();
		pool::spawn_on_schedule(self, "maintenance", name, actor, group.schedule(), group.batch_size())
	}

	pub fn spawn_ephemeral<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message>
	where
		A::State: Send,
	{
		pool::spawn_on_schedule(
			self,
			"ephemeral",
			name,
			actor,
			self.inner.pools.task_injector(),
			EPHEMERAL_BATCH_SIZE,
		)
	}
}

impl Debug for ActorSystem {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		f.debug_struct("ActorSystem").field("cancelled", &self.is_cancelled()).finish_non_exhaustive()
	}
}

#[derive(Clone)]
pub struct ActorSpawner {
	inner: Weak<ActorSystemInner>,
	clock: Clock,
}

impl ActorSpawner {
	pub(crate) fn system(&self) -> ActorSystem {
		ActorSystem {
			inner: self.inner.upgrade().expect("runtime already shut down: cannot spawn actor"),
		}
	}

	pub fn clock(&self) -> &Clock {
		&self.clock
	}

	pub fn pools(&self) -> Pools {
		self.system().pools()
	}

	pub fn has_threads(&self) -> bool {
		self.system().has_threads()
	}

	pub fn is_alive(&self) -> bool {
		self.inner.strong_count() > 0
	}

	pub fn cancellation_token(&self) -> Option<CancellationToken> {
		self.inner.upgrade().map(|inner| inner.cancel.clone())
	}

	pub fn scope(&self) -> ActorSpawner {
		self.system().scope().spawner()
	}

	pub fn shutdown(&self) {
		if let Some(inner) = self.inner.upgrade() {
			ActorSystem {
				inner,
			}
			.shutdown();
		}
	}

	pub fn spawn_signal<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message>
	where
		A::State: Send,
	{
		self.system().spawn_signal(name, actor)
	}

	pub fn spawn_wal<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message>
	where
		A::State: Send,
	{
		self.system().spawn_wal(name, actor)
	}

	pub fn spawn_storage<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message>
	where
		A::State: Send,
	{
		self.system().spawn_storage(name, actor)
	}

	pub fn spawn_relief<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message>
	where
		A::State: Send,
	{
		self.system().spawn_relief(name, actor)
	}

	pub fn spawn_flow<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message>
	where
		A::State: Send,
	{
		self.system().spawn_flow(name, actor)
	}

	pub fn spawn_subscription<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message>
	where
		A::State: Send,
	{
		self.system().spawn_subscription(name, actor)
	}

	pub fn spawn_maintenance<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message>
	where
		A::State: Send,
	{
		self.system().spawn_maintenance(name, actor)
	}

	pub fn spawn_ephemeral<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message>
	where
		A::State: Send,
	{
		self.system().spawn_ephemeral(name, actor)
	}
}

impl Debug for ActorSpawner {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		f.debug_struct("ActorSpawner").field("alive", &self.is_alive()).finish_non_exhaustive()
	}
}

pub type ActorHandle<M> = PoolActorHandle<M>;

#[derive(Debug)]
pub struct JoinError {
	message: String,
}

impl JoinError {
	pub fn new(message: impl Into<String>) -> Self {
		Self {
			message: message.into(),
		}
	}
}

impl fmt::Display for JoinError {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		write!(f, "actor join failed: {}", self.message)
	}
}

impl error::Error for JoinError {}

#[cfg(test)]
mod tests;
