// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::Any,
	cell::{Cell, RefCell},
	collections::VecDeque,
	error, fmt, mem,
	panic::{AssertUnwindSafe, catch_unwind},
	rc::{Rc, Weak},
};

use reifydb_value::value::duration::Duration;

use crate::{
	actor::{
		context::{CancellationToken, Context},
		mailbox::{ActorRef, create_dst_mailbox},
		system::testing::TestingSystem,
		timers::dst::{DstTimerHeap, new_timer_heap},
		traits::{Actor, Directive},
	},
	context::{
		clock::{Clock, MockClock},
		rng::Rng,
	},
	pool::Pools,
};

mod run;
mod spawner;

trait DstProcessable {
	fn process_one(&self) -> Option<Directive>;
	fn has_pending(&self) -> bool;
	fn is_alive(&self) -> bool;
	fn mark_dead(&self);
	fn post_stop(&self);
}

struct DstActorCell<A: Actor> {
	actor: A,
	state: RefCell<Option<A::State>>,
	queue: Rc<RefCell<VecDeque<A::Message>>>,
	ctx: Context<A::Message>,
	actor_ref: ActorRef<A::Message>,
}

impl<A: Actor> DstProcessable for DstActorCell<A> {
	fn process_one(&self) -> Option<Directive> {
		if self.ctx.is_cancelled() {
			return Some(Directive::Stop);
		}
		let msg = self.queue.borrow_mut().pop_front()?;
		let mut state_ref = self.state.borrow_mut();
		if let Some(ref mut state) = *state_ref {
			Some(self.actor.handle(state, msg, &self.ctx))
		} else {
			None
		}
	}

	fn has_pending(&self) -> bool {
		!self.queue.borrow().is_empty()
	}

	fn is_alive(&self) -> bool {
		self.actor_ref.is_alive()
	}

	fn mark_dead(&self) {
		self.actor_ref.mark_stopped();
	}

	fn post_stop(&self) {
		self.actor.post_stop();
	}
}

pub enum StepResult {
	Processed {
		actor_id: usize,
	},

	Panicked {
		actor_id: usize,
		payload: Box<dyn Any + Send>,
	},

	Stopped {
		actor_id: usize,
	},

	Idle,
}

struct DstActorSystemInner {
	cancel: CancellationToken,
	clock: Clock,
	mock_clock: MockClock,

	ready_queue: RefCell<VecDeque<usize>>,

	schedule: RefCell<Option<Rng>>,

	timer_heap: DstTimerHeap,

	actors: RefCell<Vec<Option<Rc<dyn DstProcessable>>>>,

	alive_count: Cell<usize>,

	init_panics: RefCell<Vec<(usize, Box<dyn Any + Send>)>>,

	post_stop_panics: RefCell<Vec<(usize, Box<dyn Any + Send>)>>,

	children: RefCell<Vec<ActorSystem>>,

	parent: Weak<DstActorSystemInner>,

	keep_alive: RefCell<Option<ActorSystem>>,
}

pub struct ActorSystem {
	inner: Rc<DstActorSystemInner>,
}

impl Clone for ActorSystem {
	fn clone(&self) -> Self {
		Self {
			inner: self.inner.clone(),
		}
	}
}

// SAFETY: the dst executor is single-threaded - no thread pool is compiled in and actors run inline
// via step() - so the Rc/RefCell-backed inner is only ever accessed from the one thread driving the
// system. These impls satisfy Send + Sync bounds and never back a real cross-thread transfer.
unsafe impl Send for ActorSystem {}
unsafe impl Sync for ActorSystem {}

impl ActorSystem {
	pub fn new(_pools: Pools, clock: Clock) -> Self {
		let mock_clock = match &clock {
			Clock::Mock(mc) => mc.clone(),
			Clock::Real => panic!("DST actor system requires a MockClock, not Clock::Real"),
		};

		Self {
			inner: Rc::new(DstActorSystemInner {
				cancel: CancellationToken::new(),
				clock,
				mock_clock,
				ready_queue: RefCell::new(VecDeque::new()),
				schedule: RefCell::new(None),
				timer_heap: new_timer_heap(),
				actors: RefCell::new(Vec::new()),
				alive_count: Cell::new(0),
				init_panics: RefCell::new(Vec::new()),
				post_stop_panics: RefCell::new(Vec::new()),
				children: RefCell::new(Vec::new()),
				parent: Weak::new(),
				keep_alive: RefCell::new(None),
			}),
		}
	}

	pub fn seed_schedule(&self, seed: u64) {
		assert!(
			self.inner.actors.borrow().is_empty() && self.inner.children.borrow().is_empty(),
			"the schedule seed must be set before any actor or scope exists, otherwise those run unseeded"
		);
		*self.inner.schedule.borrow_mut() = Some(Rng::seeded(seed));
	}

	pub fn testing(clock: Clock) -> TestingSystem {
		TestingSystem::new(Self::new(Pools::default(), clock))
	}

	pub(crate) fn keep_until_shutdown(&self) {
		*self.inner.keep_alive.borrow_mut() = Some(self.clone());
	}

	pub fn scope(&self) -> Self {
		let child_mock_clock = MockClock::new(
			u64::try_from(self.inner.mock_clock.now().to_nanos())
				.expect("mock clock is never before the Unix epoch"),
		);
		let child = Self {
			inner: Rc::new(DstActorSystemInner {
				cancel: self.inner.cancel.child_token(),
				clock: Clock::Mock(child_mock_clock.clone()),
				mock_clock: child_mock_clock,
				ready_queue: RefCell::new(VecDeque::new()),
				schedule: RefCell::new(
					self.inner.schedule.borrow().as_ref().map(|rng| rng.fork(b"scope")),
				),
				timer_heap: self.inner.timer_heap.clone(),
				actors: RefCell::new(Vec::new()),
				alive_count: Cell::new(0),
				init_panics: RefCell::new(Vec::new()),
				post_stop_panics: RefCell::new(Vec::new()),
				children: RefCell::new(Vec::new()),
				parent: Rc::downgrade(&self.inner),
				keep_alive: RefCell::new(None),
			}),
		};
		self.inner.children.borrow_mut().push(child.clone());
		child
	}

	pub fn pools(&self) -> Pools {
		Pools::default()
	}

	pub fn spawner(&self) -> ActorSpawner {
		ActorSpawner {
			inner: Rc::downgrade(&self.inner),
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

		let children = mem::take(&mut *self.inner.children.borrow_mut());
		for child in &children {
			child.shutdown();
		}
		drop(children);

		self.run_until_idle_or_panic();

		let actors = self.inner.actors.borrow();
		for slot in actors.iter() {
			if let Some(cell) = slot {
				if cell.is_alive() {
					let _ = catch_unwind(AssertUnwindSafe(|| cell.post_stop()));
					cell.mark_dead();
				}
			}
		}
		drop(actors);
		let released: Vec<_> = self.inner.actors.borrow_mut().iter_mut().map(Option::take).collect();
		drop(released);
		self.inner.alive_count.set(0);

		if let Some(parent) = self.inner.parent.upgrade() {
			parent.children.borrow_mut().retain(|child| !Rc::ptr_eq(&child.inner, &self.inner));
		}
		let kept = self.inner.keep_alive.borrow_mut().take();
		drop(kept);
	}

	pub fn clock(&self) -> &Clock {
		&self.inner.clock
	}

	pub(crate) fn mock_clock(&self) -> &MockClock {
		&self.inner.mock_clock
	}

	pub(crate) fn timer_heap(&self) -> &DstTimerHeap {
		&self.inner.timer_heap
	}

	pub fn join(&self) -> Result<(), JoinError> {
		Ok(())
	}

	pub fn join_timeout(&self, _timeout: Duration) -> Result<(), JoinError> {
		Ok(())
	}

	pub fn spawn_signal<A: Actor>(&self, _name: &str, actor: A) -> ActorHandle<A::Message> {
		let (actor_ref, queue) = create_dst_mailbox::<A::Message>();

		if self.is_cancelled() {
			actor_ref.mark_stopped();
			return ActorHandle {
				actor_ref,
			};
		}

		let cancel = self.cancellation_token();
		let ctx = Context::new(actor_ref.clone(), self.clone(), cancel);

		let cell = Rc::new(DstActorCell {
			actor,
			state: RefCell::new(None),
			queue,
			ctx: ctx.clone(),
			actor_ref: actor_ref.clone(),
		});

		let actor_id = {
			let mut actors = self.inner.actors.borrow_mut();
			let id = actors.len();
			actors.push(Some(cell.clone() as Rc<dyn DstProcessable>));
			id
		};

		let inner = Rc::downgrade(&self.inner);
		actor_ref.set_notify(Box::new(move || {
			if let Some(inner) = inner.upgrade() {
				inner.ready_queue.borrow_mut().push_back(actor_id);
			}
		}));

		match catch_unwind(AssertUnwindSafe(|| cell.actor.init(&ctx))) {
			Ok(initial_state) => {
				*cell.state.borrow_mut() = Some(initial_state);
				self.inner.alive_count.set(self.inner.alive_count.get() + 1);
			}
			Err(payload) => {
				cell.mark_dead();
				self.inner.init_panics.borrow_mut().push((actor_id, payload));
			}
		}

		ActorHandle {
			actor_ref,
		}
	}

	pub fn spawn_wal<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message> {
		self.spawn_signal(name, actor)
	}

	pub fn spawn_storage<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message> {
		self.spawn_signal(name, actor)
	}

	pub fn spawn_relief<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message> {
		self.spawn_signal(name, actor)
	}

	pub fn spawn_flow<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message> {
		self.spawn_signal(name, actor)
	}

	pub fn spawn_subscription<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message> {
		self.spawn_signal(name, actor)
	}

	pub fn spawn_maintenance<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message> {
		self.spawn_signal(name, actor)
	}

	pub fn spawn_ephemeral<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message> {
		self.spawn_signal(name, actor)
	}
}

impl fmt::Debug for ActorSystem {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("ActorSystem")
			.field("cancelled", &self.is_cancelled())
			.field("alive_count", &self.alive_count())
			.finish_non_exhaustive()
	}
}

#[derive(Clone)]
pub struct ActorSpawner {
	inner: Weak<DstActorSystemInner>,
	clock: Clock,
}

// SAFETY: the dst executor is single-threaded - no thread pool is compiled in and actors run inline
// via ActorSystem::step() - so the Weak<DstActorSystemInner> is only ever accessed from the one thread
// driving the system. These impls satisfy Send + Sync bounds and never back a real cross-thread transfer.
unsafe impl Send for ActorSpawner {}
unsafe impl Sync for ActorSpawner {}

impl fmt::Debug for ActorSpawner {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("ActorSpawner").field("alive", &self.is_alive()).finish_non_exhaustive()
	}
}

pub struct ActorHandle<M> {
	pub actor_ref: ActorRef<M>,
}

impl<M> ActorHandle<M> {
	pub fn actor_ref(&self) -> &ActorRef<M> {
		&self.actor_ref
	}

	pub fn join(self) -> Result<(), JoinError> {
		Ok(())
	}
}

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
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "actor join failed: {}", self.message)
	}
}

impl error::Error for JoinError {}
