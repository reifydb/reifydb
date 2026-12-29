// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::{Cell, RefCell},
	error, fmt, mem,
	rc::Rc,
	sync::{Arc, Mutex, Weak, atomic::AtomicBool},
};

use reifydb_value::value::duration::Duration;
use tracing::{debug, trace, warn};

use crate::{
	actor::{
		context::{CancellationToken, Context},
		mailbox::{ActorRef, Processor},
		system::testing::TestingSystem,
		traits::{Actor, Directive},
	},
	context::clock::Clock,
	pool::Pools,
};

struct SpawnedActor {
	cancel: CancellationToken,
	stop: Box<dyn FnOnce()>,
}

thread_local! {
	static SPAWNED: RefCell<Vec<SpawnedActor>> = const { RefCell::new(Vec::new()) };
}

fn stop_cancelled_actors() {
	let stopped: Vec<SpawnedActor> = SPAWNED.with(|spawned| {
		let mut spawned = spawned.borrow_mut();
		let (stopped, running) = mem::take(&mut *spawned).into_iter().partition(|a| a.cancel.is_cancelled());
		*spawned = running;
		stopped
	});
	for actor in stopped {
		(actor.stop)();
	}
}

struct ActorSystemInner {
	cancel: CancellationToken,
	clock: Clock,
	children: Mutex<Vec<ActorSystem>>,
	parent: Weak<ActorSystemInner>,
	keep_alive: Mutex<Option<ActorSystem>>,
}

#[derive(Clone)]
pub struct ActorSystem {
	inner: Arc<ActorSystemInner>,
}

impl ActorSystem {
	pub fn new(_pools: Pools, clock: Clock) -> Self {
		Self {
			inner: Arc::new(ActorSystemInner {
				cancel: CancellationToken::new(),
				clock,
				children: Mutex::new(Vec::new()),
				parent: Weak::new(),
				keep_alive: Mutex::new(None),
			}),
		}
	}

	pub fn testing(clock: Clock) -> TestingSystem {
		TestingSystem::new(Self::new(Pools::default(), clock))
	}

	pub(super) fn keep_until_shutdown(&self) {
		*self.inner.keep_alive.lock().unwrap() = Some(self.clone());
	}

	pub fn scope(&self) -> Self {
		let child = Self {
			inner: Arc::new(ActorSystemInner {
				cancel: self.inner.cancel.child_token(),
				clock: self.inner.clock.clone(),
				children: Mutex::new(Vec::new()),
				parent: Arc::downgrade(&self.inner),
				keep_alive: Mutex::new(None),
			}),
		};
		self.inner.children.lock().unwrap().push(child.clone());
		child
	}

	pub fn pools(&self) -> Pools {
		Pools::default()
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

		let children = mem::take(&mut *self.inner.children.lock().unwrap());
		for child in &children {
			child.shutdown();
		}
		drop(children);
		stop_cancelled_actors();

		if let Some(parent) = self.inner.parent.upgrade() {
			parent.children.lock().unwrap().retain(|child| !Arc::ptr_eq(&child.inner, &self.inner));
		}
		let kept = self.inner.keep_alive.lock().unwrap().take();
		drop(kept);
	}

	pub fn clock(&self) -> &Clock {
		&self.inner.clock
	}

	pub fn join(&self) -> Result<(), JoinError> {
		Ok(())
	}

	pub fn join_timeout(&self, _timeout: Duration) -> Result<(), JoinError> {
		Ok(())
	}

	pub fn spawn_signal<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message> {
		let actor_ref = create_actor_ref::<A::Message>();

		let actor = Rc::new(actor);
		let actor_for_processor = actor.clone();

		let state: Rc<RefCell<Option<A::State>>> = Rc::new(RefCell::new(None));
		let state_for_processor = state.clone();

		let ctx = Context::new(actor_ref.clone(), self.clone(), self.cancellation_token());
		let ctx_for_init = ctx.clone();
		let ctx_for_processor = ctx.clone();

		let _name = name.to_string();
		let _name_for_drain = _name.clone();
		let actor_ref_for_closure = actor_ref.clone();
		let actor_ref_for_drain = actor_ref.clone();
		let cancel = self.cancellation_token();

		let init_queue: Rc<RefCell<Option<Vec<A::Message>>>> = Rc::new(RefCell::new(Some(Vec::new())));
		let init_queue_for_processor = init_queue.clone();

		let processor = move |msg: A::Message| {
			{
				let mut queue_ref = init_queue_for_processor.borrow_mut();
				if let Some(ref mut queue) = *queue_ref {
					trace!(actor = %_name, "Queueing message during initialization");
					queue.push(msg);
					return;
				}
			}

			if cancel.is_cancelled() {
				trace!(actor = %_name, "Actor cancelled, ignoring message");
				actor_ref_for_closure.mark_stopped();
				return;
			}

			let mut state_ref = state_for_processor.borrow_mut();

			if state_ref.is_none() {
				warn!(actor = %_name, "Actor state unexpectedly not initialized");
				return;
			}

			if let Some(ref mut s) = *state_ref {
				match actor_for_processor.handle(s, msg, &ctx_for_processor) {
					Directive::Stop => {
						debug!(actor = %_name, "Actor returned Directive::Stop");
						actor_for_processor.post_stop();
						actor_ref_for_closure.mark_stopped();
					}

					Directive::Continue | Directive::Yield | Directive::Park => {}
				}
			}
		};

		{
			let mut processor_ref = actor_ref.processor().borrow_mut();
			processor_ref.install(Box::new(processor));
		}

		{
			let mut state_ref = state.borrow_mut();
			let initial_state = actor.init(&ctx_for_init);
			*state_ref = Some(initial_state);
		}

		let queued_messages = init_queue.borrow_mut().take().unwrap_or_default();
		if !queued_messages.is_empty() {
			debug!(
				actor = %_name_for_drain,
				count = queued_messages.len(),
				"Draining queued messages after init"
			);
		}
		for msg in queued_messages {
			let _ = actor_ref_for_drain.send(msg);
		}

		let actor_ref_for_stop = actor_ref.clone();
		let actor_for_stop = actor.clone();
		SPAWNED.with(|spawned| {
			spawned.borrow_mut().push(SpawnedActor {
				cancel: self.cancellation_token(),
				stop: Box::new(move || {
					if actor_ref_for_stop.is_alive() {
						actor_ref_for_stop.mark_stopped();
						actor_for_stop.post_stop();
					}
					let processor = actor_ref_for_stop
						.processor()
						.try_borrow_mut()
						.ok()
						.map(|mut p| p.take());
					drop(processor);
				}),
			});
		});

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
		f.debug_struct("ActorSystem").field("cancelled", &self.is_cancelled()).finish_non_exhaustive()
	}
}

#[derive(Clone)]
pub struct ActorSpawner {
	inner: Weak<ActorSystemInner>,
	clock: Clock,
}

impl ActorSpawner {
	fn system(&self) -> ActorSystem {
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

	pub fn spawn_signal<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message> {
		self.system().spawn_signal(name, actor)
	}

	pub fn spawn_wal<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message> {
		self.system().spawn_wal(name, actor)
	}

	pub fn spawn_storage<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message> {
		self.system().spawn_storage(name, actor)
	}

	pub fn spawn_relief<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message> {
		self.system().spawn_relief(name, actor)
	}

	pub fn spawn_flow<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message> {
		self.system().spawn_flow(name, actor)
	}

	pub fn spawn_subscription<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message> {
		self.system().spawn_subscription(name, actor)
	}

	pub fn spawn_maintenance<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message> {
		self.system().spawn_maintenance(name, actor)
	}

	pub fn spawn_ephemeral<A: Actor>(&self, name: &str, actor: A) -> ActorHandle<A::Message> {
		self.system().spawn_ephemeral(name, actor)
	}
}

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

#[derive(Debug)]
pub struct WasmJoinError;

impl fmt::Display for WasmJoinError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "WASM task failed")
	}
}

impl error::Error for WasmJoinError {}

struct ActorRefInner<M> {
	processor: Rc<RefCell<Processor<M>>>,
	alive: Arc<AtomicBool>,
	queue: Rc<RefCell<Vec<M>>>,
	processing: Rc<Cell<bool>>,
}

impl<M> Clone for ActorRefInner<M> {
	fn clone(&self) -> Self {
		Self {
			processor: self.processor.clone(),
			alive: self.alive.clone(),
			queue: self.queue.clone(),
			processing: self.processing.clone(),
		}
	}
}

fn create_actor_ref<M>() -> ActorRef<M> {
	let inner = ActorRefInner {
		processor: Rc::new(RefCell::new(Processor::default())),
		alive: Arc::new(AtomicBool::new(true)),
		queue: Rc::new(RefCell::new(Vec::new())),
		processing: Rc::new(Cell::new(false)),
	};

	ActorRef::from_wasm_inner(inner.processor, inner.alive, inner.queue, inner.processing)
}
