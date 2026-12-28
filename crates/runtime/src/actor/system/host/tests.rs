// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{panic, sync, thread};

use super::*;
use crate::{
	actor::{
		context::Context,
		mailbox::{ActorRef, SendError},
		system::ActorConfig,
		traits::Directive,
	},
	context::spawner::TaskError,
	pool::{PoolConfig, Pools},
};

fn test_system() -> ActorSystem {
	let pools = Pools::new(PoolConfig::default());
	ActorSystem::new(pools, Clock::Real)
}

struct CounterActor;

#[derive(Debug)]
enum CounterMessage {
	Inc,
	Get(sync::mpsc::Sender<i64>),
	Stop,
}

impl Actor for CounterActor {
	type State = i64;
	type Message = CounterMessage;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {
		0
	}

	fn handle(&self, state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		match msg {
			CounterMessage::Inc => *state += 1,
			CounterMessage::Get(tx) => {
				let _ = tx.send(*state);
			}
			CounterMessage::Stop => return Directive::Stop,
		}
		Directive::Continue
	}
}

#[test]
fn test_spawn_and_send() {
	let system = test_system();
	let handle = system.spawn_signal("counter", CounterActor);

	let actor_ref = handle.actor_ref().clone();
	actor_ref.send(CounterMessage::Inc).unwrap();
	actor_ref.send(CounterMessage::Inc).unwrap();
	actor_ref.send(CounterMessage::Inc).unwrap();

	let (tx, rx) = sync::mpsc::channel();
	actor_ref.send(CounterMessage::Get(tx)).unwrap();

	let value = rx.recv().unwrap();
	assert_eq!(value, 3);

	actor_ref.send(CounterMessage::Stop).unwrap();
	handle.join().unwrap();
}

#[test]
fn test_shutdown_join() {
	let system = test_system();

	for i in 0..5 {
		system.spawn_signal(&format!("counter-{i}"), CounterActor);
	}

	system.shutdown();
	system.join().unwrap();
}

#[test]
fn test_shutdown_stops_the_timer_scheduler() {
	let system = test_system();
	system.shutdown();

	let (tx, rx) = sync::mpsc::channel();
	let scheduled = system.scheduler().schedule_once(Duration::from_millis(5), move || {
		let _ = tx.send(());
	});
	assert_eq!(scheduled.err(), Some(TaskError::Shutdown), "a stopped scheduler must refuse the timer");

	assert!(rx.recv_timeout(Duration::from_millis(200)).is_err());
}

#[test]
fn a_scope_that_shuts_down_leaves_its_parent_but_a_live_scope_still_stops_with_it() {
	let root = test_system();
	let stopped = root.scope();
	let live = root.scope();
	assert_eq!(root.inner.children.lock().len(), 2, "precondition: both scopes are registered");

	stopped.shutdown();
	let children = root.inner.children.lock().clone();
	assert_eq!(children.len(), 1, "a stopped scope must leave its parent's list");
	assert!(Arc::ptr_eq(&children[0].inner, &live.inner), "only the stopped scope may leave");
	drop(children);

	root.shutdown();
	assert!(live.is_cancelled(), "a parent shutdown must still stop every live scope");
	assert!(root.inner.children.lock().is_empty(), "the parent must hold no scope after its shutdown");
}

#[test]
fn an_actor_that_stops_is_freed_while_a_live_one_is_kept() {
	// Without the release on stop, every short lived actor stays in memory until the system shuts down.
	struct Holder(#[allow(dead_code)] Arc<()>);

	impl Actor for Holder {
		type State = ();
		type Message = ();

		fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

		fn handle(&self, _state: &mut Self::State, _msg: (), _ctx: &Context<Self::Message>) -> Directive {
			Directive::Stop
		}
	}

	let system = test_system();
	let held = Arc::new(());
	let live = system.spawn_signal("live", Holder(held.clone()));

	for i in 0..100 {
		let handle = system.spawn_ephemeral(&format!("short-{i}"), Holder(held.clone()));
		handle.actor_ref().send(()).unwrap();
		handle.join().unwrap();
	}

	assert_eq!(system.inner.keepalive.lock().len(), 1, "only the live actor may stay registered");
	assert_eq!(system.inner.wakers.lock().len(), 1, "a stopped actor must leave no waker behind");
	assert_eq!(system.inner.done_rxs.lock().len(), 1, "a stopped actor must leave no completion channel behind");

	let deadline = time::Instant::now() + Duration::from_secs(5);
	while Arc::strong_count(&held) > 2 {
		assert!(time::Instant::now() < deadline, "a stopped actor must drop what it holds");
		thread::yield_now();
	}

	live.actor_ref().send(()).unwrap();
	live.join().unwrap();
	assert!(system.inner.keepalive.lock().is_empty(), "the live actor must have been kept until its own stop");
	system.shutdown();
	system.join().unwrap();
}

struct TurnActor {
	log: Arc<sync::Mutex<Vec<&'static str>>>,
	name: &'static str,
	batch: Option<usize>,
}

#[derive(Debug)]
enum TurnMessage {
	Hold(sync::mpsc::Sender<()>, sync::mpsc::Receiver<()>),
	Kick(ActorRef<TurnMessage>),
	Log,
	Done(sync::mpsc::Sender<()>),
}

impl Actor for TurnActor {
	type State = ();
	type Message = TurnMessage;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

	fn handle(&self, _state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		match msg {
			TurnMessage::Hold(started, release) => {
				let _ = started.send(());
				let _ = release.recv();
			}
			TurnMessage::Kick(other) => {
				let _ = other.send(TurnMessage::Log);
			}
			TurnMessage::Log => self.log.lock().unwrap().push(self.name),
			TurnMessage::Done(tx) => {
				let _ = tx.send(());
			}
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		match self.batch {
			Some(batch) => ActorConfig::new().batch_size(batch),
			None => ActorConfig::new(),
		}
	}
}

fn turn_order(batch: Option<usize>) -> Vec<&'static str> {
	let system = ActorSystem::new(
		Pools::new(PoolConfig {
			flow_threads: 1,
			subscription_threads: 1,
			..PoolConfig::default()
		}),
		Clock::Real,
	);
	let log = Arc::new(sync::Mutex::new(Vec::new()));
	let actor = |name, batch| TurnActor {
		log: Arc::clone(&log),
		name,
		batch,
	};
	let holder = system.spawn_flow("holder", actor("holder", None));
	let busy = system.spawn_flow("busy", actor("busy", batch));
	let other = system.spawn_flow("other", actor("other", None));

	for handle in [&busy, &other] {
		let (tx, rx) = sync::mpsc::channel();
		handle.actor_ref().send(TurnMessage::Done(tx)).unwrap();
		rx.recv().unwrap();
	}

	let (started_tx, started_rx) = sync::mpsc::channel();
	let (release_tx, release_rx) = sync::mpsc::channel();
	holder.actor_ref().send(TurnMessage::Hold(started_tx, release_rx)).unwrap();
	started_rx.recv().unwrap();

	busy.actor_ref().send(TurnMessage::Kick(other.actor_ref().clone())).unwrap();
	for _ in 0..20 {
		busy.actor_ref().send(TurnMessage::Log).unwrap();
	}
	let (busy_done_tx, busy_done_rx) = sync::mpsc::channel();
	busy.actor_ref().send(TurnMessage::Done(busy_done_tx)).unwrap();
	release_tx.send(()).unwrap();
	busy_done_rx.recv().unwrap();

	let (other_done_tx, other_done_rx) = sync::mpsc::channel();
	other.actor_ref().send(TurnMessage::Done(other_done_tx)).unwrap();
	other_done_rx.recv().unwrap();

	system.shutdown();
	system.join().unwrap();
	log.lock().unwrap().clone()
}

#[test]
fn an_actor_batch_size_holds_its_turn_for_that_many_messages() {
	let own = turn_order(Some(64));
	assert_eq!(
		own.iter().position(|name| *name == "other"),
		Some(20),
		"a batch of 64 must finish all 20 queued messages before a newly woken actor runs: {own:?}"
	);

	let pooled = turn_order(None);
	assert_eq!(
		pooled.iter().position(|name| *name == "other"),
		Some(7),
		"without its own batch size the actor must yield after the flow pool default of 8: {pooled:?}"
	);
}

struct PanicActor;

impl Actor for PanicActor {
	type State = ();
	type Message = sync::mpsc::Sender<()>;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

	fn handle(&self, _state: &mut Self::State, reached: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		let _ = reached.send(());
		panic!("a pool actor crashed while handling a message");
	}
}

#[test]
fn a_pool_actor_that_panics_fails_the_join_instead_of_passing_shutdown_as_clean() {
	let system = test_system();
	let crashed = system.spawn_flow("crashed", PanicActor);
	let (reached_tx, reached_rx) = sync::mpsc::channel();
	crashed.actor_ref().send(reached_tx).unwrap();
	reached_rx.recv().unwrap();

	system.shutdown();

	assert!(system.join().is_err(), "a crashed pool actor must fail the join");
}

#[test]
fn a_pool_actor_that_panics_fails_its_handle_join_after_shutdown() {
	let system = test_system();
	let crashed = system.spawn_flow("crashed", PanicActor);
	let (reached_tx, reached_rx) = sync::mpsc::channel();
	crashed.actor_ref().send(reached_tx).unwrap();
	reached_rx.recv().unwrap();

	system.shutdown();

	assert!(crashed.join().is_err(), "a crashed pool actor must fail its handle join");
}

#[derive(Debug)]
enum TimedMessage {
	Arm(Duration),
	Hold(sync::mpsc::Sender<()>, sync::mpsc::Receiver<()>),
	Fired,
}

struct TimedActor {
	contexts: sync::Mutex<sync::mpsc::Sender<Context<TimedMessage>>>,
	capacity: usize,
}

impl Actor for TimedActor {
	type State = ();
	type Message = TimedMessage;

	fn init(&self, ctx: &Context<Self::Message>) -> Self::State {
		self.contexts.lock().unwrap().send(ctx.clone()).unwrap();
	}

	fn handle(&self, _state: &mut Self::State, msg: Self::Message, ctx: &Context<Self::Message>) -> Directive {
		match msg {
			TimedMessage::Arm(delay) => {
				ctx.schedule_once(delay, || TimedMessage::Fired);
				Directive::Stop
			}
			TimedMessage::Hold(started, release) => {
				let _ = started.send(());
				let _ = release.recv();
				Directive::Continue
			}
			TimedMessage::Fired => Directive::Continue,
		}
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new().mailbox_capacity(self.capacity)
	}
}

fn spawn_timed(system: &ActorSystem, capacity: usize) -> (ActorRef<TimedMessage>, Context<TimedMessage>) {
	let (contexts, ctx) = sync::mpsc::channel();
	let handle = system.spawn_signal(
		"timed",
		TimedActor {
			contexts: sync::Mutex::new(contexts),
			capacity,
		},
	);
	let actor_ref = handle.actor_ref().clone();
	(actor_ref, ctx.recv_timeout(Duration::from_secs(5)).expect("the actor starts"))
}

fn scheduler_still_fires(system: &ActorSystem) -> bool {
	let (tx, rx) = sync::mpsc::channel();
	let scheduled = system.scheduler().schedule_once(Duration::from_millis(50), move || {
		let _ = tx.send(());
	});
	scheduled.is_ok() && rx.recv_timeout(Duration::from_secs(2)).is_ok()
}

#[test]
fn a_timer_firing_into_an_actor_that_stopped_is_dropped_and_the_scheduler_keeps_running() {
	// A closed mailbox means the actor is gone, so its pending timer must be dropped, never kill the scheduler.
	let system = test_system();
	let (actor_ref, _ctx) = spawn_timed(&system, 16);
	actor_ref.send(TimedMessage::Arm(Duration::from_millis(5))).unwrap();
	assert!(scheduler_still_fires(&system), "a timer into a stopped actor must leave every other timer running");
	system.shutdown();
}

#[test]
fn a_timer_firing_into_a_full_mailbox_retries_and_the_scheduler_keeps_running() {
	// A timer retrying into a full mailbox must never block or kill the scheduler for every other timer.
	let system = test_system();
	let (actor_ref, ctx) = spawn_timed(&system, 1);
	let (started, holding) = sync::mpsc::channel();
	let (release, held) = sync::mpsc::channel();
	actor_ref.send(TimedMessage::Hold(started, held)).unwrap();
	holding.recv_timeout(Duration::from_secs(5)).expect("the actor holds its worker");
	actor_ref.send(TimedMessage::Fired).unwrap();
	assert!(
		matches!(actor_ref.send(TimedMessage::Fired), Err(SendError::Full(_))),
		"precondition: the one slot mailbox is full"
	);
	ctx.schedule_once(Duration::ZERO, || TimedMessage::Fired);
	assert!(scheduler_still_fires(&system), "a timer into a full mailbox must leave every other timer running");
	release.send(()).unwrap();
	system.shutdown();
}

#[derive(Debug)]
enum TallyMessage {
	Hold(sync::mpsc::Sender<()>, sync::mpsc::Receiver<()>),
	Fill,
	Fired,
}

struct TallyActor {
	contexts: sync::Mutex<sync::mpsc::Sender<Context<TallyMessage>>>,
	fired: Arc<sync::atomic::AtomicUsize>,
}

impl Actor for TallyActor {
	type State = ();
	type Message = TallyMessage;

	fn init(&self, ctx: &Context<Self::Message>) -> Self::State {
		self.contexts.lock().unwrap().send(ctx.clone()).unwrap();
	}

	fn handle(&self, _state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		match msg {
			TallyMessage::Hold(started, release) => {
				started.send(()).unwrap();
				release.recv().unwrap();
			}
			TallyMessage::Fill => {}
			TallyMessage::Fired => {
				self.fired.fetch_add(1, Ordering::SeqCst);
			}
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new().mailbox_capacity(1)
	}
}

#[test]
fn a_cancelled_timer_stops_retrying_into_a_full_mailbox_while_a_live_one_is_delivered() {
	// A retry that ignored its cancelled handle would deliver a tick the actor already replaced, doubling its
	// chain.
	let system = test_system();
	let fired = Arc::new(sync::atomic::AtomicUsize::new(0));
	let (contexts, ctx) = sync::mpsc::channel();
	let handle = system.spawn_signal(
		"tally",
		TallyActor {
			contexts: sync::Mutex::new(contexts),
			fired: fired.clone(),
		},
	);
	let ctx = ctx.recv_timeout(Duration::from_secs(5)).expect("the actor starts");
	let (started, holding) = sync::mpsc::channel();
	let (release, held) = sync::mpsc::channel();
	handle.actor_ref().send(TallyMessage::Hold(started, held)).unwrap();
	holding.recv_timeout(Duration::from_secs(5)).expect("the actor holds its worker");
	handle.actor_ref().send(TallyMessage::Fill).unwrap();
	assert!(
		matches!(handle.actor_ref().send(TallyMessage::Fill), Err(SendError::Full(_))),
		"precondition: the one slot mailbox is full"
	);

	let cancelled = ctx.schedule_once(Duration::ZERO, || TallyMessage::Fired);
	ctx.schedule_once(Duration::ZERO, || TallyMessage::Fired);
	thread::sleep(Duration::from_millis(50));
	assert!(cancelled.cancel(), "precondition: the timer was not cancelled before it met the full mailbox");
	release.send(()).unwrap();

	let deadline = time::Instant::now() + Duration::from_secs(2);
	while fired.load(Ordering::SeqCst) == 0 && time::Instant::now() < deadline {
		thread::sleep(Duration::from_millis(5));
	}
	thread::sleep(Duration::from_millis(100));
	assert_eq!(fired.load(Ordering::SeqCst), 1, "only the live timer may reach the actor once room frees up");
	system.shutdown();
}

#[test]
fn a_dropped_testing_system_stops_its_actors_and_lets_go_of_what_they_hold() {
	// Without the stop the testing root keeps every actor, and what they hold must then outlive the process.
	struct Keeper(#[allow(dead_code)] Arc<()>);

	impl Actor for Keeper {
		type State = ();
		type Message = ();

		fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

		fn handle(&self, _state: &mut Self::State, _msg: (), _ctx: &Context<Self::Message>) -> Directive {
			Directive::Stop
		}
	}

	let held = Arc::new(());
	let system = ActorSystem::testing(Clock::Real);
	let spawner = system.spawner();
	system.spawn_signal("keeper", Keeper(held.clone()));
	drop(system);

	assert!(!spawner.is_alive(), "a dropped testing system must leave its parent and be freed");
	assert_eq!(Arc::strong_count(&held), 1, "a stopped actor must have dropped what it held");
	let used = panic::catch_unwind(panic::AssertUnwindSafe(|| spawner.pools()));
	assert!(used.is_err(), "a spawner must refuse use once its system is gone");
}

#[test]
fn a_testing_system_with_a_panicked_actor_still_waits_for_all_the_others() {
	// Giving up at the first panic lets the other actors outlive the test, and with them the files they hold.
	struct SlowToGo(#[allow(dead_code)] Arc<()>);

	impl Drop for SlowToGo {
		fn drop(&mut self) {
			thread::sleep(Duration::from_millis(20));
		}
	}

	struct Worker {
		#[allow(dead_code)]
		held: SlowToGo,
		panics: Option<sync::mpsc::Sender<()>>,
	}

	impl Actor for Worker {
		type State = ();
		type Message = ();

		fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

		fn handle(&self, _state: &mut Self::State, _msg: (), _ctx: &Context<Self::Message>) -> Directive {
			let Some(reached) = &self.panics else {
				return Directive::Continue;
			};
			reached.send(()).unwrap();
			panic!("this worker is told to fail");
		}
	}

	let held = Arc::new(());
	let worker = |panics| Worker {
		held: SlowToGo(held.clone()),
		panics,
	};
	let system = ActorSystem::testing(Clock::Real);
	let (reached, failing_now) = sync::mpsc::channel();
	let failing = system.spawn_signal("failing", worker(Some(reached)));
	for _ in 0..8 {
		system.spawn_signal("healthy", worker(None));
	}
	failing.actor_ref().send(()).unwrap();
	failing_now.recv_timeout(Duration::from_secs(5)).expect("the failing worker handles its message");

	let stopped = system.stop().expect_err("a panicked actor must be reported");
	assert!(stopped.to_string().contains("failing"), "the error must name the panicked actor: {stopped}");
	assert_eq!(Arc::strong_count(&held), 1, "every actor must have dropped what it held");
}

#[test]
fn a_detached_testing_system_keeps_running_until_it_is_shut_down() {
	// The parent must own a detached system, otherwise a store handed out alone dies on first use.
	let system = ActorSystem::testing(Clock::Real);
	let spawner = system.spawner();
	system.detach();
	assert!(spawner.is_alive(), "the testing root must keep a detached system");
	spawner.pools();

	spawner.shutdown();
	assert!(!spawner.is_alive(), "a shut down system must leave its parent and be freed");
}
