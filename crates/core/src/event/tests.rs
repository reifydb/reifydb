// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{sync::Arc, thread};

use reifydb_runtime::{
	actor::system::ActorSystem,
	context::clock::Clock,
	pool::{PoolConfig, Pools},
	sync::mutex::Mutex,
};

use crate::event::{Event, EventBus, EventListener};

fn test_actor_system() -> ActorSystem {
	let pools = Pools::new(PoolConfig::default());
	ActorSystem::new(pools, Clock::testing())
}

define_event! {
	pub struct TestEvent{}
}

define_event! {
	pub struct AnotherEvent{}
}

#[derive(Default, Debug, Clone)]
pub struct TestEventListener(Arc<TestHandlerInner>);

#[derive(Default, Debug)]
pub struct TestHandlerInner {
	pub counter: Arc<Mutex<i32>>,
}

impl EventListener<TestEvent> for TestEventListener {
	fn on(&self, _event: &TestEvent) {
		let mut x = self.0.counter.lock();
		*x += 1;
	}
}

impl EventListener<AnotherEvent> for TestEventListener {
	fn on(&self, _event: &AnotherEvent) {
		let mut x = self.0.counter.lock();
		*x *= 2;
	}
}

#[test]
fn test_event_bus_new() {
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	event_bus.emit(TestEvent::new());
}

#[test]
fn test_multiple_listeners_same_event() {
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	let listener1 = TestEventListener::default();
	let listener2 = TestEventListener::default();

	event_bus.register::<TestEvent, TestEventListener>(listener1.clone());
	event_bus.register::<TestEvent, TestEventListener>(listener2.clone());

	event_bus.emit(TestEvent::new());
	assert_eq!(*listener1.0.counter.lock(), 1);
	assert_eq!(*listener2.0.counter.lock(), 1);
}

#[test]
fn test_event_bus_clone() {
	let actor_system = test_actor_system();
	let event_bus1 = EventBus::new(&actor_system.spawner());
	let listener = TestEventListener::default();
	event_bus1.register::<TestEvent, TestEventListener>(listener.clone());

	let event_bus2 = event_bus1.clone();
	event_bus2.emit(TestEvent::new());
	assert_eq!(*listener.0.counter.lock(), 1);
}

#[test]
fn test_concurrent_registration() {
	let actor_system = test_actor_system();
	let event_bus = Arc::new(EventBus::new(&actor_system.spawner()));
	let mut handles = Vec::new();

	for _ in 0..10 {
		let event_bus = event_bus.clone();
		handles.push(thread::spawn(move || {
			let listener = TestEventListener::default();
			event_bus.register::<TestEvent, TestEventListener>(listener);
		}));
	}

	for handle in handles {
		handle.join().unwrap();
	}

	event_bus.emit(TestEvent::new());
}

#[test]
fn test_concurrent_emitting() {
	let actor_system = test_actor_system();
	let event_bus = Arc::new(EventBus::new(&actor_system.spawner()));
	let listener = TestEventListener::default();
	event_bus.register::<TestEvent, TestEventListener>(listener.clone());

	let mut handles = Vec::new();

	for _ in 0..10 {
		let event_bus = event_bus.clone();
		handles.push(thread::spawn(move || {
			event_bus.emit(TestEvent::new());
		}));
	}

	for handle in handles {
		handle.join().unwrap();
	}

	assert_eq!(*listener.0.counter.lock(), 10);
}

define_event! {
	pub struct MacroTestEvent {
		pub value: i32,
	}
}

#[test]
fn testine_event_macro() {
	let event = MacroTestEvent::new(42);
	let any_ref = event.as_any();
	assert!(any_ref.downcast_ref::<MacroTestEvent>().is_some());
	assert_eq!(any_ref.downcast_ref::<MacroTestEvent>().unwrap().value(), &42);
}

#[test]
fn test_multi_event_listener() {
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	let listener = TestEventListener::default();

	event_bus.register::<TestEvent, TestEventListener>(listener.clone());
	event_bus.register::<AnotherEvent, TestEventListener>(listener.clone());

	event_bus.emit(TestEvent::new());
	assert_eq!(*listener.0.counter.lock(), 1);

	event_bus.emit(TestEvent::new());
	assert_eq!(*listener.0.counter.lock(), 2);

	event_bus.emit(AnotherEvent::new());
	assert_eq!(*listener.0.counter.lock(), 4);
}

#[derive(Clone, Default)]
struct RecordingListener(Arc<Mutex<Vec<i32>>>);

impl EventListener<MacroTestEvent> for RecordingListener {
	fn on(&self, event: &MacroTestEvent) {
		self.0.lock().push(*event.value());
	}
}

#[derive(Clone)]
struct RegisteringListener {
	bus: EventBus,
	late: RecordingListener,
}

impl EventListener<TestEvent> for RegisteringListener {
	fn on(&self, _event: &TestEvent) {
		self.bus.register::<MacroTestEvent, RecordingListener>(self.late.clone());
	}
}

#[test]
fn a_listener_has_run_when_emit_returns() {
	// A commit reads its own post-commit effects right after emit; a deferred listener breaks that.
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	let listener = TestEventListener::default();
	event_bus.register::<TestEvent, TestEventListener>(listener.clone());

	event_bus.emit(TestEvent::new());

	assert_eq!(*listener.0.counter.lock(), 1, "emit must run the listener before it returns");
}

#[test]
fn events_reach_a_listener_in_emit_order_with_their_payload() {
	// The type-erased hop must hand each listener the exact event emitted, in caller order.
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	let listener = RecordingListener::default();
	event_bus.register::<MacroTestEvent, RecordingListener>(listener.clone());

	event_bus.emit(MacroTestEvent::new(1));
	event_bus.emit(MacroTestEvent::new(2));
	event_bus.emit(MacroTestEvent::new(3));

	assert_eq!(*listener.0.lock(), vec![1, 2, 3]);
}

#[test]
fn a_register_during_shutdown_installs_nothing() {
	// The map is read directly because emit's own shutdown no-op would hide an installed listener.
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	actor_system.shutdown();

	event_bus.register::<TestEvent, TestEventListener>(TestEventListener::default());

	assert!(event_bus.listeners.map.read().is_empty(), "a register during shutdown must install nothing");
}

#[test]
fn an_emit_during_shutdown_runs_no_listener() {
	// Listeners forward to actors that are gone during shutdown, so emit must not reach them.
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	let listener = TestEventListener::default();
	event_bus.register::<TestEvent, TestEventListener>(listener.clone());
	actor_system.shutdown();

	event_bus.emit(TestEvent::new());

	assert_eq!(*listener.0.counter.lock(), 0, "an emit during shutdown must not reach any listener");
}

#[test]
fn a_listener_that_registers_from_inside_on_does_not_deadlock() {
	// If emit held the listener map lock while calling listeners, this register would hang the emitter.
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	let late = RecordingListener::default();
	event_bus.register::<TestEvent, RegisteringListener>(RegisteringListener {
		bus: event_bus.clone(),
		late: late.clone(),
	});

	event_bus.emit(TestEvent::new());
	event_bus.emit(MacroTestEvent::new(5));

	assert_eq!(*late.0.lock(), vec![5], "a register made from inside a listener must take effect");
}

#[test]
fn an_inline_emit_on_a_stopped_bus_during_shutdown_reaches_no_listener() {
	// During shutdown a stopped bus is expected; an inline emit must neither panic nor run a
	// listener whose downstream actors are already gone.
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	let listener = TestEventListener::default();
	event_bus.register::<TestEvent, TestEventListener>(listener.clone());
	actor_system.shutdown();

	event_bus.emit(TestEvent::new());

	assert_eq!(*listener.0.counter.lock(), 0, "an inline emit on a stopped bus must reach no listener");
}
