// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::{
		Arc,
		mpsc::{Receiver, channel},
	},
	thread,
};

use reifydb_runtime::{
	actor::{system::ActorSystem, traits::Actor},
	context::clock::Clock,
	pool::{PoolConfig, Pools},
	sync::mutex::Mutex,
};

use super::EventBusActor;
use crate::event::{Event, EventBus, EventListener};

fn test_actor_system() -> ActorSystem {
	let pools = Pools::new(PoolConfig::default());
	ActorSystem::new(pools, Clock::Real)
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
	event_bus.wait_for_completion();
}

#[test]
fn test_register_single_listener() {
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	let listener = TestEventListener::default();

	event_bus.register::<TestEvent, TestEventListener>(listener.clone());
	event_bus.emit(TestEvent::new());
	event_bus.wait_for_completion();
	assert_eq!(*listener.0.counter.lock(), 1);
}

#[test]
fn test_emit_unregistered_event() {
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	event_bus.emit(TestEvent::new());
	event_bus.wait_for_completion();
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
	event_bus.wait_for_completion();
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
	event_bus2.wait_for_completion();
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
	event_bus.wait_for_completion();
}

#[test]
fn test_concurrent_emitting() {
	let actor_system = test_actor_system();
	let event_bus = Arc::new(EventBus::new(&actor_system.spawner()));
	let listener = TestEventListener::default();
	event_bus.register::<TestEvent, TestEventListener>(listener.clone());
	event_bus.wait_for_completion();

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

	event_bus.wait_for_completion();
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
	event_bus.wait_for_completion();
	assert_eq!(*listener.0.counter.lock(), 1);

	event_bus.emit(TestEvent::new());
	event_bus.wait_for_completion();
	assert_eq!(*listener.0.counter.lock(), 2);

	event_bus.emit(AnotherEvent::new());
	event_bus.wait_for_completion();
	assert_eq!(*listener.0.counter.lock(), 4);
}

struct GateListener {
	gate: Mutex<Receiver<()>>,
}

impl EventListener<TestEvent> for GateListener {
	fn on(&self, _event: &TestEvent) {
		self.gate.lock().recv().expect("gate sender dropped");
	}
}

#[derive(Clone, Default)]
struct RecordingListener(Arc<Mutex<Vec<i32>>>);

impl EventListener<MacroTestEvent> for RecordingListener {
	fn on(&self, event: &MacroTestEvent) {
		self.0.lock().push(*event.value());
	}
}

#[test]
fn an_inline_listener_has_run_when_emit_inline_returns() {
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	let listener = TestEventListener::default();
	event_bus.register::<TestEvent, TestEventListener>(listener.clone());

	event_bus.emit_inline(TestEvent::new());

	assert_eq!(*listener.0.counter.lock(), 1, "emit_inline must run the listener before it returns");
}

#[test]
fn a_listener_registered_after_an_emit_does_not_get_that_queued_event() {
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	let (open, gate) = channel::<()>();
	event_bus.register::<TestEvent, GateListener>(GateListener {
		gate: Mutex::new(gate),
	});

	event_bus.emit(TestEvent::new());
	event_bus.emit(TestEvent::new());
	let late = TestEventListener::default();
	event_bus.register::<TestEvent, TestEventListener>(late.clone());
	open.send(()).unwrap();
	open.send(()).unwrap();
	event_bus.wait_for_completion();

	assert_eq!(*late.0.counter.lock(), 0, "a listener must never see an event emitted before its register");
}

#[test]
fn a_listener_registered_before_an_emit_gets_it() {
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	let listener = TestEventListener::default();
	event_bus.register::<TestEvent, TestEventListener>(listener.clone());

	event_bus.emit(TestEvent::new());
	event_bus.wait_for_completion();

	assert_eq!(*listener.0.counter.lock(), 1, "an emit ordered after the register must be delivered");
}

#[test]
fn queued_events_reach_a_listener_in_emit_order() {
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	let listener = RecordingListener::default();
	event_bus.register::<MacroTestEvent, RecordingListener>(listener.clone());

	event_bus.emit(MacroTestEvent::new(1));
	event_bus.emit(MacroTestEvent::new(2));
	event_bus.emit(MacroTestEvent::new(3));
	event_bus.wait_for_completion();

	assert_eq!(*listener.0.lock(), vec![1, 2, 3]);
}

#[test]
fn an_inline_emit_reaches_a_listener_registered_after_earlier_queued_emits() {
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	event_bus.emit(TestEvent::new());
	let listener = TestEventListener::default();
	event_bus.register::<TestEvent, TestEventListener>(listener.clone());

	event_bus.emit_inline(TestEvent::new());

	assert_eq!(*listener.0.counter.lock(), 1, "the inline emit must reach the listener with no wait");
}

#[test]
#[should_panic(expected = "while the system was running")]
fn a_register_on_a_stopped_bus_panics_while_the_system_runs() {
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	EventBusActor {
		listeners: event_bus.listeners.clone(),
	}
	.post_stop();

	event_bus.register::<TestEvent, TestEventListener>(TestEventListener::default());
}

#[test]
fn a_register_on_a_stopped_bus_during_shutdown_installs_nothing() {
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	actor_system.shutdown();
	EventBusActor {
		listeners: event_bus.listeners.clone(),
	}
	.post_stop();
	let listener = TestEventListener::default();

	event_bus.register::<TestEvent, TestEventListener>(listener.clone());
	event_bus.emit_inline(TestEvent::new());

	assert_eq!(*listener.0.counter.lock(), 0, "a register on a stopped bus must install nothing");
}

#[test]
#[should_panic(expected = "while the system is running")]
fn an_inline_emit_on_a_stopped_bus_panics_while_the_system_runs() {
	// PostCommitEvent is raised inline; a stopped bus in a running system would drop every commit
	// notification with no error, so flows and subscriptions would silently stop advancing.
	let actor_system = test_actor_system();
	let event_bus = EventBus::new(&actor_system.spawner());
	event_bus.register::<TestEvent, TestEventListener>(TestEventListener::default());
	EventBusActor {
		listeners: event_bus.listeners.clone(),
	}
	.post_stop();

	event_bus.emit_inline(TestEvent::new());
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
	EventBusActor {
		listeners: event_bus.listeners.clone(),
	}
	.post_stop();

	event_bus.emit_inline(TestEvent::new());

	assert_eq!(*listener.0.counter.lock(), 0, "an inline emit on a stopped bus must reach no listener");
}
