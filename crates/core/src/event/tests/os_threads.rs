// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::thread;

use super::*;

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
