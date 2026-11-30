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

define_event! {
	pub struct DefineTestEvent {
		pub data: Vec<i32>,
		pub name: String,
	}
}

define_event! {
	pub struct EmptyDefineEvent {}
}

#[test]
fn testine_event_cheap_clone() {
	let large_vec = vec![0; 10_000];
	let event = DefineTestEvent::new(large_vec, "test".to_string());

	let clone1 = event.clone();
	let clone2 = event.clone();

	assert!(Arc::ptr_eq(&event.inner, &clone1.inner));
	assert!(Arc::ptr_eq(&event.inner, &clone2.inner));

	assert_eq!(event.data().len(), 10_000);
	assert_eq!(clone1.data().len(), 10_000);
	assert_eq!(clone2.data().len(), 10_000);
}

#[test]
fn testine_event_field_access() {
	let event = DefineTestEvent::new(vec![1, 2, 3], "my_event".to_string());

	assert_eq!(event.data(), &vec![1, 2, 3]);
	assert_eq!(event.name(), "my_event");

	let _data_ref: &Vec<i32> = event.data();
	let _name_ref: &String = event.name();
}

#[test]
fn testine_event_empty_struct() {
	let event = EmptyDefineEvent::new();
	let clone = event.clone();

	let _ = clone;
}

#[test]
fn testine_event_implements_event_trait() {
	let event = DefineTestEvent::new(vec![42], "test".to_string());

	let any_ref = event.as_any();
	assert!(any_ref.downcast_ref::<DefineTestEvent>().is_some());

	let event2 = DefineTestEvent::new(vec![99], "test2".to_string());
	let any_box = event2.into_any();
	assert!(any_box.downcast::<DefineTestEvent>().is_ok());
}

#[test]
fn testine_event_send_sync() {
	fn assert_send<T: Send>() {}
	fn assert_sync<T: Sync>() {}

	assert_send::<DefineTestEvent>();
	assert_sync::<DefineTestEvent>();

	let event = DefineTestEvent::new(vec![1, 2, 3], "thread_test".to_string());
	let handle = thread::spawn(move || {
		assert_eq!(event.data(), &vec![1, 2, 3]);
	});
	handle.join().unwrap();
}

#[test]
fn testine_event_with_event_bus() {
	let pools = Pools::new(PoolConfig::default());
	let actor_system = ActorSystem::new(pools, Clock::Real);
	let event_bus = EventBus::new(&actor_system.spawner());

	#[derive(Clone)]
	struct DefineTestListener {
		counter: Arc<Mutex<i32>>,
	}

	impl EventListener<DefineTestEvent> for DefineTestListener {
		fn on(&self, event: &DefineTestEvent) {
			let mut c = self.counter.lock();
			*c += event.data().len() as i32;
		}
	}

	let listener = DefineTestListener {
		counter: Arc::new(Mutex::new(0)),
	};

	event_bus.register::<DefineTestEvent, DefineTestListener>(listener.clone());

	event_bus.emit(DefineTestEvent::new(vec![1, 2, 3], "test".to_string()));
	event_bus.wait_for_completion();
	assert_eq!(*listener.counter.lock(), 3);

	event_bus.emit(DefineTestEvent::new(vec![1, 2, 3, 4, 5], "test2".to_string()));
	event_bus.wait_for_completion();
	assert_eq!(*listener.counter.lock(), 8);
}
