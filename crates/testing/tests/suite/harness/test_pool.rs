// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashSet,
	sync::mpsc,
	thread::{self, ThreadId},
	time::Duration,
};

use reifydb_runtime::actor::{
	context::Context,
	system::ActorSpawner,
	traits::{Actor, Directive},
};
use reifydb_testing::{db::TestDb, engine::TestEngine};

const WAIT: Duration = Duration::from_secs(5);

struct Call;

impl Actor for Call {
	type State = ();
	type Message = Box<dyn FnOnce() + Send>;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

	fn handle(&self, _state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		msg();
		Directive::Continue
	}
}

fn threads(spawner: &ActorSpawner) -> HashSet<ThreadId> {
	let actors = [
		spawner.spawn_signal("signal", Call),
		spawner.spawn_flow("flow", Call),
		spawner.spawn_storage("storage", Call),
		spawner.spawn_subscription("subscription", Call),
	];
	actors.iter()
		.map(|actor| {
			let (tx, rx) = mpsc::channel();
			actor.actor_ref()
				.send(Box::new(move || tx.send(thread::current().id()).unwrap()))
				.ok()
				.unwrap();
			rx.recv_timeout(WAIT).expect("every pool answers")
		})
		.collect()
}

#[test]
fn a_test_database_runs_on_one_thread_unless_it_asks_for_more() {
	// Without this default every test database starts about fourteen threads again and the run gets slower.
	let db = TestDb::memory();
	assert_eq!(threads(&db.engine().spawner()).len(), 1);
}

#[test]
fn a_test_engine_runs_on_one_thread() {
	// The engine helper has its own pool numbers, so it must be switched apart from the database helper.
	let engine = TestEngine::new();
	assert_eq!(threads(&engine.spawner()).len(), 1);
}

#[test]
fn a_test_database_with_two_threads_goes_on_while_one_is_blocked() {
	// Tests that hold a flow on purpose hang forever when the asked number never reaches the runtime.
	let db = TestDb::builder().test_pool(2).memory();
	let spawner = db.engine().spawner();
	let blocked = spawner.spawn_flow("blocked", Call);
	let (entered, has_entered) = mpsc::channel();
	let (release, released) = mpsc::channel::<()>();
	blocked.actor_ref()
		.send(Box::new(move || {
			entered.send(()).unwrap();
			let _ = released.recv();
		}))
		.ok()
		.unwrap();
	has_entered.recv_timeout(WAIT).expect("precondition: one thread is blocked");
	let other = spawner.spawn_signal("other", Call);
	let (tx, rx) = mpsc::channel();
	other.actor_ref().send(Box::new(move || tx.send(()).unwrap())).ok().unwrap();
	let answered = rx.recv_timeout(WAIT).is_ok();
	drop(release);
	assert!(answered, "the second thread must take work while the first is blocked");
}

#[test]
fn normal_pools_give_a_test_database_separate_threads() {
	// Chaos tests look for races between pools, on one thread they stay green and find none.
	let db = TestDb::builder().normal_pools().memory();
	assert_eq!(threads(&db.engine().spawner()).len(), 4, "each of the four pools must have its own thread");
}

#[test]
fn normal_pools_give_a_test_engine_separate_threads() {
	// The engine helper builds its own runtime, so the opt-out must reach it too or its chaos tests find no race.
	let engine = TestEngine::builder().normal_pools().build();
	assert_eq!(threads(&engine.spawner()).len(), 4, "each of the four pools must have its own thread");
}
