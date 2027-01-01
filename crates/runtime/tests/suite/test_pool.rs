// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![allow(clippy::disallowed_methods)]
#![allow(clippy::disallowed_types)]

use std::{
	collections::HashSet,
	sync::mpsc::{self, Receiver, Sender},
	thread::{self, ThreadId},
	time::Duration,
};

use reifydb_runtime::{
	Runtime,
	actor::{
		context::Context,
		traits::{Actor, Directive},
	},
	pool::PoolConfig,
};
use reifydb_testing_core::run::TestRuntimeConfig;

const WAIT: Duration = Duration::from_secs(5);
const STAYS_SILENT: Duration = Duration::from_millis(200);

struct ThreadActor;

impl Actor for ThreadActor {
	type State = ();
	type Message = Sender<ThreadId>;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

	fn handle(&self, _state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		let _ = msg.send(thread::current().id());
		Directive::Continue
	}
}

struct BlockActor;

impl Actor for BlockActor {
	type State = ();
	type Message = (Sender<()>, Receiver<()>);

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

	fn handle(&self, _state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		let (entered, release) = msg;
		let _ = entered.send(());
		let _ = release.recv();
		Directive::Continue
	}
}

fn threads_of_every_pool(runtime: &Runtime) -> Vec<ThreadId> {
	let spawner = runtime.spawner();
	let actors = [
		spawner.spawn_signal("signal", ThreadActor),
		spawner.spawn_wal("wal", ThreadActor),
		spawner.spawn_storage("storage", ThreadActor),
		spawner.spawn_relief("relief", ThreadActor),
		spawner.spawn_flow("flow", ThreadActor),
		spawner.spawn_subscription("subscription", ThreadActor),
		spawner.spawn_maintenance("maintenance", ThreadActor),
		spawner.spawn_ephemeral("ephemeral", ThreadActor),
	];
	let mut threads = Vec::new();
	for actor in &actors {
		let (tx, rx) = mpsc::channel();
		actor.actor_ref().send(tx).unwrap();
		threads.push(rx.recv_timeout(WAIT).expect("every pool answers"));
	}
	let (tx, rx) = mpsc::channel();
	spawner.pools().spawn_task(move || tx.send(thread::current().id()).unwrap()).expect("the task pool runs");
	threads.push(rx.recv_timeout(WAIT).expect("the task pool answers"));
	threads
}

fn answers_while_blocked(threads: usize, blocked: usize) -> bool {
	let runtime = Runtime::from_config(TestRuntimeConfig::default().test_pool(threads), PoolConfig::default());
	let spawner = runtime.spawner();
	let mut releases = Vec::new();
	let mut blockers = Vec::new();
	for index in 0..blocked {
		let blocker = spawner.spawn_flow(&format!("block-{index}"), BlockActor);
		let (entered, has_entered) = mpsc::channel();
		let (release, released) = mpsc::channel();
		blocker.actor_ref().send((entered, released)).unwrap();
		has_entered.recv_timeout(WAIT).expect("precondition: the actor blocks its thread");
		releases.push(release);
		blockers.push(blocker);
	}
	let actor = spawner.spawn_signal("signal", ThreadActor);
	let (tx, rx) = mpsc::channel();
	actor.actor_ref().send(tx).unwrap();
	let answered = rx
		.recv_timeout(if blocked < threads {
			WAIT
		} else {
			STAYS_SILENT
		})
		.is_ok();
	drop(releases);
	if !answered {
		rx.recv_timeout(WAIT).expect("the waiting actor must run once a thread is free");
	}
	answered
}

#[test]
fn a_test_pool_of_one_runs_every_pool_on_the_same_thread() {
	// A pool left on its own threads would start them for every test database, otherwise nothing is saved.
	let runtime = Runtime::from_config(TestRuntimeConfig::default().test_pool(1), PoolConfig::default());
	let threads: HashSet<ThreadId> = threads_of_every_pool(&runtime).into_iter().collect();
	assert_eq!(threads.len(), 1, "every pool must share the one thread");
}

#[test]
fn a_test_pool_runs_as_many_blocked_actors_as_it_has_threads() {
	// The number must be exact: one thread too few hangs a test, one too many hides that it needs more.
	assert!(!answers_while_blocked(1, 1), "one thread must not run past a blocked actor");
	assert!(answers_while_blocked(2, 1), "the second thread must run past one blocked actor");
	assert!(!answers_while_blocked(2, 2), "two threads must not run past two blocked actors");
	assert!(answers_while_blocked(3, 2), "the third thread must run past two blocked actors");
}

#[test]
fn a_runtime_keeps_separate_threads_unless_a_test_pool_is_asked_for() {
	// Production uses the default, without separate threads one slow pool would stop all the others.
	let runtime = Runtime::from_config(TestRuntimeConfig::default(), PoolConfig::default());
	let threads: HashSet<ThreadId> = threads_of_every_pool(&runtime).into_iter().collect();
	assert!(threads.len() >= 8, "every pool must have its own threads, got {}", threads.len());
}

#[test]
fn a_test_pool_finishes_queued_work_and_ends_with_its_runtime() {
	// A thread that outlives its runtime would pile up over thousands of test databases.
	let runtime = Runtime::from_config(TestRuntimeConfig::default().test_pool(1), PoolConfig::default());
	let spawner = runtime.spawner();
	let pools = spawner.pools();
	let threads = threads_of_every_pool(&runtime);
	assert!(!threads.contains(&thread::current().id()), "precondition: the work runs off the test thread");
	let (ended, has_ended) = mpsc::channel();
	pools.spawn_task(move || ended.send(()).unwrap()).expect("the task pool runs");
	drop(runtime);
	assert!(!spawner.is_alive(), "the runtime must be stopped");
	assert!(has_ended.try_recv().is_ok(), "a job accepted before the stop must have run when the stop returns");
	assert!(pools.spawn_task(|| {}).is_err(), "a job after the stop must be refused, never lost");
}
