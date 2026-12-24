// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::{
	actor::{
		context::Context,
		mailbox::SendError,
		system::ActorSystem,
		traits::{Actor, Directive},
	},
	context::clock::Clock,
	pool::Pools,
};
use reifydb_testing::prelude::*;

use super::forward;

struct StopsOnFirst;

impl Actor for StopsOnFirst {
	type State = ();
	type Message = ();

	fn init(&self, _ctx: &Context<()>) {}

	fn handle(&self, _state: &mut (), _msg: (), _ctx: &Context<()>) -> Directive {
		Directive::Stop
	}
}

#[test]
#[should_panic(expected = "is gone while the system is running")]
fn a_forward_to_a_stopped_actor_panics_while_the_system_runs() {
	// A swallowed send here would drop every later request metric or profile while the database keeps serving.
	let system = ActorSystem::new(Pools::default(), Clock::testing());
	let spawner = system.spawner();
	let handle = spawner.spawn_maintenance("stops", StopsOnFirst);
	let actor_ref = handle.actor_ref().clone();
	actor_ref.send(()).unwrap();
	system.await_until("the actor stops", || {
		matches!(actor_ref.send(()), Err(SendError::Closed(()))).then_some(())
	});
	handle.join().unwrap();

	forward(&actor_ref, &spawner, (), "stops");
}

#[test]
fn a_forward_to_a_stopped_actor_during_shutdown_is_dropped() {
	// During shutdown the target is expected to be gone; a late event must neither panic nor reach it.
	let system = ActorSystem::new(Pools::default(), Clock::testing());
	let spawner = system.spawner();
	let handle = spawner.spawn_maintenance("stops", StopsOnFirst);
	let actor_ref = handle.actor_ref().clone();
	actor_ref.send(()).unwrap();
	system.await_until("the actor stops", || {
		matches!(actor_ref.send(()), Err(SendError::Closed(()))).then_some(())
	});
	handle.join().unwrap();
	system.shutdown();

	forward(&actor_ref, &spawner, (), "stops");
}
