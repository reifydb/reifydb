// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	actor::{
		context::CancellationToken,
		system::dst::{ActorHandle, ActorSpawner, ActorSystem},
		traits::Actor,
	},
	context::clock::Clock,
	pool::Pools,
};

impl ActorSpawner {
	pub fn system(&self) -> ActorSystem {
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
