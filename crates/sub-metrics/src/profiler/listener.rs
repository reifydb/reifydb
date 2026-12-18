// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::event::EventListener;
use reifydb_profiler::event::{ProfilerScopeBatchEvent, ProfilerScopeClosedEvent};
use reifydb_runtime::actor::{mailbox::ActorRef, system::ActorSpawner};

use super::actor::ProfilerMessage;
use crate::listener::forward;

#[derive(Clone)]
pub struct ProfilerScopeClosedListener {
	actor_ref: ActorRef<ProfilerMessage>,
	spawner: ActorSpawner,
}

impl ProfilerScopeClosedListener {
	pub fn new(actor_ref: ActorRef<ProfilerMessage>, spawner: &ActorSpawner) -> Self {
		Self {
			actor_ref,
			spawner: spawner.clone(),
		}
	}
}

impl EventListener<ProfilerScopeClosedEvent> for ProfilerScopeClosedListener {
	fn on(&self, event: &ProfilerScopeClosedEvent) {
		forward(
			&self.actor_ref,
			&self.spawner,
			ProfilerMessage::ScopeClosed(event.summary().clone()),
			"profile-collector",
		);
	}
}

#[derive(Clone)]
pub struct ProfilerScopeBatchListener {
	actor_ref: ActorRef<ProfilerMessage>,
	spawner: ActorSpawner,
}

impl ProfilerScopeBatchListener {
	pub fn new(actor_ref: ActorRef<ProfilerMessage>, spawner: &ActorSpawner) -> Self {
		Self {
			actor_ref,
			spawner: spawner.clone(),
		}
	}
}

impl EventListener<ProfilerScopeBatchEvent> for ProfilerScopeBatchListener {
	fn on(&self, event: &ProfilerScopeBatchEvent) {
		forward(
			&self.actor_ref,
			&self.spawner,
			ProfilerMessage::ScopeBatch(event.summary().clone()),
			"profile-collector",
		);
	}
}
