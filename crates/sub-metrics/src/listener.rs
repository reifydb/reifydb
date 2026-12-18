// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	actors::metrics::MetricsMessage,
	event::{EventListener, lifecycle::VersionEpochSampledEvent, metric::RequestExecutedEvent},
};
use reifydb_runtime::actor::{
	mailbox::{ActorRef, SendError},
	system::ActorSpawner,
};

pub(crate) fn forward<M: Send + 'static>(actor_ref: &ActorRef<M>, spawner: &ActorSpawner, message: M, actor: &str) {
	match actor_ref.send(message) {
		Ok(()) => {}
		Err(SendError::Closed(_)) => {
			let shutting_down = spawner.cancellation_token().is_none_or(|token| token.is_cancelled());
			assert!(
				shutting_down,
				"the {actor} actor is gone while the system is running, so every later event it \
				 should record is lost silently"
			);
		}
		Err(SendError::Full(_)) => {
			panic!("the {actor} actor mailbox is unbounded, yet a send found it full")
		}
	}
}

#[derive(Clone)]
pub struct RequestMetricsEventListener {
	actor_ref: ActorRef<MetricsMessage>,
	spawner: ActorSpawner,
}

impl RequestMetricsEventListener {
	pub fn new(actor_ref: ActorRef<MetricsMessage>, spawner: &ActorSpawner) -> Self {
		Self {
			actor_ref,
			spawner: spawner.clone(),
		}
	}
}

impl EventListener<RequestExecutedEvent> for RequestMetricsEventListener {
	fn on(&self, event: &RequestExecutedEvent) {
		forward(
			&self.actor_ref,
			&self.spawner,
			MetricsMessage::RequestExecuted(event.clone()),
			"metrics-flush",
		);
	}
}

#[derive(Clone)]
pub struct VersionEpochSampledListener {
	actor_ref: ActorRef<MetricsMessage>,
	spawner: ActorSpawner,
}

impl VersionEpochSampledListener {
	pub fn new(actor_ref: ActorRef<MetricsMessage>, spawner: &ActorSpawner) -> Self {
		Self {
			actor_ref,
			spawner: spawner.clone(),
		}
	}
}

impl EventListener<VersionEpochSampledEvent> for VersionEpochSampledListener {
	fn on(&self, event: &VersionEpochSampledEvent) {
		forward(
			&self.actor_ref,
			&self.spawner,
			MetricsMessage::VersionEpochSampled(event.clone()),
			"metrics-flush",
		);
	}
}

#[cfg(test)]
mod tests;
