// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	actors::metrics::MetricsMessage,
	event::{EventListener, lifecycle::VersionEpochSampledEvent, metric::RequestExecutedEvent},
};
use reifydb_runtime::actor::mailbox::ActorRef;

#[derive(Clone)]
pub struct RequestMetricsEventListener {
	actor_ref: ActorRef<MetricsMessage>,
}

impl RequestMetricsEventListener {
	pub fn new(actor_ref: ActorRef<MetricsMessage>) -> Self {
		Self {
			actor_ref,
		}
	}
}

impl EventListener<RequestExecutedEvent> for RequestMetricsEventListener {
	fn on(&self, event: &RequestExecutedEvent) {
		let _ = self.actor_ref.send(MetricsMessage::RequestExecuted(event.clone()));
	}
}

#[derive(Clone)]
pub struct VersionEpochSampledListener {
	actor_ref: ActorRef<MetricsMessage>,
}

impl VersionEpochSampledListener {
	pub fn new(actor_ref: ActorRef<MetricsMessage>) -> Self {
		Self {
			actor_ref,
		}
	}
}

impl EventListener<VersionEpochSampledEvent> for VersionEpochSampledListener {
	fn on(&self, event: &VersionEpochSampledEvent) {
		let _ = self.actor_ref.send(MetricsMessage::VersionEpochSampled(event.clone()));
	}
}
