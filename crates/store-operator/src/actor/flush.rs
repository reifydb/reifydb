// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::actor::{
	context::Context,
	mailbox::ActorRef,
	system::{ActorConfig, ActorSpawner},
	timers::TimerHandle,
	traits::{Actor, Directive},
};
use reifydb_store_api::operator::api::Flush;
use reifydb_value::value::duration::Duration;
use tracing::debug;

use crate::store::buffered_disk::BufferedDiskOperatorStore;

#[derive(Clone)]
pub enum FlushMessage {
	Pressure,
	Tick,
	Shutdown,
}

pub struct FlushActor {
	store: BufferedDiskOperatorStore,
	interval: Duration,
}

impl FlushActor {
	pub fn new(store: BufferedDiskOperatorStore, interval: Duration) -> Self {
		Self {
			store,
			interval,
		}
	}

	pub fn spawn(
		spawner: &ActorSpawner,
		store: BufferedDiskOperatorStore,
		interval: Duration,
	) -> ActorRef<FlushMessage> {
		let actor = Self::new(store, interval);
		spawner.spawn_storage("operator-persistent-flush", actor).actor_ref().clone()
	}

	fn drain(&self) {
		self.store.flush_all();
	}

	fn arm(&self, ctx: &Context<FlushMessage>) -> TimerHandle {
		ctx.schedule_once(self.interval, || FlushMessage::Tick)
	}

	fn rearm(&self, state: &mut Option<TimerHandle>, ctx: &Context<FlushMessage>) {
		if let Some(pending) = state.take() {
			pending.cancel();
		}
		*state = Some(self.arm(ctx));
	}
}

impl Actor for FlushActor {
	type State = Option<TimerHandle>;
	type Message = FlushMessage;

	fn init(&self, ctx: &Context<FlushMessage>) -> Option<TimerHandle> {
		debug!("Operator persistent flush actor started");
		Some(self.arm(ctx))
	}

	fn handle(&self, state: &mut Option<TimerHandle>, msg: FlushMessage, ctx: &Context<FlushMessage>) -> Directive {
		if ctx.is_cancelled() {
			self.drain();
			return Directive::Stop;
		}
		match msg {
			FlushMessage::Pressure => {
				self.store.flush_once();
				self.rearm(state, ctx);
			}
			FlushMessage::Tick => {
				self.store.flush.note_tick();
				self.store.flush_once();
				self.rearm(state, ctx);
			}
			FlushMessage::Shutdown => {
				debug!("Operator persistent flush actor shutting down");
				self.drain();
				return Directive::Stop;
			}
		}
		Directive::Continue
	}

	fn post_stop(&self) {
		debug!("Operator persistent flush actor stopped");
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new().mailbox_capacity(4096)
	}
}
