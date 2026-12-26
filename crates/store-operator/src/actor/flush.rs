// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

#[cfg(any(reifydb_dst, all(not(reifydb_single_threaded), not(reifydb_loom))))]
use reifydb_runtime::actor::system::ActorSystem;
use reifydb_runtime::{
	actor::{
		context::Context,
		mailbox::ActorRef,
		system::{ActorConfig, ActorSpawner},
		timers::TimerHandle,
		traits::{Actor, Directive},
	},
	sync::waiter::WaiterHandle,
};
use reifydb_value::value::duration::Duration;
use tracing::debug;

use crate::{api::Flush, store::buffered_disk::BufferedDiskOperatorStore};

#[cfg(not(reifydb_dst))]
const FLUSH_PENDING_TIMEOUT: Duration = Duration::from_seconds_const(5);

#[derive(Clone)]
pub enum FlushMessage {
	Pressure,
	Tick,
	Shutdown,
	FlushPending {
		waiter: Arc<WaiterHandle>,
	},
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

#[cfg(not(reifydb_dst))]
pub fn begin_flush_pending(actor_ref: &ActorRef<FlushMessage>) -> PendingFlush {
	let waiter = Arc::new(WaiterHandle::new());
	if actor_ref
		.send_blocking(FlushMessage::FlushPending {
			waiter: Arc::clone(&waiter),
		})
		.is_err()
	{
		return PendingFlush::Decided(false);
	}
	#[cfg(all(not(reifydb_single_threaded), not(reifydb_loom)))]
	if let Some(system) = actor_ref.system() {
		return PendingFlush::Queued(waiter, system);
	}
	PendingFlush::Sent(waiter)
}

#[cfg(reifydb_dst)]
pub fn begin_flush_pending(actor_ref: &ActorRef<FlushMessage>) -> PendingFlush {
	let waiter = Arc::new(WaiterHandle::new());
	if actor_ref
		.send_blocking(FlushMessage::FlushPending {
			waiter: Arc::clone(&waiter),
		})
		.is_err()
	{
		return PendingFlush::Decided(false);
	}
	PendingFlush::Sent(waiter, actor_ref.system())
}

pub enum PendingFlush {
	Decided(bool),
	#[cfg(not(reifydb_dst))]
	Sent(Arc<WaiterHandle>),
	#[cfg(all(not(reifydb_single_threaded), not(reifydb_loom)))]
	Queued(Arc<WaiterHandle>, ActorSystem),
	#[cfg(reifydb_dst)]
	Sent(Arc<WaiterHandle>, Option<ActorSystem>),
}

impl PendingFlush {
	pub fn wait(self) -> bool {
		match self {
			PendingFlush::Decided(answer) => answer,
			#[cfg(not(reifydb_dst))]
			PendingFlush::Sent(waiter) => waiter.wait_timeout(FLUSH_PENDING_TIMEOUT),
			#[cfg(all(not(reifydb_single_threaded), not(reifydb_loom)))]
			PendingFlush::Queued(waiter, system) => {
				system.run_until_idle();
				waiter.wait_timeout(Duration::zero())
			}
			#[cfg(reifydb_dst)]
			PendingFlush::Sent(waiter, Some(system)) => {
				system.run_until_idle_or_panic();
				waiter.wait_timeout(Duration::zero())
			}
			#[cfg(reifydb_dst)]
			PendingFlush::Sent(_, None) => false,
		}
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
			if let FlushMessage::FlushPending {
				waiter,
			} = msg
			{
				waiter.notify();
			}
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
			FlushMessage::FlushPending {
				waiter,
			} => {
				self.drain();
				waiter.notify();
				self.rearm(state, ctx);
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
