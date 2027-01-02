// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	mem,
	panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
	sync::{
		Arc,
		atomic::{AtomicU8, Ordering, fence},
	},
};

use crossbeam_channel::{Receiver, Sender, TryRecvError as CcTryRecvError, bounded};
use reifydb_value::reifydb_assertions;
use tracing::{debug, trace_span};

use super::{ActorId, ActorSystem, JoinError};
use crate::{
	actor::{
		context::{CancellationToken, Context},
		mailbox::{ActorRef, create_mailbox},
		traits::{Actor, Directive},
	},
	context::clock::{Clock, Instant},
	pool::actor_pool::{Runnable, Schedule},
	sync::mutex::{Mutex, MutexGuard},
};

const IDLE: u8 = 0;
const SCHEDULED: u8 = 1;
const NOTIFIED: u8 = 2;

enum CellState<S, M> {
	Uninit(Receiver<(Instant, M)>),
	Running(S, Receiver<(Instant, M)>),
	Stopped,
}

struct ActorCell<A: Actor> {
	id: ActorId,
	actor: A,
	lane: &'static str,
	name: String,
	state: Mutex<CellState<A::State, A::Message>>,
	tx: Sender<(Instant, A::Message)>,
	clock: Clock,
	ctx: Context<A::Message>,
	cancel: CancellationToken,
	schedule_state: AtomicU8,
	completion_tx: Sender<Result<(), String>>,
	done_tx: Sender<Result<(), String>>,
	schedule: Schedule,
	batch_size: usize,
}

impl<A: Actor> Runnable for ActorCell<A>
where
	A::State: Send,
{
	fn run(self: Arc<Self>) {
		let Err(panic) = catch_unwind(AssertUnwindSafe(|| run_batch(Arc::clone(&self)))) else {
			return;
		};
		crash_cell(&self);
		if !self.ctx.system().has_threads() {
			resume_unwind(panic);
		}
	}

	fn abandon(self: Arc<Self>) {
		let guard = self.state.lock();
		if matches!(*guard, CellState::Stopped) {
			self.schedule_state.store(IDLE, Ordering::Release);
			return;
		}
		debug!(actor = %self.name, "Pool actor stopped by its pool shutting down");
		stop_cell(&self, guard);
	}
}

fn stop_cell<A: Actor>(cell: &Arc<ActorCell<A>>, mut guard: MutexGuard<'_, CellState<A::State, A::Message>>)
where
	A::State: Send,
{
	*guard = CellState::Stopped;
	cell.schedule_state.store(IDLE, Ordering::Release);
	cell.ctx.system().release(cell.id);
	let _ = cell.completion_tx.send(Ok(()));
	let _ = cell.done_tx.send(Ok(()));
}

fn crash_cell<A: Actor>(cell: &Arc<ActorCell<A>>)
where
	A::State: Send,
{
	let broken = mem::replace(&mut *cell.state.lock(), CellState::Stopped);
	cell.schedule_state.store(IDLE, Ordering::Release);
	cell.ctx.system().release_crashed(cell.id);
	drop(broken);
	let _ = cell.completion_tx.try_send(Err(cell.name.clone()));
	let _ = cell.done_tx.try_send(Err(cell.name.clone()));
}

fn notify<A: Actor>(cell: &Arc<ActorCell<A>>)
where
	A::State: Send,
{
	let prev = cell.schedule_state.fetch_max(SCHEDULED, Ordering::AcqRel);
	if prev == IDLE {
		cell.ctx.system().note_wake();
		cell.schedule.enqueue(Arc::clone(cell) as Arc<dyn Runnable>);
	}
}

fn run_batch<A: Actor>(cell: Arc<ActorCell<A>>)
where
	A::State: Send,
{
	reifydb_assertions! {
		let s = cell.schedule_state.load(Ordering::Acquire);
		assert!(
			s == SCHEDULED || s == NOTIFIED,
			"actor run_batch entered while schedule_state={s} (expected SCHEDULED={SCHEDULED} or NOTIFIED={NOTIFIED}); this is a spurious wakeup that bypassed the notify guard"
		);
	}

	let mut guard = match lock_state_or_bail(&cell) {
		Some(guard) => guard,
		None => return,
	};

	let (state, rx) = match &mut *guard {
		CellState::Running(state, rx) => (state, rx),
		CellState::Uninit(_) | CellState::Stopped => {
			unreachable!("lock_state_or_bail returned a non-running state")
		}
	};
	let flow = process_message_batch(&cell, state, rx);

	dispatch_directive(&cell, guard, flow);
}

#[inline]
fn lock_state_or_bail<A: Actor>(cell: &Arc<ActorCell<A>>) -> Option<MutexGuard<'_, CellState<A::State, A::Message>>>
where
	A::State: Send,
{
	let mut guard = cell.state.lock();
	match &*guard {
		CellState::Running(..) => Some(guard),
		CellState::Stopped => {
			cell.schedule_state.store(IDLE, Ordering::Release);
			None
		}
		CellState::Uninit(_) => {
			debug!(actor = %cell.name, "Pool actor starting");
			let state = cell.actor.init(&cell.ctx);
			let CellState::Uninit(rx) = mem::replace(&mut *guard, CellState::Stopped) else {
				unreachable!("the cell left Uninit while its state lock was held")
			};
			*guard = CellState::Running(state, rx);
			Some(guard)
		}
	}
}

fn report_mailbox_wait(actor: &str, clock: &Clock, sent_at: &Instant) {
	let waited_us = u64::try_from(clock.instant().duration_since(sent_at).as_micros()).unwrap_or(u64::MAX);
	drop(trace_span!("actor::mailbox::wait", actor, waited_us));
}

fn report_handle(lane: &str, actor: &str, clock: &Clock, started_at: &Instant) {
	let handled_us = u64::try_from(clock.instant().duration_since(started_at).as_micros()).unwrap_or(u64::MAX);
	drop(trace_span!("actor::handle", lane, actor, handled_us));
}

#[inline]
fn process_message_batch<A: Actor>(
	cell: &Arc<ActorCell<A>>,
	state: &mut A::State,
	rx: &Receiver<(Instant, A::Message)>,
) -> Directive
where
	A::State: Send,
{
	let mut processed = 0;
	let mut flow = Directive::Continue;

	while processed < cell.batch_size {
		if cell.cancel.is_cancelled() {
			flow = Directive::Stop;
			break;
		}

		match rx.try_recv() {
			Ok((sent_at, msg)) => {
				report_mailbox_wait(&cell.name, &cell.clock, &sent_at);
				processed += 1;
				let started_at = cell.clock.instant();
				flow = cell.actor.handle(state, msg, &cell.ctx);
				report_handle(cell.lane, &cell.name, &cell.clock, &started_at);
				match flow {
					Directive::Continue => continue,
					Directive::Yield | Directive::Park | Directive::Stop => break,
				}
			}
			Err(CcTryRecvError::Empty) => {
				flow = cell.actor.idle(&cell.ctx);
				break;
			}
			Err(CcTryRecvError::Disconnected) => {
				debug!("Pool actor mailbox closed, stopping");
				flow = Directive::Stop;
				break;
			}
		}
	}

	flow
}

#[inline]
fn dispatch_directive<A: Actor>(
	cell: &Arc<ActorCell<A>>,
	guard: MutexGuard<'_, CellState<A::State, A::Message>>,
	flow: Directive,
) where
	A::State: Send,
{
	match flow {
		Directive::Stop => {
			cell.actor.post_stop();
			stop_cell(cell, guard);
		}
		Directive::Park => {
			cell.schedule_state.store(IDLE, Ordering::Release);
			drop(guard);
			fence(Ordering::SeqCst);

			let has_msgs = !cell.tx.is_empty();
			let cancelled = cell.cancel.is_cancelled();
			if has_msgs || cancelled {
				notify(cell);
			}
		}
		Directive::Yield | Directive::Continue => {
			drop(guard);

			let prev = cell.schedule_state.compare_exchange(
				NOTIFIED,
				SCHEDULED,
				Ordering::AcqRel,
				Ordering::Acquire,
			);

			match prev {
				Ok(_) => {
					cell.schedule.enqueue(Arc::clone(cell) as Arc<dyn Runnable>);
				}
				Err(SCHEDULED) => {
					if !cell.tx.is_empty() || cell.cancel.is_cancelled() {
						cell.schedule.enqueue(Arc::clone(cell) as Arc<dyn Runnable>);
					} else {
						cell.schedule_state.store(IDLE, Ordering::Release);
						fence(Ordering::SeqCst);

						if !cell.tx.is_empty() || cell.cancel.is_cancelled() {
							notify(cell);
						}
					}
				}
				Err(_) => {}
			}
		}
	}
}

pub struct PoolActorHandle<M> {
	pub actor_ref: ActorRef<M>,
	completion_rx: Receiver<Result<(), String>>,
}

impl<M> PoolActorHandle<M> {
	pub fn actor_ref(&self) -> &ActorRef<M> {
		&self.actor_ref
	}

	pub fn join(self) -> Result<(), JoinError> {
		match self.completion_rx.recv() {
			Ok(Ok(())) => Ok(()),
			Ok(Err(name)) => Err(JoinError::new(format!("actor {name} panicked"))),
			Err(_) => Err(JoinError::new("actor completion channel disconnected")),
		}
	}
}

pub(crate) fn spawn_on_schedule<A: Actor>(
	system: &ActorSystem,
	lane: &'static str,
	name: &str,
	actor: A,
	schedule: Schedule,
	batch_size: usize,
) -> PoolActorHandle<A::Message>
where
	A::State: Send,
{
	let config = actor.config();
	let batch_size = config.batch_size.unwrap_or(batch_size);
	let (actor_ref, mailbox) = create_mailbox(config.mailbox_capacity, system.clock().clone());
	let ctx = Context::new(actor_ref.clone(), system.clone(), system.cancellation_token());
	let cancel = system.cancellation_token();

	let (completion_tx, completion_rx) = bounded(1);
	let (done_tx, done_rx) = bounded(1);
	let id = system.next_actor_id();
	system.register_done_rx(id, done_rx);

	let cell = Arc::new(ActorCell {
		id,
		actor,
		lane,
		name: name.to_string(),
		state: Mutex::new(CellState::Uninit(mailbox.rx)),
		tx: mailbox.tx,
		clock: system.clock().clone(),
		ctx,
		cancel,
		schedule_state: AtomicU8::new(SCHEDULED),
		completion_tx,
		done_tx,
		schedule,
		batch_size,
	});

	register_actor_hooks(&cell, &actor_ref, system);
	cell.schedule.enqueue(Arc::clone(&cell) as Arc<dyn Runnable>);

	PoolActorHandle {
		actor_ref,
		completion_rx,
	}
}

#[inline]
fn register_actor_hooks<A: Actor>(cell: &Arc<ActorCell<A>>, actor_ref: &ActorRef<A::Message>, system: &ActorSystem)
where
	A::State: Send,
{
	let cell_weak = Arc::downgrade(cell);
	let notify_fn: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
		if let Some(cell) = cell_weak.upgrade() {
			notify(&cell);
		}
	});
	actor_ref.set_notify(notify_fn.clone());
	if !system.has_threads() {
		actor_ref.set_system(system.spawner());
	}
	system.register_waker(cell.id, notify_fn);
	let probed = Arc::downgrade(cell);
	system.register_probe(
		cell.id,
		cell.name.clone(),
		Arc::new(move || {
			probed.upgrade().is_none_or(|cell| {
				cell.schedule_state.load(Ordering::Acquire) == IDLE && cell.tx.is_empty()
			})
		}),
	);

	system.register_keepalive(cell.id, Box::new(Arc::clone(cell)));
}

#[cfg(test)]
mod tests;
