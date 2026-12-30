// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! Deterministic driver for the subscription pipeline under dst.
//!
//! On a host build the commit log poll consumer, the flow actors and the subscription workers all run on
//! their own threads, so a caller only has to wait. Under dst there are no other threads: the
//! caller is the executor, and nothing moves until it steps the actor system and advances the mock
//! clock. [`Database::settle_ephemeral_subscriptions`] is that driver.

#[cfg(reifydb_dst)]
pub mod passes;

#[cfg(any(test, reifydb_dst))]
use std::cell::Cell;
#[cfg(reifydb_dst)]
use std::fmt;

#[cfg(reifydb_dst)]
use passes::Passes;
#[cfg(reifydb_dst)]
use reifydb_model::interface::catalog::config::{ConfigKey, GetConfig};
use reifydb_model::{
	commit::position::FlowCaughtUpPosition, common::CommitVersion,
	error::diagnostic::ephemeral_subscription::ephemeral_subscription_lagged,
	interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId, internal,
};
use reifydb_sub_subscription_ephemeral::subsystem::EphemeralSubscriptionSubsystem;
use reifydb_subscription::store::EphemeralSubscriptionStore;
use reifydb_value::{error::ValueError, value::duration::Duration};

use crate::Database;

/// How many poll-and-drain passes [`Database::settle_ephemeral_subscriptions_within`] may spend before it
/// gives up. A budget rather than a wall-clock deadline: under dst the only clock that moves is the
/// mock one the loop itself advances, so a time-based bound could never expire.

/// The mock clock is advanced by at least this much per pass even if `FLOW_TICK` is configured
/// smaller, so a pathological config cannot turn every pass into a no-op.
#[cfg(reifydb_dst)]
const STEP_MIN: Duration = Duration::from_milliseconds_const(1);
/// Wall clock, not the database clock: a seeded build's stopped clock never expires a deadline.
#[cfg(not(reifydb_dst))]
const WAIT_DEFAULT: Duration = Duration::from_milliseconds_const(10_000);

#[cfg(reifydb_dst)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettleBudget {
	/// Enough passes for any pipeline depth a test or an embedded bridge realistically builds.
	Default,
	/// An explicit cap, mostly to prove in a test that the bound reports rather than hangs.
	Passes(u32),
}

#[cfg(reifydb_dst)]
impl SettleBudget {
	fn passes(self) -> u32 {
		match self {
			SettleBudget::Default => Passes::DEFAULT.passes(),
			SettleBudget::Passes(n) => n,
		}
	}
}

/// What a completed settle observed. `lagged` is deliberately separate from quiescence: a
/// subscription that overflowed its queue reports no pending commits because the overflow threw the
/// work away, so it settles like any other. Delivery completeness is therefore only claimable when
/// `lagged` is empty.
#[cfg(reifydb_dst)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settled {
	pub passes: u32,
	pub lagged: Vec<EphemeralSubscriptionId>,
}

#[cfg(reifydb_dst)]
impl Settled {
	pub fn is_complete(&self) -> bool {
		self.lagged.is_empty()
	}
}

/// The four signals the settle loop composes. All must hold at the same sample for the pipeline to
/// be quiescent.
#[cfg(any(test, reifydb_dst))]
struct SettleState {
	/// Messages still sitting in the actor system's ready queue.
	actors_pending: bool,
	/// Highest committed version, the version flow output has to reach.
	target: CommitVersion,
	/// How far every deferred flow has materialized. `None` when no flow subsystem published a
	/// position, in which case there is nothing to wait for.
	flow_caught_up: Option<CommitVersion>,
	released: CommitVersion,
	subscription: CommitVersion,
	/// Commits staged for a subscriber but not yet drained by one.
	pending_commits: usize,
}

#[cfg(any(test, reifydb_dst))]
impl SettleState {
	/// Whether everything committed up to `target` has been materialized and staged.
	#[cfg(reifydb_dst)]
	fn has_reached(&self, target: CommitVersion) -> bool {
		!self.actors_pending
			&& self.released >= target
			&& self.subscription >= self.released
			&& self.flow_caught_up.is_none_or(|flow| flow >= target)
	}

	/// `previous_pending` is the staged-commit count sampled before the last pass, so the fourth
	/// signal reads "the pass produced no new commit".
	///
	/// It deliberately is not `pending_commits == 0`. Nothing inside an embedded database drains
	/// a subscriber's queue; the caller does, after settling. Requiring an empty queue would make
	/// every settle that actually delivered something spin until the budget ran out. `None` means
	/// no pass has run yet, so nothing can be concluded.
	fn is_quiescent(&self, previous_pending: Option<usize>) -> bool {
		!self.actors_pending
			&& self.flow_caught_up.is_none_or(|flow| flow >= self.target)
			&& self.subscription >= self.released
			&& previous_pending == Some(self.pending_commits)
	}
}

#[cfg(reifydb_dst)]
impl fmt::Display for SettleState {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(
			f,
			"actors_pending={}, tx_target={}, flow_caught_up={}, released={}, subscription={}, pending_commits={}",
			self.actors_pending,
			self.target.0,
			match self.flow_caught_up {
				Some(v) => v.0.to_string(),
				None => "n/a".to_string(),
			},
			self.released.0,
			self.subscription.0,
			self.pending_commits
		)
	}
}

#[cfg(any(test, reifydb_dst))]
thread_local! {
	static SETTLING: Cell<bool> = const { Cell::new(false) };
}

/// Refuses a settle that is nested inside another one.
///
/// Stepping the actor system runs actor handlers inline on this thread. If a handler reaches back
/// into `settle_ephemeral_subscriptions`, the inner `run_until_idle` can re-enter the very cell that is
/// mid-`process_one`, whose state is already mutably borrowed; that panics, and the panic is caught
/// by the executor and turned into a silently dead actor. Failing the nested call loudly is the
/// only way to make that visible from here.
#[cfg(any(test, reifydb_dst))]
struct SettleGuard;

#[cfg(any(test, reifydb_dst))]
impl SettleGuard {
	fn enter() -> Result<Self, ValueError> {
		if SETTLING.with(|flag| flag.replace(true)) {
			return Err(ValueError(Box::new(internal!(
				"settle_ephemeral_subscriptions was re-entered on a thread that is already settling; \
				 it must be called from the thread that drives the actor system, never from \
				 inside an actor handler"
			))));
		}
		Ok(Self)
	}
}

#[cfg(any(test, reifydb_dst))]
impl Drop for SettleGuard {
	fn drop(&mut self) {
		SETTLING.with(|flag| flag.set(false));
	}
}

#[cfg(reifydb_dst)]
impl Database {
	/// Advances the subscription pipeline until it stops producing work, then returns.
	///
	/// A single pass cannot be assumed to be enough. A write has to reach the commit log producer, be
	/// polled by the flow actors, be materialized, be polled again by the subscription consumer
	/// and only then be staged on a subscriber's queue; some of those hops are woken eagerly and
	/// some only when a timer fires, so how many passes a write costs depends on the pipeline.
	/// The loop therefore repeats until all four progress signals agree rather than counting hops.
	pub fn settle_ephemeral_subscriptions(&self) -> Result<Settled, ValueError> {
		self.settle_ephemeral_subscriptions_within(SettleBudget::Default)
	}

	/// [`Self::settle_ephemeral_subscriptions`] with an explicit pass budget. Exceeding the budget is an
	/// error naming every signal that was still outstanding, never a hang.
	pub fn settle_ephemeral_subscriptions_within(&self, budget: SettleBudget) -> Result<Settled, ValueError> {
		let _guard = SettleGuard::enter()?;

		let Some(subsystem) = self.subsystem::<EphemeralSubscriptionSubsystem>() else {
			return Ok(Settled {
				passes: 0,
				lagged: Vec::new(),
			});
		};
		let store = subsystem.store().clone();
		let system = self.spawner().system();
		let step = self.settle_step();
		let passes_max = budget.passes();

		system.run_until_idle();

		let mut passes = 0u32;
		let mut previous_pending: Option<usize> = None;
		loop {
			let state = self.sample_settle_state(&store);
			if state.is_quiescent(previous_pending) {
				return Ok(Settled {
					passes,
					lagged: lagged_ephemeral_subscriptions(&store),
				});
			}
			if passes >= passes_max {
				return Err(ValueError(Box::new(internal!(
					"settle_ephemeral_subscriptions did not reach quiescence within {} passes: {}, \
					 staged_commits_before_last_pass={}",
					passes_max,
					state,
					match previous_pending {
						Some(n) => n.to_string(),
						None => "n/a".to_string(),
					}
				))));
			}
			previous_pending = Some(state.pending_commits);
			passes += 1;

			system.advance_time(step);
			system.run_until_idle();
		}
	}

	/// One flow tick per pass. The subscription consumer polls far more often than that, so a
	/// step this size fires its timer too; a smaller step would spend the whole budget without
	/// ever letting a flow actor tick.
	fn settle_step(&self) -> Duration {
		let tick = self.catalog().get_config_duration(ConfigKey::FlowTick);
		if tick.to_std() < STEP_MIN.to_std() {
			STEP_MIN
		} else {
			tick
		}
	}

	fn sample_settle_state(&self, store: &EphemeralSubscriptionStore) -> SettleState {
		let engine = self.engine();
		SettleState {
			actors_pending: self.spawner().system().has_pending(),
			target: self.progress().tx().current().unwrap_or(CommitVersion(0)),
			flow_caught_up: engine.ioc().try_resolve::<FlowCaughtUpPosition>().map(|w| w.get()),
			released: engine.commit_released(),
			subscription: engine.reader_position(),
			pending_commits: store.pending_commits(),
		}
	}
}

/// What a completed [`Database::caught_up`] observed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaughtUp {
	pub target: CommitVersion,
	/// Always zero on a threaded build, which waits rather than steps.
	pub passes: u32,
}

impl Database {
	/// Waits until every change produced by a write that committed before this call has been
	/// materialized and staged for its subscribers. Staging is as far as this goes; delivery
	/// belongs to whoever owns the transport.
	///
	/// The target is snapshotted on entry so a concurrent writer cannot push the done-until mark away
	/// from a caller trying to reach it. A subscription that overran its queue is refused, because
	/// the overflow threw the work away.
	pub fn caught_up(&self) -> Result<CaughtUp, ValueError> {
		let Some(subsystem) = self.subsystem::<EphemeralSubscriptionSubsystem>() else {
			return Ok(CaughtUp {
				target: CommitVersion(0),
				passes: 0,
			});
		};
		let store = subsystem.store().clone();
		let target = self.progress().tx().current().unwrap_or(CommitVersion(0));

		let passes = self.reach(target)?;
		refuse_failed(&store)?;
		refuse_lagged(&store)?;
		Ok(CaughtUp {
			target,
			passes,
		})
	}

	/// Under dst the calling thread runs the actors, the commit log consumer and the flow tick.
	#[cfg(reifydb_dst)]
	fn reach(&self, target: CommitVersion) -> Result<u32, ValueError> {
		let _guard = SettleGuard::enter()?;
		let system = self.spawner().system();
		let step = self.settle_step();

		system.run_until_idle();

		let mut passes = 0u32;
		loop {
			let state = self.sample_settle_state(
				&self.subsystem::<EphemeralSubscriptionSubsystem>()
					.expect("caught_up checked for the subsystem before calling reach")
					.store()
					.clone(),
			);
			if state.has_reached(target) {
				return Ok(passes);
			}
			if passes >= Passes::DEFAULT.passes() {
				return Err(ValueError(Box::new(internal!(
					"caught_up did not reach version {} within {} passes: {}",
					target.0,
					Passes::DEFAULT.passes(),
					state
				))));
			}
			passes += 1;

			system.advance_time(step);
			system.run_until_idle();
		}
	}

	/// The commit log consumer and the flow actors have their own threads, so only the positions matter.
	#[cfg(not(reifydb_dst))]
	fn reach(&self, target: CommitVersion) -> Result<u32, ValueError> {
		let progress = self.progress();
		let reader = progress.reader();

		if self.engine().ioc().try_resolve::<FlowCaughtUpPosition>().is_some()
			&& !reader.wait_for_flow_caught_up(target, WAIT_DEFAULT)?
		{
			return Err(ValueError(Box::new(internal!(
				"caught_up timed out waiting for deferred flows to materialize version {}: \
				 flow_caught_up={}, released={}, subscription={}",
				target.0,
				reader.flow_caught_up().0,
				reader.released().0,
				reader.ephemeral_subscription().0
			))));
		}
		let through = progress.tx().current()?.max(target);
		if !reader.wait_for_ephemeral_subscription(through, WAIT_DEFAULT) {
			return Err(ValueError(Box::new(internal!(
				"caught_up timed out waiting for the subscription reader to reach version {}: \
				 released={}, subscription={}",
				through.0,
				reader.released().0,
				reader.ephemeral_subscription().0
			))));
		}
		Ok(0)
	}
}

fn refuse_failed(store: &EphemeralSubscriptionStore) -> Result<(), ValueError> {
	match store.active_ephemeral_subscriptions().iter().find_map(|id| store.failure(id)) {
		None => Ok(()),
		Some(diagnostic) => Err(ValueError(Box::new(diagnostic))),
	}
}

fn refuse_lagged(store: &EphemeralSubscriptionStore) -> Result<(), ValueError> {
	match lagged_ephemeral_subscriptions(store).first() {
		None => Ok(()),
		Some(id) => Err(ValueError(Box::new(ephemeral_subscription_lagged(
			id.0,
			store.capacity(id),
			store.overrun(id).unwrap_or(0),
		)))),
	}
}

/// Subscriptions whose queue overflowed. Their discarded work is gone for good, so they are quiet
/// but incomplete.
fn lagged_ephemeral_subscriptions(store: &EphemeralSubscriptionStore) -> Vec<EphemeralSubscriptionId> {
	let mut lagged: Vec<EphemeralSubscriptionId> =
		store.active_ephemeral_subscriptions().into_iter().filter(|id| store.overrun(id).is_some()).collect();
	lagged.sort_unstable();
	lagged
}

#[cfg(test)]
mod tests;
