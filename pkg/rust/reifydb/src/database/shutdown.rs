// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(all(feature = "sub_flow", not(reifydb_single_threaded)))]
use std::thread::sleep;
use std::{mem, sync::Arc};

#[cfg(all(feature = "sub_flow", not(reifydb_single_threaded)))]
use reifydb_model::commit::position::FlowCaughtUpPosition;
use reifydb_runtime::{
	context::transaction::TransactionContext,
	shutdown::{Shutdown, ShutdownErrors},
};
use reifydb_store_api::operator::store::OperatorStore;
use reifydb_store_multi::MultiStore;
use reifydb_store_single::SingleStore;
use reifydb_sub_api::subsystem::HealthStatus;
use reifydb_value::{error::ValueError, value::duration::Duration};
use tracing::info;
#[cfg(feature = "sub_flow")]
use tracing::warn;

use crate::database::Database;
#[cfg(all(feature = "sub_flow", reifydb_dst))]
use crate::settle::SettleBudget;

#[cfg(all(feature = "sub_flow", not(reifydb_single_threaded)))]
const PLATEAU_ROUNDS: u32 = 6;

impl Database {
	pub(crate) fn shutdown_internal(&mut self, drain: bool) -> Result<(), ValueError> {
		if !self.running {
			return Ok(());
		}
		self.running = false;

		info!("Stopping system");

		let mut errors = ShutdownErrors::new("database");
		self.run_stop_hooks(&mut errors);

		self.engine.set_shutting_down();

		if drain {
			errors.step(
				"subscription drain",
				self.drain_ephemeral_subscriptions(Duration::from_seconds(10).unwrap()),
			);
		}

		self.subsystems.shutdown_all(&mut errors);
		if drain {
			self.flush_stores(&mut errors);
		}
		self.engine.multi().sync_commit_log();
		if let Some(runtime) = self.owned_runtime.take() {
			errors.step("runtime", runtime.shutdown());
		}
		self.engine.single().stop_commits();
		self.shutdown_stores(&mut errors);
		errors.step("engine", self.engine.shutdown());
		self.mark_stopped();
		errors.finish()
	}

	fn run_stop_hooks(&self, errors: &mut ShutdownErrors) {
		let hooks = mem::take(&mut *self.stop_hooks.lock());
		for hook in hooks.into_iter().rev() {
			errors.step("stop hook", hook());
		}
	}

	fn flush_stores(&self, errors: &mut ShutdownErrors) {
		self.settle_stopped_actors();
		errors.step("commits", self.engine.multi().stop_commits().map(|_| ()));

		let ctx = Arc::new(TransactionContext::system(self.engine.runtime_context().clone()));
		errors.step(
			"row sequences",
			self.engine.catalog().write_back_row_sequences(self.engine.single(), &ctx),
		);
		self.engine.single().stop_commits();

		if let Some(multi_store) = self.engine.ioc().try_resolve::<MultiStore>() {
			match self.engine.saved_lookup_floor() {
				Ok(Some(version_floor)) => multi_store.flush_below_blocking(version_floor),
				Ok(None) => multi_store.flush_all_blocking(),
				Err(e) => errors.fail("saved lookup floor", &e.to_string()),
			}
		}

		if let Some(single) = self.engine.ioc().try_resolve::<SingleStore>()
			&& !single.flush_pending_blocking()
		{
			errors.fail("single store", "final flush did not complete");
		}

		if let Some(operator) = self.engine.ioc().try_resolve::<OperatorStore>() {
			operator.flush_all();
		}
	}

	#[cfg(reifydb_dst)]
	fn settle_stopped_actors(&self) {
		self.spawner.system().run_until_idle();
	}

	#[cfg(not(reifydb_dst))]
	fn settle_stopped_actors(&self) {}

	#[inline]
	fn shutdown_stores(&self, errors: &mut ShutdownErrors) {
		if let Some(multi_store) = self.engine.ioc().try_resolve::<MultiStore>() {
			errors.step("multi store", multi_store.shutdown());
		}
		if let Some(single_store) = self.engine.ioc().try_resolve::<SingleStore>() {
			errors.step("single store", single_store.shutdown());
		}
		if let Some(operator_store) = self.engine.ioc().try_resolve::<OperatorStore>() {
			errors.step("operator store", operator_store.shutdown());
		}
	}

	#[inline]
	fn mark_stopped(&self) {
		info!("System stopped successfully");
		self.health_monitor.update_component_health("system".to_string(), HealthStatus::Healthy, false);
	}

	#[cfg(all(feature = "sub_flow", not(reifydb_single_threaded)))]
	fn drain_ephemeral_subscriptions(&self, timeout: Duration) -> Result<(), ValueError> {
		if self.sub_flow().is_none() {
			return Ok(());
		}

		let flows = self.engine.ioc().try_resolve::<FlowCaughtUpPosition>();
		let target = self.progress().tx().current()?.0;
		let deadline = self.clock.instant() + timeout.to_std();
		let mut last_producer = u64::MAX;
		let mut last_consumer = u64::MAX;
		let mut last_flow = None;
		let mut caught_up = 0u32;
		let mut plateaued = 0u32;
		loop {
			let flow = flows.as_ref().map(|flows| flows.get().0);
			let flows_done = flow.is_none_or(|flow| flow >= target);
			let producer = self.engine.commit_released().0;
			let consumer = self.engine.reader_position().0;

			if flows_done && consumer >= producer && producer == last_producer {
				caught_up += 1;
				if caught_up >= 2 {
					return Ok(());
				}
			} else {
				caught_up = 0;
			}

			if producer == last_producer && consumer == last_consumer && flow == last_flow {
				plateaued += 1;
				if plateaued >= PLATEAU_ROUNDS {
					return Ok(());
				}
			} else {
				plateaued = 0;
			}

			last_producer = producer;
			last_consumer = consumer;
			last_flow = flow;

			if self.clock.instant() >= deadline {
				warn!(
					producer,
					consumer, "shutdown drain timed out; flushing already-committed data anyway"
				);
				return Ok(());
			}

			let wait = if flows_done && consumer >= producer {
				2
			} else {
				50
			};
			sleep(Duration::from_milliseconds(wait).unwrap().to_std());
		}
	}

	/// Under dst the calling thread is the only thread that can run an actor, so the wall-clock
	/// plateau loop above would spin without ever letting a consumer make progress. Settling the
	/// subscription pipeline is the equivalent that actually advances work, and unlike the host
	/// body it is not gated on the flow subsystem: the subscription subsystem consumes the commit log on its
	/// own, and settling is already a no-op when neither is present.
	#[cfg(all(feature = "sub_flow", reifydb_dst))]
	fn drain_ephemeral_subscriptions(&self, _timeout: Duration) -> Result<(), ValueError> {
		if let Err(e) = self.settle_ephemeral_subscriptions_within(SettleBudget::Default) {
			warn!(error = %e, "shutdown drain did not settle; flushing already-committed data anyway");
		}
		Ok(())
	}

	/// Single-threaded non-dst targets have no way to drive a consumer from here: there is no
	/// worker thread and no steppable actor system, so there is nothing to drain.
	#[cfg(any(not(feature = "sub_flow"), all(reifydb_single_threaded, not(reifydb_dst))))]
	fn drain_ephemeral_subscriptions(&self, _timeout: Duration) -> Result<(), ValueError> {
		Ok(())
	}
}
