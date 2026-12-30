// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_engine_api::ephemeral_subscription::EphemeralSubscriptionServiceRef;
use reifydb_model::{
	error::diagnostic::ephemeral_subscription::ephemeral_subscription_lagged,
	interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId,
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_subscription::delivery::{DeliveryResult, EphemeralSubscriptionDelivery};
use reifydb_transaction_api::staged::StagedCommit;
use reifydb_value::{reifydb_assertions, value::duration::Duration};
use tokio::{
	pin, select,
	sync::{Notify, watch::Receiver},
	task::spawn_blocking,
	time::sleep,
};
use tracing::instrument;

use crate::store::{EphemeralSubscriptionStore, commits::Commits};

#[derive(Default)]
struct PollScratch {
	active: Vec<EphemeralSubscriptionId>,
	drained: Vec<StagedCommit>,
}

pub struct StoreBackedPoller {
	store: Arc<EphemeralSubscriptionStore>,
	service: EphemeralSubscriptionServiceRef,
	batch_size: usize,
	scratch: Mutex<PollScratch>,
}

impl StoreBackedPoller {
	pub fn new(
		store: Arc<EphemeralSubscriptionStore>,
		service: EphemeralSubscriptionServiceRef,
		batch_size: usize,
	) -> Self {
		Self {
			store,
			service,
			batch_size,
			scratch: Mutex::new(PollScratch::default()),
		}
	}

	#[instrument(name = "ephemeral_subscription::poll", level = "debug", skip_all)]
	pub fn poll_all(&self, delivery: &dyn EphemeralSubscriptionDelivery) -> Option<Duration> {
		let mut scratch = self.scratch.lock();
		let coord = self.store.begin_poll();

		self.reset_active(&mut scratch, delivery);

		let PollScratch {
			active,
			drained,
		} = &mut *scratch;
		let mut more = false;
		for sub_id in active.iter() {
			if self.store.is_hydrating(sub_id) {
				continue;
			}
			if let Some(diagnostic) = self.store.failure(sub_id) {
				delivery.terminate(sub_id, diagnostic);
				self.store.unregister(sub_id);
				continue;
			}
			if let Some(overrun) = self.store.overrun(sub_id) {
				delivery.terminate(
					sub_id,
					ephemeral_subscription_lagged(sub_id.0, self.store.capacity(sub_id), overrun),
				);
				self.store.unregister(sub_id);
				continue;
			}
			drained.clear();
			self.store.drain_into(sub_id, Commits::new(self.batch_size), drained);
			more |= drained.len() == self.batch_size;
			for commit in drained.drain(..) {
				match delivery.try_deliver(sub_id, commit) {
					DeliveryResult::Delivered => {}
					DeliveryResult::Disconnected => {
						self.store.unregister(sub_id);
						break;
					}
				}
			}
		}

		let next_deadline = delivery.flush();
		drop(coord);
		self.clean_up_ended(delivery.take_ended());
		match more {
			true => Some(Duration::zero()),
			false => next_deadline,
		}
	}

	fn clean_up_ended(&self, ended: Vec<EphemeralSubscriptionId>) {
		for id in ended {
			if let Err(e) = self.service.unregister_ephemeral_subscription(&id) {
				panic!("closed subscription {} could not be cleaned up: {e}", id.0);
			}
		}
	}

	#[inline]
	fn reset_active(&self, scratch: &mut PollScratch, delivery: &dyn EphemeralSubscriptionDelivery) {
		scratch.active.clear();
		reifydb_assertions! {
			let stale = scratch.active.len();
			assert!(
				stale == 0,
				"poll scratch.active must be emptied before repopulation; a leftover id from the previous \
				 poll would be delivered to again this cycle, including ids unregistered since (stale len={stale})"
			);
		}
		delivery.active_ephemeral_subscriptions_into(&mut scratch.active);
	}

	pub async fn run_loop(
		self: Arc<Self>,
		delivery: Arc<dyn EphemeralSubscriptionDelivery>,
		mut stop_rx: Receiver<bool>,
	) {
		let no_deadline = Duration::from_seconds(86_400).unwrap();
		let simulated_clock = delivery.simulated_clock();
		let wake = self.register_wakers(delivery.as_ref());
		let mut next_deadline: Option<Duration> = None;
		loop {
			let mut stop = false;
			let sleep_for = Self::sleep_for(next_deadline, no_deadline, simulated_clock);
			{
				let notified = wake.notified();
				pin!(notified);
				select! {
					biased;
					result = stop_rx.changed() => {
						stop = result.is_err() || *stop_rx.borrow();
					}
					_ = &mut notified => {}
					_ = sleep(sleep_for.to_std()), if next_deadline.is_some() => {}
				}
			}
			if stop {
				break;
			}
			let delivery_ref = delivery.clone();
			let poller = self.clone();
			next_deadline = match spawn_blocking(move || poller.poll_all(delivery_ref.as_ref())).await {
				Ok(next_deadline) => next_deadline,
				Err(e) if e.is_cancelled() => None,
				Err(e) => panic!("subscription poll failed: {e}"),
			};
		}
	}

	const SIMULATED_CLOCK_POLL_MS: i64 = 5;

	fn sleep_for(next_deadline: Option<Duration>, no_deadline: Duration, simulated_clock: bool) -> Duration {
		match next_deadline {
			Some(deadline) if simulated_clock => {
				deadline.min(Duration::from_milliseconds(Self::SIMULATED_CLOCK_POLL_MS).unwrap())
			}
			Some(deadline) => deadline,
			None => no_deadline,
		}
	}

	#[inline]
	fn register_wakers(&self, delivery: &dyn EphemeralSubscriptionDelivery) -> Arc<Notify> {
		let wake = Arc::new(Notify::new());
		self.store.register_waker(wake.clone());
		delivery.register_waker(wake.clone());
		wake
	}
}

#[cfg(test)]
mod tests;
