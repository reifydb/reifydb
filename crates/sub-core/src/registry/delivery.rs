// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, sync::Arc};

use reifydb_codec::{
	frame::Frame,
	row::{layout::RowLayout, view::Row},
};
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_subscription::delivery::{DeliveryResult, EphemeralSubscriptionDelivery};
use reifydb_value::{
	error::Diagnostic,
	value::{diff_type::DiffType, duration::Duration},
};
use tokio::sync::Notify;
use tracing::{instrument, warn};

use crate::{
	registry::{CloseCause, EphemeralSubscriptionRegistry},
	wire_sink::WireSink,
};

impl<S: WireSink> EphemeralSubscriptionDelivery for EphemeralSubscriptionRegistry<S> {
	fn try_deliver(
		&self,
		ephemeral_subscription_id: &EphemeralSubscriptionId,
		op: DiffType,
		layout: Arc<RowLayout>,
		rows: Vec<Row>,
	) -> DeliveryResult {
		let Some(mut state) = self.ephemeral_subscriptions.get_mut(ephemeral_subscription_id) else {
			return DeliveryResult::Disconnected;
		};
		if let Some(buffer) = state.warming.as_mut() {
			buffer.push((op, layout, rows));
			return DeliveryResult::Delivered;
		}
		let frame = Frame::new(&layout, rows).unwrap_or_else(|error| {
			panic!(
				"subscription {} staged rows do not collect into a frame: {error}",
				ephemeral_subscription_id.0
			)
		});
		let now = self.clock.now().to_millis();
		state.pending.push(frame.with_op(op), now);
		DeliveryResult::Delivered
	}

	fn active_ephemeral_subscriptions(&self) -> Vec<EphemeralSubscriptionId> {
		let mut out = Vec::new();
		self.active_ephemeral_subscriptions_into(&mut out);
		out
	}

	fn active_ephemeral_subscriptions_into(&self, out: &mut Vec<EphemeralSubscriptionId>) {
		out.extend(self.ephemeral_subscriptions.iter().filter(|entry| !entry.remote).map(|entry| *entry.key()));
	}

	fn register_waker(&self, waker: Arc<Notify>) {
		self.wakers.lock().push(waker);
	}

	fn simulated_clock(&self) -> bool {
		self.clock.is_mock()
	}

	#[instrument(name = "server::flush", level = "debug", skip_all)]
	fn flush(&self) -> Option<Duration> {
		let now = self.clock.now().to_millis();
		let mut next_deadline: Option<i64> = None;
		self.flush_due(now, &mut next_deadline);
		next_deadline.map(|ms| Duration::from_milliseconds(ms).unwrap())
	}

	fn take_ended(&self) -> Vec<EphemeralSubscriptionId> {
		mem::take(&mut *self.ended.lock())
	}

	fn terminate(&self, ephemeral_subscription_id: &EphemeralSubscriptionId, diagnostic: Diagnostic) {
		self.end(*ephemeral_subscription_id, CloseCause::Terminated(diagnostic));
	}
}
