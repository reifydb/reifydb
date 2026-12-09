// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::interface::catalog::id::subscription::SubscriptionId;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_subscription::delivery::{DeliveryResult, SubscriptionDelivery};
use reifydb_value::{
	error::Diagnostic,
	value::{diff_type::DiffType, duration::Duration, frame::frame::Frame},
};
use tokio::sync::Notify;
use tracing::{instrument, warn};

use crate::{
	registry::{CloseCause, SubscriptionRegistry},
	wire_sink::WireSink,
};

impl<S: WireSink> SubscriptionDelivery for SubscriptionRegistry<S> {
	fn try_deliver(
		&self,
		subscription_id: &SubscriptionId,
		op: DiffType,
		layout: Arc<RowLayout>,
		rows: Vec<Row>,
	) -> DeliveryResult {
		let Some(mut state) = self.subscriptions.get_mut(subscription_id) else {
			return DeliveryResult::Disconnected;
		};
		if let Some(buffer) = state.warming.as_mut() {
			buffer.push((op, layout, rows));
			return DeliveryResult::Delivered;
		}
		let columns = collect_batch(&layout, &rows).unwrap_or_else(|error| {
			panic!("subscription {} staged rows do not collect into a frame: {error}", subscription_id.0)
		});
		let now = self.clock.now().to_millis();
		state.pending.push(Frame::from(columns).with_op(op), now);
		DeliveryResult::Delivered
	}

	fn active_subscriptions(&self) -> Vec<SubscriptionId> {
		let mut out = Vec::new();
		self.active_subscriptions_into(&mut out);
		out
	}

	fn active_subscriptions_into(&self, out: &mut Vec<SubscriptionId>) {
		out.extend(self.subscriptions.iter().filter(|entry| !entry.remote).map(|entry| *entry.key()));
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

	fn terminate(&self, subscription_id: &SubscriptionId, diagnostic: Diagnostic) {
		self.end(*subscription_id, CloseCause::Terminated(diagnostic));
	}
}
