// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_value::{
	error::Diagnostic,
	value::{diff_type::DiffType, duration::Duration},
};
use tokio::sync::Notify;

#[derive(Debug)]
pub enum DeliveryResult {
	Delivered,

	Disconnected,
}

pub trait EphemeralSubscriptionDelivery: Send + Sync {
	fn try_deliver(
		&self,
		ephemeral_subscription: &EphemeralSubscriptionId,
		op: DiffType,
		layout: Arc<RowLayout>,
		rows: Vec<Row>,
	) -> DeliveryResult;

	fn active_ephemeral_subscriptions(&self) -> Vec<EphemeralSubscriptionId>;

	fn active_ephemeral_subscriptions_into(&self, out: &mut Vec<EphemeralSubscriptionId>) {
		out.extend(self.active_ephemeral_subscriptions());
	}

	fn flush(&self) -> Option<Duration> {
		None
	}

	fn terminate(&self, _ephemeral_subscription: &EphemeralSubscriptionId, _diagnostic: Diagnostic) {}

	fn register_waker(&self, _waker: Arc<Notify>) {}

	fn simulated_clock(&self) -> bool {
		false
	}
}
