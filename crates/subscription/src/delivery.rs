// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_transaction_api::staged::StagedCommit;
use reifydb_value::{error::Diagnostic, value::duration::Duration};
use tokio::sync::Notify;

#[derive(Debug)]
pub enum DeliveryResult {
	Delivered,

	Disconnected,
}

pub trait EphemeralSubscriptionDelivery: Send + Sync {
	fn try_deliver(&self, ephemeral_subscription: &EphemeralSubscriptionId, commit: StagedCommit)
	-> DeliveryResult;

	fn active_ephemeral_subscriptions(&self) -> Vec<EphemeralSubscriptionId>;

	fn active_ephemeral_subscriptions_into(&self, out: &mut Vec<EphemeralSubscriptionId>) {
		out.extend(self.active_ephemeral_subscriptions());
	}

	fn flush(&self) -> Option<Duration> {
		None
	}

	fn take_ended(&self) -> Vec<EphemeralSubscriptionId> {
		Vec::new()
	}

	fn terminate(&self, _ephemeral_subscription: &EphemeralSubscriptionId, _diagnostic: Diagnostic) {}

	fn register_waker(&self, _waker: Arc<Notify>) {}

	fn simulated_clock(&self) -> bool {
		false
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DurableConsumerId(pub u64);

impl DurableConsumerId {
	const PREFIX: &str = "d-";

	pub fn format(&self) -> String {
		format!("{}{}", Self::PREFIX, self.0)
	}

	pub fn parse(raw: &str) -> Option<Self> {
		let digits = raw.strip_prefix(Self::PREFIX)?;
		if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
			return None;
		}
		digits.parse::<u64>().ok().map(Self)
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DurableDelivery {
	Delivered,

	Disconnected,

	EncodeFailed {
		message: String,
	},
}

pub trait DurableSubscriptionDelivery: Send + Sync {
	fn deliver_records(
		&self,
		consumer: DurableConsumerId,
		layout: Arc<RowLayout>,
		rows: Vec<Row>,
	) -> DurableDelivery;

	fn deliver_closed(&self, consumer: DurableConsumerId, reason: Option<Diagnostic>) -> DurableDelivery;

	fn is_busy(&self) -> bool;
}
