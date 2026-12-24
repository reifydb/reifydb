// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::durable_subscription::{
	DurableSubscriptionConsumerStats, DurableSubscriptionInspector,
};

use crate::consumer::DurableSubscriptionConsumers;

pub(crate) struct DurableSubscriptionInspectorImpl {
	pub(crate) consumers: DurableSubscriptionConsumers,
}

impl DurableSubscriptionInspector for DurableSubscriptionInspectorImpl {
	fn durable_subscription_consumers(&self) -> Vec<DurableSubscriptionConsumerStats> {
		self.consumers.consumer_stats()
	}
}
