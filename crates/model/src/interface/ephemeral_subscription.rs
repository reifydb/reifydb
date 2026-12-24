// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use crate::interface::catalog::{id::ephemeral_subscription::EphemeralSubscriptionId, object::ObjectId};

#[derive(Debug, Clone)]
pub struct EphemeralSubscriptionPositionRow {
	pub ephemeral_subscription_id: EphemeralSubscriptionId,

	pub object_id: ObjectId,

	pub lag: u64,
}

#[derive(Clone)]
pub struct EphemeralSubscriptionPositionSampler {
	fetch: Arc<dyn Fn() -> Vec<EphemeralSubscriptionPositionRow> + Send + Sync>,
}

impl EphemeralSubscriptionPositionSampler {
	pub fn new<F>(fetch: F) -> Self
	where
		F: Fn() -> Vec<EphemeralSubscriptionPositionRow> + Send + Sync + 'static,
	{
		Self {
			fetch: Arc::new(fetch),
		}
	}

	pub fn all(&self) -> Vec<EphemeralSubscriptionPositionRow> {
		(self.fetch)()
	}
}
