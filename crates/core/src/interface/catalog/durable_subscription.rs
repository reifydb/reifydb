// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::value::{datetime::DateTime, identity::IdentityId};
use serde::{Deserialize, Serialize};

use crate::interface::catalog::id::object::{DurableSubscriptionId, NamespaceId, ViewId};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DurableSubscription {
	pub id: DurableSubscriptionId,
	pub namespace: NamespaceId,
	pub name: String,
	pub owner: IdentityId,
	pub view: ViewId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableSubscriptionConsumerStats {
	pub subscription: DurableSubscriptionId,
	pub consumer_id: String,
	pub identity: IdentityId,
	pub worker: String,
	pub since: DateTime,
}

pub trait DurableSubscriptionInspector: Send + Sync {
	fn durable_subscription_consumers(&self) -> Vec<DurableSubscriptionConsumerStats>;
}

pub type DurableSubscriptionInspectorRef = Arc<dyn DurableSubscriptionInspector>;
