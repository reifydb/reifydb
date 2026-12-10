// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::identity::IdentityId;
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
