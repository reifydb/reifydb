// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_value::{
	error::ValueError,
	value::{duration::Duration, subscription::hydration_rows::HydrationRows},
};

use crate::interface::catalog::id::subscription::SubscriptionId;

pub trait SubscriptionInspector: Send + Sync {
	fn inspect(&self, id: SubscriptionId) -> Result<Option<(RowLayout, Vec<Row>)>, ValueError>;

	fn active_subscriptions(&self) -> Vec<SubscriptionId>;
}

pub type SubscriptionInspectorRef = Arc<dyn SubscriptionInspector>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HydrationConfig {
	pub enabled: bool,
	pub rows_max: Option<HydrationRows>,
}

impl Default for HydrationConfig {
	fn default() -> Self {
		Self {
			enabled: true,
			rows_max: None,
		}
	}
}

#[derive(Debug, Clone, Default)]
pub struct SubscribeOptions {
	pub hydration: HydrationConfig,
	pub throttle: Option<Duration>,
	pub linger: Option<Duration>,
}

pub enum SubscribeOutcome {
	Local {
		id: SubscriptionId,
	},
	Remote {
		address: String,
		body: String,
		token: Option<String>,
	},
}
