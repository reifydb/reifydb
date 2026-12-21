// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_rql_syntax::print::map::SourceMap;
use reifydb_value::{
	error::ValueError,
	value::{duration::Duration, ephemeral_subscription::hydration_rows::HydrationRows},
};

use crate::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;

pub trait EphemeralSubscriptionInspector: Send + Sync {
	fn inspect(&self, id: EphemeralSubscriptionId) -> Result<Option<(RowLayout, Vec<Row>)>, ValueError>;

	fn active_ephemeral_subscriptions(&self) -> Vec<EphemeralSubscriptionId>;

	fn ephemeral_subscription_stats(&self) -> Vec<EphemeralSubscriptionStats>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EphemeralSubscriptionStats {
	pub id: EphemeralSubscriptionId,
	pub capacity: u64,
	pub pending: u64,
	pub overrun: Option<u16>,
	pub hydrating: bool,
}

pub type EphemeralSubscriptionInspectorRef = Arc<dyn EphemeralSubscriptionInspector>;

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
pub struct EphemeralSubscribeOptions {
	pub hydration: HydrationConfig,
	pub throttle: Option<Duration>,
	pub linger: Option<Duration>,
}

pub enum EphemeralSubscribeOutcome {
	Local {
		id: EphemeralSubscriptionId,
	},
	Remote {
		address: String,
		body: String,
		map: SourceMap,
		token: Option<String>,
	},
}
