// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_rql_syntax::print::map::SourceMap;
use reifydb_value::{
	error::ValueError,
	value::{
		duration::Duration,
		ephemeral_subscription::{hydrate_rows::HydrateRows, rows_max::RowsMax},
	},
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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EphemeralSubscriptionRows {
	pub hydrate: Option<HydrateRows>,
	pub rows_max: Option<RowsMax>,
}

impl EphemeralSubscriptionRows {
	pub fn held_max(&self) -> Option<RowsMax> {
		self.rows_max.or(self.hydrate.map(|hydrate| RowsMax::new(hydrate.rows())))
	}

	pub fn start_rows(&self) -> Option<HydrateRows> {
		let hydrate = self.hydrate?;
		Some(match self.rows_max {
			Some(rows_max) => HydrateRows::new(hydrate.rows().min(rows_max.rows())),
			None => hydrate,
		})
	}
}

#[derive(Debug, Clone, Default)]
pub struct EphemeralSubscribeOptions {
	pub rows: EphemeralSubscriptionRows,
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
