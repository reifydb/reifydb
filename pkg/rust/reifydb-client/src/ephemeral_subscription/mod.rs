// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	duration::Duration,
	ephemeral_subscription::{hydrate_rows::HydrateRows, rows_max::RowsMax},
};

#[derive(Debug, Clone, Copy)]
pub struct Throttle(Duration);

impl Throttle {
	pub fn new(duration: Duration) -> Self {
		if duration.is_negative() {
			panic!("throttle must not be negative");
		}
		Self(duration)
	}

	pub fn duration(&self) -> Duration {
		self.0
	}
}

#[derive(Debug, Clone, Copy)]
pub struct Linger(Duration);

impl Linger {
	pub fn new(duration: Duration) -> Self {
		if duration.is_negative() {
			panic!("linger must not be negative");
		}
		Self(duration)
	}

	pub fn duration(&self) -> Duration {
		self.0
	}
}

#[derive(Debug, Clone, Default)]
pub struct EphemeralSubscriptionConfig {
	pub hydrate: Option<HydrateRows>,
	pub rows_max: Option<RowsMax>,
	pub throttle: Option<Throttle>,
	pub linger: Option<Linger>,
}

#[derive(Debug, Clone)]
pub struct EphemeralSubscribeItem<'a> {
	pub rql: &'a str,
	pub config: EphemeralSubscriptionConfig,
}

impl<'a> EphemeralSubscribeItem<'a> {
	pub fn new(rql: &'a str, config: EphemeralSubscriptionConfig) -> Self {
		Self {
			rql,
			config,
		}
	}
}

#[cfg(test)]
mod tests;
