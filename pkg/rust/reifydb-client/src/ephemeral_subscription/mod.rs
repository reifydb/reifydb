// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{duration::Duration, ephemeral_subscription::hydration_rows::HydrationRows};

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

#[derive(Debug, Clone)]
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
pub struct EphemeralSubscriptionConfig {
	pub hydration: HydrationConfig,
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
