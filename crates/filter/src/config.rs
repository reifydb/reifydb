// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::duration::Duration;

#[derive(Clone, Copy, Debug)]
pub struct FilterConfig {
	pub interval: Duration,
	pub scan_budget: usize,
	pub fill_trigger: f64,
	pub stale_trigger: f64,
	pub stale_fill: f64,
}

impl Default for FilterConfig {
	fn default() -> Self {
		Self {
			interval: Duration::from_seconds_const(30),
			scan_budget: 4096,
			fill_trigger: 0.4,
			stale_trigger: 2.0,
			stale_fill: 0.3,
		}
	}
}
