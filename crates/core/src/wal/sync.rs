// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::duration::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalMode {
	Async {
		interval: Duration,
	},
	Sync,
	CheckpointSync,
	Off,
}

impl Default for WalMode {
	fn default() -> Self {
		WalMode::Async {
			interval: Duration::from_seconds_const(1),
		}
	}
}
