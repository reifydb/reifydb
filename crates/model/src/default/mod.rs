// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(feature = "testing")]
use std::sync::OnceLock;

pub mod commit;
pub mod durable_subscription;
pub mod ephemeral_subscription;
pub mod flow;
pub mod lifecycle;
pub mod metrics;
pub mod query;
pub mod queue;
pub mod store;
pub mod threads;
pub mod wal;

#[cfg(feature = "testing")]
static TESTING: OnceLock<bool> = OnceLock::new();

#[cfg(feature = "testing")]
pub fn testing() -> bool {
	*TESTING.get_or_init(|| true)
}

#[cfg(not(feature = "testing"))]
pub const fn testing() -> bool {
	false
}

#[cfg(feature = "testing")]
pub fn use_production() {
	assert!(
		!*TESTING.get_or_init(|| false),
		"the production defaults must be chosen before the first default is read"
	);
}
