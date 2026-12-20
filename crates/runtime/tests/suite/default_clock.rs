// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::{
	actor::system::ActorSystem,
	pool::{PoolConfig, Pools},
};
use reifydb_testing::run::TestRuntimeConfig;

#[test]
fn a_default_config_starts_a_mock_clock_at_the_seed_zero_time() {
	// without a mock default an unconfigured database panics the dst actor system at boot
	let default = TestRuntimeConfig::default().clock;
	assert!(default.is_mock(), "the dst default clock must be a mock clock");
	assert_eq!(
		default.now(),
		TestRuntimeConfig::default().seeded(0).clock.now(),
		"no clock set must start where seed zero starts"
	);
	ActorSystem::new(Pools::new(PoolConfig::default()), default);
}
