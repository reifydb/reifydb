// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_sub_core::host::EphemeralSubscribeContext;
use reifydb_testing::engine::TestEngine;
use reifydb_value::value::{duration::Duration, ephemeral_subscription::rows_max::RowsMax};

fn seconds(seconds: i64) -> Duration {
	Duration::from_seconds(seconds).unwrap()
}

#[test]
fn a_throttle_or_linger_above_the_server_limit_is_cut_to_it() {
	// Added to the clock uncut, a very long wait overflows and stops the server.
	let engine = TestEngine::new();
	let engine = engine.inner();
	let context = EphemeralSubscribeContext::new(
		engine.clone(),
		engine.clock().clone(),
		engine.rng().clone(),
		RowsMax::new(100),
		RowsMax::new(25),
		seconds(1),
		seconds(1),
		seconds(60),
		seconds(50),
	);
	let years = Duration::from_years(200_000).unwrap();
	assert_eq!(
		(context.clamp_throttle(Some(years)), context.clamp_linger(Some(years))),
		(seconds(60), seconds(50))
	);
	assert_eq!(context.clamp_throttle(Some(seconds(60))), seconds(60));
	assert_eq!(context.clamp_throttle(Some(seconds(30))), seconds(30));
	assert_eq!(context.clamp_throttle(None), Duration::zero());
}
