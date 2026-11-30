// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

fn ms(millis: u64) -> Duration {
	Duration::from_milliseconds_const(millis as i64)
}

#[test]
fn the_rolling_span_is_the_size_extended_by_the_lag() {
	assert_eq!(RollingOverTime::new(ms(5_000), ms(0)).span(), ms(5_000));
	assert_eq!(RollingOverTime::new(ms(5_000), ms(2_000)).span(), ms(7_000));
}
