// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_tier_stats() {
	let mut tier_stats = TieredStorageMetrics::new();
	tier_stats.get_mut(Tier::Buffer).record_insert(10, 100);
	tier_stats.get_mut(Tier::Persistent).record_insert(20, 200);

	assert_eq!(tier_stats.buffer.estimated_total_bytes(), 110);
	assert_eq!(tier_stats.persistent.estimated_total_bytes(), 220);
	assert_eq!(tier_stats.estimated_total_bytes(), 330);
}
