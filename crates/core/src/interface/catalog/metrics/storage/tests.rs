// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_storage_stats_insert() {
	let mut stats = MultiStorageMetrics::new();
	stats.record_insert(10, 100);

	assert_eq!(stats.estimated_current_key_bytes, 10);
	assert_eq!(stats.estimated_current_value_bytes, 100);
	assert_eq!(stats.estimated_current_count, 1);
	assert_eq!(stats.estimated_historical_key_bytes, 0);
	assert_eq!(stats.estimated_historical_count, 0);
	assert_eq!(stats.estimated_total_bytes(), 110);
}

#[test]
fn test_storage_stats_update() {
	let mut stats = MultiStorageMetrics::new();
	stats.record_insert(10, 100);
	stats.record_update(10, 150, 10, 100);

	assert_eq!(stats.estimated_current_key_bytes, 10);
	assert_eq!(stats.estimated_current_value_bytes, 150);
	assert_eq!(stats.estimated_current_count, 1);

	assert_eq!(stats.estimated_historical_key_bytes, 10);
	assert_eq!(stats.estimated_historical_value_bytes, 100);
	assert_eq!(stats.estimated_historical_count, 1);

	assert_eq!(stats.estimated_total_bytes(), 270);
}

#[test]
fn a_delete_leaves_the_tombstone_on_the_current_side_where_the_store_puts_it() {
	let mut stats = MultiStorageMetrics::new();
	stats.record_insert(10, 100);
	stats.record_delete(10, 10, 100);

	assert_eq!(stats.estimated_current_count, 1, "the tombstone is the key's current version");
	assert_eq!(stats.estimated_current_key_bytes, 10, "the tombstone still costs its key");
	assert_eq!(stats.estimated_current_value_bytes, 0, "a tombstone carries no value");

	assert_eq!(stats.estimated_historical_count, 1, "only the pre-image moved to historical");
	assert_eq!(stats.estimated_historical_key_bytes, 10);
	assert_eq!(stats.estimated_historical_value_bytes, 100);
}

#[test]
fn sweeping_a_deleted_key_returns_both_counters_to_zero() {
	let mut stats = MultiStorageMetrics::new();
	stats.record_insert(10, 100);
	stats.record_delete(10, 10, 100);

	stats.record_eviction(10, 0, true);
	stats.record_eviction(10, 100, false);

	assert_eq!(stats.estimated_current_count, 0, "the tombstone was swept");
	assert_eq!(stats.estimated_historical_count, 0, "the pre-image was swept");
	assert_eq!(stats.estimated_total_count(), 0, "a fully swept key must leave no residue in either tier");
}

#[test]
fn an_eviction_returns_the_bytes_the_write_that_created_them_charged() {
	let mut stats = MultiStorageMetrics::new();
	stats.record_insert(10, 100);
	stats.record_update(10, 150, 10, 100);

	assert_eq!(stats.estimated_current_count, 1, "precondition: one live version");
	assert_eq!(stats.estimated_historical_count, 1, "precondition: one superseded version");

	stats.record_eviction(10, 100, false);
	assert_eq!(stats.estimated_historical_count, 0, "the superseded version left the tier");
	assert_eq!(stats.estimated_historical_key_bytes, 0);
	assert_eq!(stats.estimated_historical_value_bytes, 0);
	assert_eq!(stats.estimated_current_count, 1, "evicting history must not disturb the live version");

	stats.record_eviction(10, 150, true);
	assert_eq!(stats.estimated_current_count, 0, "the live version left the tier too");
	assert_eq!(stats.estimated_current_key_bytes, 0);
	assert_eq!(stats.estimated_current_value_bytes, 0);
	assert_eq!(stats.estimated_total_bytes(), 0, "a fully swept tier reports no bytes");
}

#[test]
fn evicting_more_than_was_recorded_clamps_instead_of_wrapping() {
	let mut stats = MultiStorageMetrics::new();
	stats.record_insert(10, 100);

	stats.record_eviction(10, 100, true);
	stats.record_eviction(10, 100, true);

	assert_eq!(stats.estimated_current_count, 0);
	assert_eq!(stats.estimated_current_key_bytes, 0);
	assert_eq!(stats.estimated_current_value_bytes, 0);
}
