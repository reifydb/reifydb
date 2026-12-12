// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::default;
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_store_commit::store::CommitStore;

use super::*;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

#[test]
fn the_flush_interval_resolves_from_the_catalog() {
	// The flush actor schedules this interval once at spawn, so a value that never leaves the
	// catalog would leave every deployment on the compile-time constant and no override would have
	// any effect. With memory pressure the only other trigger, that also decides how long the
	// durable checkpoint may sit still while historical versions wait on it.
	let buffer = CommitStore::new();

	let resolved = resolve_startup_configs(&system_ctx(), &buffer, None, &[]).unwrap();
	assert_eq!(resolved.operator_flush_interval, default::store::OPERATOR_RESIDENT_FLUSH_EVERY_TESTING);

	let shortened = [(ConfigKey::OperatorResidentFlushEvery, Value::duration_seconds(5))];
	let resolved = resolve_startup_configs(&system_ctx(), &buffer, None, &shortened).unwrap();
	assert_eq!(resolved.operator_flush_interval, Duration::from_seconds_const(5));
}

#[test]
fn the_single_flush_interval_resolves_from_the_catalog() {
	// This interval bounds how long a write stays unsynced, so an override must reach the store.
	let buffer = CommitStore::new();

	let resolved = resolve_startup_configs(&system_ctx(), &buffer, None, &[]).unwrap();
	assert_eq!(resolved.single_flush_interval, default::store::SINGLE_FLUSH_EVERY_TESTING);

	let lengthened = [(ConfigKey::SingleFlushEvery, Value::duration_seconds(7200))];
	let resolved = resolve_startup_configs(&system_ctx(), &buffer, None, &lengthened).unwrap();
	assert_eq!(resolved.single_flush_interval, Duration::from_seconds_const(7200));
}

#[test]
fn a_total_below_the_shard_count_is_rejected() {
	// A total smaller than the shard count leaves every shard a zero-byte cache that silently caches
	// nothing.
	let buffer = CommitStore::new();

	for (total_key, shards_key) in [
		(ConfigKey::MultiPointBufferTotalBytes, ConfigKey::MultiPointBufferShards),
		(ConfigKey::MultiRangeBufferTotalBytes, ConfigKey::MultiRangeBufferShards),
	] {
		let overrides = [(total_key, Value::Uint64(1)), (shards_key, Value::Uint16(2))];
		let Err(err) = resolve_startup_configs(&system_ctx(), &buffer, None, &overrides) else {
			panic!("{total_key} below {shards_key} must be rejected");
		};
		let rendered = err.to_string();
		assert_eq!(err.diagnostic().code, "CA_053", "{total_key}");
		assert!(rendered.contains(&total_key.to_string()), "the error must name {total_key}: {rendered}");
	}
}

#[test]
fn a_total_equal_to_the_shard_count_is_accepted() {
	// The bound is inclusive; rejecting one byte per shard would refuse the smallest valid cache.
	let buffer = CommitStore::new();

	let overrides = [
		(ConfigKey::MultiPointBufferTotalBytes, Value::Uint64(2)),
		(ConfigKey::MultiPointBufferShards, Value::Uint16(2)),
	];
	let resolved = resolve_startup_configs(&system_ctx(), &buffer, None, &overrides).unwrap();
	assert_eq!(resolved.multi_point.unwrap().total_bytes, Some(ByteSize::from_bytes(2)));
}

#[test]
fn the_totals_and_shard_counts_resolve_from_the_catalog() {
	// A hard-coded shard count would ignore the override.
	let buffer = CommitStore::new();

	let overrides = [
		(ConfigKey::MultiPointBufferTotalBytes, Value::Uint64(ByteSize::from_mib(64).as_bytes())),
		(ConfigKey::MultiPointBufferShards, Value::Uint16(16)),
		(ConfigKey::MultiRangeBufferTotalBytes, Value::Uint64(ByteSize::from_mib(32).as_bytes())),
		(ConfigKey::MultiRangeBufferShards, Value::Uint16(8)),
	];
	let resolved = resolve_startup_configs(&system_ctx(), &buffer, None, &overrides).unwrap();

	let point = resolved.multi_point.unwrap();
	assert_eq!((point.total_bytes, point.shards), (Some(ByteSize::from_mib(64)), 16));
	let range = resolved.multi_range.unwrap();
	assert_eq!((range.total_bytes, range.shards), (Some(ByteSize::from_mib(32)), 8));
}
