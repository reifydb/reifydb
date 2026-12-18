// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub const TESTING: bool = cfg!(feature = "testing");

pub mod query {
	use reifydb_value::byte_size::ByteSize;

	pub const ORACLE_WINDOW_SIZE: u64 = 500;
	pub const ORACLE_WINDOW_SIZE_TESTING: u64 = 16;
	pub const ORACLE_LSN_STEP: u64 = 4096;

	pub const ROW_BATCH_SIZE: u16 = 128;
	pub const ROW_BATCH_SIZE_TESTING: u16 = 4;

	pub const MEMORY_LIMIT: ByteSize = ByteSize::from_gib(1);
	pub const MEMORY_LIMIT_TESTING: ByteSize = ByteSize::from_mib(1);
}

pub mod lifecycle {
	use reifydb_value::value::duration::Duration;

	pub const EVICT_INTERVAL: Duration = Duration::from_seconds_const(60);
	pub const EVICT_INTERVAL_TESTING: Duration = Duration::from_seconds_const(60);

	pub const EVICT_BATCH_SIZE: u64 = 1024;
	pub const EVICT_BATCH_SIZE_TESTING: u64 = 4;

	pub const EVICT_MAX_BATCHES_PER_TICK: u64 = 8;
	pub const EVICT_MAX_BATCHES_PER_TICK_TESTING: u64 = 2;

	pub const STARTUP_DELAY: Duration = Duration::from_seconds_const(300);
	pub const STARTUP_DELAY_TESTING: Duration = Duration::from_seconds_const(300);

	pub const HISTORY_HORIZON_MIN: Duration = Duration::from_hours_const(7 * 24);
	pub const HISTORY_HORIZON_MIN_TESTING: Duration = Duration::from_hours_const(7 * 24);

	pub const EPOCH_BUCKET_INTERVAL: Duration = Duration::from_seconds_const(60);
	pub const EPOCH_BUCKET_INTERVAL_TESTING: Duration = Duration::from_seconds_const(60);

	pub const HISTORICAL_GC_BATCH_SIZE: u64 = 50_000;
	pub const HISTORICAL_GC_BATCH_SIZE_TESTING: u64 = 16;

	pub const HISTORICAL_GC_INTERVAL: Duration = Duration::from_seconds_const(30);
	pub const HISTORICAL_GC_INTERVAL_TESTING: Duration = Duration::from_seconds_const(30);
}

pub mod ephemeral_subscription {
	use reifydb_value::{byte_size::ByteSize, value::duration::Duration};

	pub const LOAD_BATCH: ByteSize = ByteSize::from_mib(8);
	pub const LOAD_BATCH_TESTING: ByteSize = ByteSize::from_kib(16);

	pub const WAIT_TIMEOUT: Duration = Duration::from_seconds_const(30);
	pub const WAIT_TIMEOUT_TESTING: Duration = Duration::from_seconds_const(30);
}

pub mod store {
	use reifydb_value::{byte_size::ByteSize, value::duration::Duration};

	pub const MULTI_POINT_BUFFER_TOTAL: ByteSize = ByteSize::from_mib(64);
	pub const MULTI_POINT_BUFFER_TOTAL_TESTING: ByteSize = ByteSize::from_kib(32);

	pub const MULTI_RANGE_BUFFER_TOTAL: ByteSize = ByteSize::from_mib(64);
	pub const MULTI_RANGE_BUFFER_TOTAL_TESTING: ByteSize = ByteSize::from_kib(32);

	pub const MULTI_POINT_BUFFER_SHARDS: u16 = 16;
	pub const MULTI_POINT_BUFFER_SHARDS_TESTING: u16 = 2;

	pub const MULTI_RANGE_BUFFER_SHARDS: u16 = 16;
	pub const MULTI_RANGE_BUFFER_SHARDS_TESTING: u16 = 2;

	pub const MULTI_FLUSH_INTERVAL: Duration = Duration::from_seconds_const(60);
	pub const MULTI_FLUSH_INTERVAL_TESTING: Duration = Duration::from_seconds_const(60);

	pub const COMMIT_MERGE_INTERVAL: Duration = Duration::from_seconds_const(1);
	pub const COMMIT_MERGE_INTERVAL_TESTING: Duration = Duration::from_seconds_const(1);

	pub const MULTI_FLUSH_BUDGET: ByteSize = ByteSize::from_mib(4);
	pub const MULTI_FLUSH_BUDGET_TESTING: ByteSize = ByteSize::from_kib(16);

	pub const MULTI_WAL_AUTOCHECKPOINT_PAGES: u64 = 50_000;
	pub const MULTI_WAL_AUTOCHECKPOINT_PAGES_TESTING: u64 = 64;

	pub const OPERATOR_RANGE_TIER: ByteSize = ByteSize::from_mib(1);
	pub const OPERATOR_RANGE_TIER_TESTING: ByteSize = ByteSize::from_kib(32);

	pub const OPERATOR_RANGE_RELIEF_INTERVAL: Duration = Duration::from_seconds_const(1);

	pub const OPERATOR_RESIDENT_BUDGET: ByteSize = ByteSize::from_mib(128);
	pub const OPERATOR_RESIDENT_BUDGET_TESTING: ByteSize = ByteSize::from_kib(64);

	pub const OPERATOR_RESIDENT_ENTRIES: u64 = 1_000_000;
	pub const OPERATOR_RESIDENT_ENTRIES_TESTING: u64 = 640;

	pub const OPERATOR_RESIDENT_TOMBSTONES: u64 = 128_000;
	pub const OPERATOR_RESIDENT_TOMBSTONES_TESTING: u64 = 640;

	pub const OPERATOR_DIRTY_BUDGET: ByteSize = ByteSize::from_mib(128);
	pub const OPERATOR_DIRTY_BUDGET_TESTING: ByteSize = ByteSize::from_kib(64);

	pub const OPERATOR_RESIDENT_FLUSH_EVERY: Duration = Duration::from_seconds_const(300);
	pub const OPERATOR_RESIDENT_FLUSH_EVERY_TESTING: Duration = Duration::from_seconds_const(60);
	pub const SINGLE_FLUSH_EVERY: Duration = Duration::from_seconds_const(5);
	pub const SINGLE_FLUSH_EVERY_TESTING: Duration = Duration::from_seconds_const(5);
	pub const COMMIT_LOG_CHECKPOINT_INTERVAL: Duration = Duration::from_seconds_const(1);

	pub const OPERATOR_FILTER_KEYS_MIN: u64 = 16_000_000;
	pub const OPERATOR_FILTER_KEYS_MIN_TESTING: u64 = 4_096;
	pub const MULTI_FILTER_KEYS_MIN: u64 = 16_000_000;
	pub const MULTI_FILTER_KEYS_MIN_TESTING: u64 = 4_096;

	pub const OPERATOR_WAL_AUTOCHECKPOINT_PAGES: u64 = 1_000_000;
	pub const OPERATOR_WAL_AUTOCHECKPOINT_PAGES_TESTING: u64 = 64;
}

pub mod flow {
	use reifydb_value::{byte_size::ByteSize, value::duration::Duration};

	pub const TICK: Duration = Duration::from_seconds_const(1);
	pub const TICK_TESTING: Duration = Duration::from_seconds_const(1);

	pub const SAMPLE_INTERVAL: Duration = Duration::from_seconds_const(60);
	pub const SAMPLE_INTERVAL_TESTING: Duration = Duration::from_seconds_const(60);

	pub const WAKE_COALESCE: Duration = Duration::from_milliseconds_const(20);
	pub const WAKE_COALESCE_TESTING: Duration = Duration::from_milliseconds_const(20);

	pub const FULL_WAKE_INTERVAL: Duration = Duration::from_milliseconds_const(100);
	pub const FULL_WAKE_INTERVAL_TESTING: Duration = Duration::from_milliseconds_const(1);

	pub const ACTOR_BATCH_SIZE: u16 = 8;
	pub const ACTOR_BATCH_SIZE_TESTING: u16 = 8;

	pub const COMMITTER_SHARDS: u16 = 1;
	pub const COMMITTER_SHARDS_TESTING: u16 = 1;

	pub const PULL_BATCH: ByteSize = ByteSize::from_mib(8);
	pub const PULL_BATCH_TESTING: ByteSize = ByteSize::from_kib(16);

	pub const LOAD_BATCH: ByteSize = ByteSize::from_mib(8);
	pub const LOAD_BATCH_TESTING: ByteSize = ByteSize::from_kib(16);

	pub const BACKFILL_PIECE: ByteSize = ByteSize::from_mib(8);
	pub const BACKFILL_PIECE_TESTING: ByteSize = ByteSize::from_kib(16);

	pub const JOIN_PROBE_BLOCK_SIZE: u64 = 1024;
	pub const JOIN_PROBE_BLOCK_SIZE_TESTING: u64 = 16;

	pub const LOOKUP_TRACKER_ENTRIES: u64 = 1 << 20;
	pub const LOOKUP_TRACKER_ENTRIES_TESTING: u64 = 8;

	pub const LOOKUP_CACHE_ENTRIES: u64 = 1 << 18;
	pub const LOOKUP_CACHE_ENTRIES_TESTING: u64 = 8;
}

pub mod commit {
	use reifydb_value::byte_size::ByteSize;

	pub const QUEUE_MEMORY_LIMIT: ByteSize = ByteSize::from_mib(64);
	pub const QUEUE_MEMORY_LIMIT_TESTING: ByteSize = ByteSize::from_kib(64);
}

pub mod wal {
	use reifydb_value::byte_size::ByteSize;

	pub const SEGMENT_BYTES: ByteSize = ByteSize::from_mib(64);
}

pub mod threads {
	pub const ASYNC: u16 = 1;
	pub const ASYNC_TESTING: u16 = 1;

	pub const SIGNAL: u16 = 2;
	pub const SIGNAL_TESTING: u16 = 1;

	pub const STORAGE: u16 = 6;
	pub const STORAGE_TESTING: u16 = 1;

	pub const RELIEF: u16 = 1;
	pub const RELIEF_TESTING: u16 = 1;

	pub const FLOW: u16 = 2;
	pub const FLOW_TESTING: u16 = 2;

	pub const SUBSCRIPTION: u16 = 2;
	pub const SUBSCRIPTION_TESTING: u16 = 2;

	pub const TASK: u16 = 2;
	pub const TASK_TESTING: u16 = 1;

	pub const COMPUTE: u16 = 2;
	pub const COMPUTE_TESTING: u16 = 1;

	pub const MAINTENANCE: u16 = 1;
	pub const MAINTENANCE_TESTING: u16 = 1;

	pub const EPHEMERAL_SUBSCRIPTION_WORKER: u16 = 0;
	pub const EPHEMERAL_SUBSCRIPTION_WORKER_TESTING: u16 = 0;
}

pub mod metrics {
	use reifydb_value::value::duration::Duration;

	pub const FLUSH_INTERVAL: Duration = Duration::from_seconds_const(10);
	pub const FLUSH_INTERVAL_TESTING: Duration = Duration::from_seconds_const(10);

	pub const SAMPLE_INTERVAL: Duration = Duration::from_seconds_const(10);
	pub const SAMPLE_INTERVAL_TESTING: Duration = Duration::from_seconds_const(10);

	pub const SNAPSHOT_INTERVAL: Option<Duration> = None;
	pub const SNAPSHOT_INTERVAL_TESTING: Option<Duration> = None;

	pub const SNAPSHOT_TTL: Duration = Duration::from_hours_const(168);
	pub const SNAPSHOT_TTL_TESTING: Duration = Duration::from_seconds_const(3600);

	pub const SMAPS_INTERVAL: Duration = Duration::from_seconds_const(60);
	pub const SMAPS_INTERVAL_TESTING: Duration = Duration::from_seconds_const(60);
}

pub mod queue {
	use reifydb_value::value::duration::Duration;

	pub const LEASE_TIMEOUT_INTERVAL: Duration = Duration::from_seconds_const(5);
	pub const LEASE_TIMEOUT_INTERVAL_TESTING: Duration = Duration::from_seconds_const(5);

	pub const LEASE_TIMEOUT_BATCH_SIZE: u64 = 1024;
	pub const LEASE_TIMEOUT_BATCH_SIZE_TESTING: u64 = 16;

	pub const EXPIRE_INTERVAL: Duration = Duration::from_seconds_const(60);
	pub const EXPIRE_INTERVAL_TESTING: Duration = Duration::from_seconds_const(60);

	pub const EXPIRE_BATCH_SIZE: u64 = 1024;
	pub const EXPIRE_BATCH_SIZE_TESTING: u64 = 16;
}

pub mod durable_subscription {
	use reifydb_value::value::duration::Duration;

	pub const BATCH_DEFAULT: u64 = 100;
	pub const BATCH_DEFAULT_TESTING: u64 = 100;

	pub const BATCH_MAX: u64 = 10_000;
	pub const BATCH_MAX_TESTING: u64 = 10_000;

	pub const LEASE_DEFAULT: Duration = Duration::from_seconds_const(30);
	pub const LEASE_DEFAULT_TESTING: Duration = Duration::from_seconds_const(30);

	pub const LEASE_MAX: Duration = Duration::from_hours_const(1);
	pub const LEASE_MAX_TESTING: Duration = Duration::from_hours_const(1);

	pub const IDLE_CAP: Duration = Duration::from_seconds_const(60);
	pub const IDLE_CAP_TESTING: Duration = Duration::from_seconds_const(60);
}
