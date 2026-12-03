// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, duration::Duration, value_type::ValueType};

use crate::{
	default,
	interface::catalog::config::{ConfigKey, ConfigProfile, active_config_profile},
};
impl ConfigKey {
	pub fn all() -> &'static [Self] {
		&[
			Self::OracleWindowSize,
			Self::OracleLsnStep,
			Self::QueryRowBatchSize,
			Self::QueryBytes,
			Self::ExpireInterval,
			Self::ExpireBatchSize,
			Self::ExpireMaxBatchesPerTick,
			Self::EpochBucketInterval,
			Self::LifecycleStartupDelay,
			Self::MinHistoryHorizon,
			Self::HistoricalGcBatchSize,
			Self::HistoricalGcInterval,
			Self::MultiPointBufferTotalBytes,
			Self::MultiRangeBufferTotalBytes,
			Self::OperatorRangeTierBytes,
			Self::MultiPointBufferShards,
			Self::MultiRangeBufferShards,
			Self::MultiFlushInterval,
			Self::MultiFlushSliceBytes,
			Self::MultiWalAutocheckpoint,
			Self::OperatorResidentBytes,
			Self::OperatorDirtyBytes,
			Self::OperatorResidentFlushEvery,
			Self::OperatorWalAutocheckpoint,
			Self::FlowTick,
			Self::FlowSampleInterval,
			Self::FlowWakeCoalesce,
			Self::FlowFullWakeInterval,
			Self::FlowActorBatchSize,
			Self::FlowCommitterShards,
			Self::CommitQueueBytes,
			Self::FlowPullBatchBytes,
			Self::FlowLoadBatchBytes,
			Self::SubscriptionLoadBatchBytes,
			Self::SubscriptionWaitTimeout,
			Self::FlowJoinProbeBlockSize,
			Self::FlowLookupTrackerEntries,
			Self::FlowLookupCacheEntries,
			Self::ThreadsAsync,
			Self::ThreadsCoordination,
			Self::ThreadsFlow,
			Self::ThreadsTask,
			Self::ThreadsCompute,
			Self::ThreadsMaintenance,
			Self::SubscriptionWorkerThreads,
			Self::MetricsFlushInterval,
			Self::MetricsSampleInterval,
			Self::MetricsSnapshotInterval,
			Self::MetricsSnapshotTtl,
			Self::QueueLeaseTimeoutInterval,
			Self::QueueLeaseTimeoutBatchSize,
			Self::QueueExpireInterval,
			Self::QueueExpireBatchSize,
			Self::CommitMergeInterval,
		]
	}

	fn duration_or_none(duration: Option<Duration>) -> Value {
		match duration {
			Some(duration) => Value::Duration(duration),
			None => Value::None {
				inner: ValueType::Duration,
			},
		}
	}

	pub fn value_default(&self) -> Value {
		match active_config_profile() {
			ConfigProfile::Production => self.production_value(),
			ConfigProfile::Testing => self.testing_value(),
		}
	}

	pub fn production_value(&self) -> Value {
		match self {
			Self::OracleWindowSize => Value::Uint8(default::query::ORACLE_WINDOW_SIZE),
			Self::OracleLsnStep => Value::Uint8(default::query::ORACLE_LSN_STEP),
			Self::QueryRowBatchSize => Value::Uint2(default::query::ROW_BATCH_SIZE),
			Self::QueryBytes => Value::Uint8(default::query::MEMORY_LIMIT.as_bytes()),
			Self::ExpireInterval => Value::Duration(default::lifecycle::EVICT_INTERVAL),
			Self::ExpireBatchSize => Value::Uint8(default::lifecycle::EVICT_BATCH_SIZE),
			Self::ExpireMaxBatchesPerTick => Value::Uint8(default::lifecycle::EVICT_MAX_BATCHES_PER_TICK),
			Self::EpochBucketInterval => Value::Duration(default::lifecycle::EPOCH_BUCKET_INTERVAL),
			Self::LifecycleStartupDelay => Value::Duration(default::lifecycle::STARTUP_DELAY),
			Self::MinHistoryHorizon => Value::Duration(default::lifecycle::HISTORY_HORIZON_MIN),
			Self::HistoricalGcBatchSize => Value::Uint8(default::lifecycle::HISTORICAL_GC_BATCH_SIZE),
			Self::HistoricalGcInterval => Value::Duration(default::lifecycle::HISTORICAL_GC_INTERVAL),
			Self::MultiPointBufferTotalBytes => {
				Value::Uint8(default::store::MULTI_POINT_BUFFER_TOTAL.as_bytes())
			}
			Self::MultiRangeBufferTotalBytes => {
				Value::Uint8(default::store::MULTI_RANGE_BUFFER_TOTAL.as_bytes())
			}
			Self::OperatorRangeTierBytes => Value::Uint8(default::store::OPERATOR_RANGE_TIER.as_bytes()),
			Self::MultiPointBufferShards => Value::Uint2(default::store::MULTI_POINT_BUFFER_SHARDS),
			Self::MultiRangeBufferShards => Value::Uint2(default::store::MULTI_RANGE_BUFFER_SHARDS),
			Self::MultiFlushInterval => Value::Duration(default::store::MULTI_FLUSH_INTERVAL),
			Self::MultiFlushSliceBytes => Value::Uint8(default::store::MULTI_FLUSH_BUDGET.as_bytes()),
			Self::MultiWalAutocheckpoint => Value::Uint8(default::store::MULTI_WAL_AUTOCHECKPOINT_PAGES),
			Self::OperatorResidentBytes => {
				Value::Uint8(default::store::OPERATOR_RESIDENT_BUDGET.as_bytes())
			}
			Self::OperatorDirtyBytes => Value::Uint8(default::store::OPERATOR_DIRTY_BUDGET.as_bytes()),
			Self::OperatorResidentFlushEvery => {
				Value::Duration(default::store::OPERATOR_RESIDENT_FLUSH_EVERY)
			}
			Self::OperatorWalAutocheckpoint => {
				Value::Uint8(default::store::OPERATOR_WAL_AUTOCHECKPOINT_PAGES)
			}
			Self::FlowTick => Value::Duration(default::flow::TICK),
			Self::FlowSampleInterval => Value::Duration(default::flow::SAMPLE_INTERVAL),
			Self::FlowWakeCoalesce => Value::Duration(default::flow::WAKE_COALESCE),
			Self::FlowFullWakeInterval => Value::Duration(default::flow::FULL_WAKE_INTERVAL),
			Self::FlowActorBatchSize => Value::Uint2(default::flow::ACTOR_BATCH_SIZE),
			Self::FlowCommitterShards => Value::Uint2(default::flow::COMMITTER_SHARDS),
			Self::CommitQueueBytes => Value::Uint8(default::commit::QUEUE_MEMORY_LIMIT.as_bytes()),
			Self::FlowPullBatchBytes => Value::Uint8(default::flow::PULL_BATCH.as_bytes()),
			Self::FlowLoadBatchBytes => Value::Uint8(default::flow::LOAD_BATCH.as_bytes()),
			Self::SubscriptionLoadBatchBytes => Value::Uint8(default::subscription::LOAD_BATCH.as_bytes()),
			Self::SubscriptionWaitTimeout => Value::Duration(default::subscription::WAIT_TIMEOUT),
			Self::FlowJoinProbeBlockSize => Value::Uint8(default::flow::JOIN_PROBE_BLOCK_SIZE),
			Self::FlowLookupTrackerEntries => Value::Uint8(default::flow::LOOKUP_TRACKER_ENTRIES),
			Self::FlowLookupCacheEntries => Value::Uint8(default::flow::LOOKUP_CACHE_ENTRIES),
			Self::ThreadsAsync => Value::Uint2(default::threads::ASYNC),
			Self::ThreadsCoordination => Value::Uint2(default::threads::COORDINATION),
			Self::ThreadsFlow => Value::Uint2(default::threads::FLOW),
			Self::ThreadsTask => Value::Uint2(default::threads::TASK),
			Self::ThreadsCompute => Value::Uint2(default::threads::COMPUTE),
			Self::ThreadsMaintenance => Value::Uint2(default::threads::MAINTENANCE),
			Self::SubscriptionWorkerThreads => Value::Uint2(default::threads::SUBSCRIPTION_WORKER),
			Self::MetricsFlushInterval => Value::Duration(default::metrics::FLUSH_INTERVAL),
			Self::MetricsSampleInterval => Value::Duration(default::metrics::SAMPLE_INTERVAL),
			Self::MetricsSnapshotInterval => Self::duration_or_none(default::metrics::SNAPSHOT_INTERVAL),
			Self::MetricsSnapshotTtl => Value::Duration(default::metrics::SNAPSHOT_TTL),
			Self::QueueLeaseTimeoutInterval => Value::Duration(default::queue::LEASE_TIMEOUT_INTERVAL),
			Self::QueueLeaseTimeoutBatchSize => Value::Uint8(default::queue::LEASE_TIMEOUT_BATCH_SIZE),
			Self::QueueExpireInterval => Value::Duration(default::queue::EXPIRE_INTERVAL),
			Self::QueueExpireBatchSize => Value::Uint8(default::queue::EXPIRE_BATCH_SIZE),
			Self::CommitMergeInterval => Value::Duration(default::store::COMMIT_MERGE_INTERVAL),
		}
	}

	pub fn testing_value(&self) -> Value {
		match self {
			Self::OracleWindowSize => Value::Uint8(default::query::ORACLE_WINDOW_SIZE_TESTING),
			Self::OracleLsnStep => Value::Uint8(default::query::ORACLE_LSN_STEP),
			Self::QueryRowBatchSize => Value::Uint2(default::query::ROW_BATCH_SIZE_TESTING),
			Self::QueryBytes => Value::Uint8(default::query::MEMORY_LIMIT_TESTING.as_bytes()),
			Self::ExpireInterval => Value::Duration(default::lifecycle::EVICT_INTERVAL_TESTING),
			Self::ExpireBatchSize => Value::Uint8(default::lifecycle::EVICT_BATCH_SIZE_TESTING),
			Self::ExpireMaxBatchesPerTick => {
				Value::Uint8(default::lifecycle::EVICT_MAX_BATCHES_PER_TICK_TESTING)
			}
			Self::EpochBucketInterval => Value::Duration(default::lifecycle::EPOCH_BUCKET_INTERVAL_TESTING),
			Self::LifecycleStartupDelay => Value::Duration(default::lifecycle::STARTUP_DELAY_TESTING),
			Self::MinHistoryHorizon => Value::Duration(default::lifecycle::HISTORY_HORIZON_MIN_TESTING),
			Self::HistoricalGcBatchSize => {
				Value::Uint8(default::lifecycle::HISTORICAL_GC_BATCH_SIZE_TESTING)
			}
			Self::HistoricalGcInterval => {
				Value::Duration(default::lifecycle::HISTORICAL_GC_INTERVAL_TESTING)
			}
			Self::MultiPointBufferTotalBytes => {
				Value::Uint8(default::store::MULTI_POINT_BUFFER_TOTAL_TESTING.as_bytes())
			}
			Self::MultiRangeBufferTotalBytes => {
				Value::Uint8(default::store::MULTI_RANGE_BUFFER_TOTAL_TESTING.as_bytes())
			}
			Self::OperatorRangeTierBytes => {
				Value::Uint8(default::store::OPERATOR_RANGE_TIER_TESTING.as_bytes())
			}
			Self::MultiPointBufferShards => Value::Uint2(default::store::MULTI_POINT_BUFFER_SHARDS_TESTING),
			Self::MultiRangeBufferShards => Value::Uint2(default::store::MULTI_RANGE_BUFFER_SHARDS_TESTING),
			Self::MultiFlushInterval => Value::Duration(default::store::MULTI_FLUSH_INTERVAL_TESTING),
			Self::MultiFlushSliceBytes => {
				Value::Uint8(default::store::MULTI_FLUSH_BUDGET_TESTING.as_bytes())
			}
			Self::MultiWalAutocheckpoint => {
				Value::Uint8(default::store::MULTI_WAL_AUTOCHECKPOINT_PAGES_TESTING)
			}
			Self::OperatorResidentBytes => {
				Value::Uint8(default::store::OPERATOR_RESIDENT_BUDGET_TESTING.as_bytes())
			}
			Self::OperatorDirtyBytes => {
				Value::Uint8(default::store::OPERATOR_DIRTY_BUDGET_TESTING.as_bytes())
			}
			Self::OperatorResidentFlushEvery => {
				Value::Duration(default::store::OPERATOR_RESIDENT_FLUSH_EVERY_TESTING)
			}
			Self::OperatorWalAutocheckpoint => {
				Value::Uint8(default::store::OPERATOR_WAL_AUTOCHECKPOINT_PAGES_TESTING)
			}
			Self::FlowTick => Value::Duration(default::flow::TICK_TESTING),
			Self::FlowSampleInterval => Value::Duration(default::flow::SAMPLE_INTERVAL_TESTING),
			Self::FlowWakeCoalesce => Value::Duration(default::flow::WAKE_COALESCE_TESTING),
			Self::FlowFullWakeInterval => Value::Duration(default::flow::FULL_WAKE_INTERVAL_TESTING),
			Self::FlowActorBatchSize => Value::Uint2(default::flow::ACTOR_BATCH_SIZE_TESTING),
			Self::FlowCommitterShards => Value::Uint2(default::flow::COMMITTER_SHARDS_TESTING),
			Self::CommitQueueBytes => Value::Uint8(default::commit::QUEUE_MEMORY_LIMIT_TESTING.as_bytes()),
			Self::FlowPullBatchBytes => Value::Uint8(default::flow::PULL_BATCH_TESTING.as_bytes()),
			Self::FlowLoadBatchBytes => Value::Uint8(default::flow::LOAD_BATCH_TESTING.as_bytes()),
			Self::SubscriptionLoadBatchBytes => {
				Value::Uint8(default::subscription::LOAD_BATCH_TESTING.as_bytes())
			}
			Self::SubscriptionWaitTimeout => Value::Duration(default::subscription::WAIT_TIMEOUT_TESTING),
			Self::FlowJoinProbeBlockSize => Value::Uint8(default::flow::JOIN_PROBE_BLOCK_SIZE_TESTING),
			Self::FlowLookupTrackerEntries => Value::Uint8(default::flow::LOOKUP_TRACKER_ENTRIES_TESTING),
			Self::FlowLookupCacheEntries => Value::Uint8(default::flow::LOOKUP_CACHE_ENTRIES_TESTING),
			Self::ThreadsAsync => Value::Uint2(default::threads::ASYNC_TESTING),
			Self::ThreadsCoordination => Value::Uint2(default::threads::COORDINATION_TESTING),
			Self::ThreadsFlow => Value::Uint2(default::threads::FLOW_TESTING),
			Self::ThreadsTask => Value::Uint2(default::threads::TASK_TESTING),
			Self::ThreadsCompute => Value::Uint2(default::threads::COMPUTE_TESTING),
			Self::ThreadsMaintenance => Value::Uint2(default::threads::MAINTENANCE_TESTING),
			Self::SubscriptionWorkerThreads => Value::Uint2(default::threads::SUBSCRIPTION_WORKER_TESTING),
			Self::MetricsFlushInterval => Value::Duration(default::metrics::FLUSH_INTERVAL_TESTING),
			Self::MetricsSampleInterval => Value::Duration(default::metrics::SAMPLE_INTERVAL_TESTING),
			Self::MetricsSnapshotInterval => {
				Self::duration_or_none(default::metrics::SNAPSHOT_INTERVAL_TESTING)
			}
			Self::MetricsSnapshotTtl => Value::Duration(default::metrics::SNAPSHOT_TTL_TESTING),
			Self::QueueLeaseTimeoutInterval => {
				Value::Duration(default::queue::LEASE_TIMEOUT_INTERVAL_TESTING)
			}
			Self::QueueLeaseTimeoutBatchSize => {
				Value::Uint8(default::queue::LEASE_TIMEOUT_BATCH_SIZE_TESTING)
			}
			Self::QueueExpireInterval => Value::Duration(default::queue::EXPIRE_INTERVAL_TESTING),
			Self::QueueExpireBatchSize => Value::Uint8(default::queue::EXPIRE_BATCH_SIZE_TESTING),
			Self::CommitMergeInterval => Value::Duration(default::store::COMMIT_MERGE_INTERVAL_TESTING),
		}
	}
}
