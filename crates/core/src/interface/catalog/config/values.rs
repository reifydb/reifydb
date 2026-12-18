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
			ConfigKey::OracleWindowSize,
			ConfigKey::OracleLsnStep,
			ConfigKey::QueryRowBatchSize,
			ConfigKey::QueryBytes,
			ConfigKey::ExpireInterval,
			ConfigKey::ExpireBatchSize,
			ConfigKey::ExpireMaxBatchesPerTick,
			ConfigKey::EpochBucketInterval,
			ConfigKey::LifecycleStartupDelay,
			ConfigKey::MinHistoryHorizon,
			ConfigKey::HistoricalGcBatchSize,
			ConfigKey::HistoricalGcInterval,
			ConfigKey::MultiPointBufferTotalBytes,
			ConfigKey::MultiRangeBufferTotalBytes,
			ConfigKey::OperatorRangeTierBytes,
			ConfigKey::MultiPointBufferShards,
			ConfigKey::MultiRangeBufferShards,
			ConfigKey::MultiFlushInterval,
			ConfigKey::MultiFlushSliceBytes,
			ConfigKey::MultiWalAutocheckpoint,
			ConfigKey::OperatorResidentBytes,
			ConfigKey::OperatorDirtyBytes,
			ConfigKey::OperatorResidentFlushEvery,
			ConfigKey::OperatorWalAutocheckpoint,
			ConfigKey::SingleFlushEvery,
			ConfigKey::FlowTick,
			ConfigKey::FlowSampleInterval,
			ConfigKey::FlowWakeCoalesce,
			ConfigKey::FlowFullWakeInterval,
			ConfigKey::FlowActorBatchSize,
			ConfigKey::FlowCommitterShards,
			ConfigKey::CommitQueueBytes,
			ConfigKey::FlowPullBatchBytes,
			ConfigKey::FlowLoadBatchBytes,
			ConfigKey::FlowBackfillPieceBytes,
			ConfigKey::EphemeralSubscriptionLoadBatchBytes,
			ConfigKey::EphemeralSubscriptionWaitTimeout,
			ConfigKey::FlowJoinProbeBlockSize,
			ConfigKey::FlowLookupTrackerEntries,
			ConfigKey::FlowLookupCacheEntries,
			ConfigKey::ThreadsAsync,
			ConfigKey::ThreadsSignal,
			ConfigKey::ThreadsStorage,
			ConfigKey::ThreadsRelief,
			ConfigKey::ThreadsFlow,
			ConfigKey::ThreadsSubscription,
			ConfigKey::ThreadsTask,
			ConfigKey::ThreadsCompute,
			ConfigKey::ThreadsMaintenance,
			ConfigKey::EphemeralSubscriptionWorkerThreads,
			ConfigKey::MetricsFlushInterval,
			ConfigKey::MetricsSampleInterval,
			ConfigKey::MetricsSnapshotInterval,
			ConfigKey::MetricsSnapshotTtl,
			ConfigKey::QueueLeaseTimeoutInterval,
			ConfigKey::QueueLeaseTimeoutBatchSize,
			ConfigKey::QueueExpireInterval,
			ConfigKey::QueueExpireBatchSize,
			ConfigKey::CommitMergeInterval,
			ConfigKey::DurableSubscriptionBatchDefault,
			ConfigKey::DurableSubscriptionBatchMax,
			ConfigKey::DurableSubscriptionLeaseDefault,
			ConfigKey::DurableSubscriptionLeaseMax,
			ConfigKey::DurableSubscriptionIdleCap,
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
			ConfigKey::OracleWindowSize => Value::Uint64(default::query::ORACLE_WINDOW_SIZE),
			ConfigKey::OracleLsnStep => Value::Uint64(default::query::ORACLE_LSN_STEP),
			ConfigKey::QueryRowBatchSize => Value::Uint16(default::query::ROW_BATCH_SIZE),
			ConfigKey::QueryBytes => Value::Uint64(default::query::MEMORY_LIMIT.as_bytes()),
			ConfigKey::ExpireInterval => Value::Duration(default::lifecycle::EVICT_INTERVAL),
			ConfigKey::ExpireBatchSize => Value::Uint64(default::lifecycle::EVICT_BATCH_SIZE),
			ConfigKey::ExpireMaxBatchesPerTick => {
				Value::Uint64(default::lifecycle::EVICT_MAX_BATCHES_PER_TICK)
			}
			ConfigKey::EpochBucketInterval => Value::Duration(default::lifecycle::EPOCH_BUCKET_INTERVAL),
			ConfigKey::LifecycleStartupDelay => Value::Duration(default::lifecycle::STARTUP_DELAY),
			ConfigKey::MinHistoryHorizon => Value::Duration(default::lifecycle::HISTORY_HORIZON_MIN),
			ConfigKey::HistoricalGcBatchSize => Value::Uint64(default::lifecycle::HISTORICAL_GC_BATCH_SIZE),
			ConfigKey::HistoricalGcInterval => Value::Duration(default::lifecycle::HISTORICAL_GC_INTERVAL),
			ConfigKey::MultiPointBufferTotalBytes => {
				Value::Uint64(default::store::MULTI_POINT_BUFFER_TOTAL.as_bytes())
			}
			ConfigKey::MultiRangeBufferTotalBytes => {
				Value::Uint64(default::store::MULTI_RANGE_BUFFER_TOTAL.as_bytes())
			}
			ConfigKey::OperatorRangeTierBytes => {
				Value::Uint64(default::store::OPERATOR_RANGE_TIER.as_bytes())
			}
			ConfigKey::MultiPointBufferShards => Value::Uint16(default::store::MULTI_POINT_BUFFER_SHARDS),
			ConfigKey::MultiRangeBufferShards => Value::Uint16(default::store::MULTI_RANGE_BUFFER_SHARDS),
			ConfigKey::MultiFlushInterval => Value::Duration(default::store::MULTI_FLUSH_INTERVAL),
			ConfigKey::MultiFlushSliceBytes => Value::Uint64(default::store::MULTI_FLUSH_BUDGET.as_bytes()),
			ConfigKey::MultiWalAutocheckpoint => {
				Value::Uint64(default::store::MULTI_WAL_AUTOCHECKPOINT_PAGES)
			}
			ConfigKey::OperatorResidentBytes => {
				Value::Uint64(default::store::OPERATOR_RESIDENT_BUDGET.as_bytes())
			}
			ConfigKey::OperatorDirtyBytes => {
				Value::Uint64(default::store::OPERATOR_DIRTY_BUDGET.as_bytes())
			}
			ConfigKey::OperatorResidentFlushEvery => {
				Value::Duration(default::store::OPERATOR_RESIDENT_FLUSH_EVERY)
			}
			ConfigKey::OperatorWalAutocheckpoint => {
				Value::Uint64(default::store::OPERATOR_WAL_AUTOCHECKPOINT_PAGES)
			}
			ConfigKey::SingleFlushEvery => Value::Duration(default::store::SINGLE_FLUSH_EVERY),
			ConfigKey::FlowTick => Value::Duration(default::flow::TICK),
			ConfigKey::FlowSampleInterval => Value::Duration(default::flow::SAMPLE_INTERVAL),
			ConfigKey::FlowWakeCoalesce => Value::Duration(default::flow::WAKE_COALESCE),
			ConfigKey::FlowFullWakeInterval => Value::Duration(default::flow::FULL_WAKE_INTERVAL),
			ConfigKey::FlowActorBatchSize => Value::Uint16(default::flow::ACTOR_BATCH_SIZE),
			ConfigKey::FlowCommitterShards => Value::Uint16(default::flow::COMMITTER_SHARDS),
			ConfigKey::CommitQueueBytes => Value::Uint64(default::commit::QUEUE_MEMORY_LIMIT.as_bytes()),
			ConfigKey::FlowPullBatchBytes => Value::Uint64(default::flow::PULL_BATCH.as_bytes()),
			ConfigKey::FlowLoadBatchBytes => Value::Uint64(default::flow::LOAD_BATCH.as_bytes()),
			ConfigKey::FlowBackfillPieceBytes => Value::Uint64(default::flow::BACKFILL_PIECE.as_bytes()),
			ConfigKey::EphemeralSubscriptionLoadBatchBytes => {
				Value::Uint64(default::ephemeral_subscription::LOAD_BATCH.as_bytes())
			}
			ConfigKey::EphemeralSubscriptionWaitTimeout => {
				Value::Duration(default::ephemeral_subscription::WAIT_TIMEOUT)
			}
			ConfigKey::FlowJoinProbeBlockSize => Value::Uint64(default::flow::JOIN_PROBE_BLOCK_SIZE),
			ConfigKey::FlowLookupTrackerEntries => Value::Uint64(default::flow::LOOKUP_TRACKER_ENTRIES),
			ConfigKey::FlowLookupCacheEntries => Value::Uint64(default::flow::LOOKUP_CACHE_ENTRIES),
			ConfigKey::ThreadsAsync => Value::Uint16(default::threads::ASYNC),
			ConfigKey::ThreadsSignal => Value::Uint16(default::threads::SIGNAL),
			ConfigKey::ThreadsStorage => Value::Uint16(default::threads::STORAGE),
			ConfigKey::ThreadsRelief => Value::Uint16(default::threads::RELIEF),
			ConfigKey::ThreadsFlow => Value::Uint16(default::threads::FLOW),
			ConfigKey::ThreadsSubscription => Value::Uint16(default::threads::SUBSCRIPTION),
			ConfigKey::ThreadsTask => Value::Uint16(default::threads::TASK),
			ConfigKey::ThreadsCompute => Value::Uint16(default::threads::COMPUTE),
			ConfigKey::ThreadsMaintenance => Value::Uint16(default::threads::MAINTENANCE),
			ConfigKey::EphemeralSubscriptionWorkerThreads => {
				Value::Uint16(default::threads::EPHEMERAL_SUBSCRIPTION_WORKER)
			}
			ConfigKey::MetricsFlushInterval => Value::Duration(default::metrics::FLUSH_INTERVAL),
			ConfigKey::MetricsSampleInterval => Value::Duration(default::metrics::SAMPLE_INTERVAL),
			ConfigKey::MetricsSnapshotInterval => {
				Self::duration_or_none(default::metrics::SNAPSHOT_INTERVAL)
			}
			ConfigKey::MetricsSnapshotTtl => Value::Duration(default::metrics::SNAPSHOT_TTL),
			ConfigKey::QueueLeaseTimeoutInterval => Value::Duration(default::queue::LEASE_TIMEOUT_INTERVAL),
			ConfigKey::QueueLeaseTimeoutBatchSize => {
				Value::Uint64(default::queue::LEASE_TIMEOUT_BATCH_SIZE)
			}
			ConfigKey::QueueExpireInterval => Value::Duration(default::queue::EXPIRE_INTERVAL),
			ConfigKey::QueueExpireBatchSize => Value::Uint64(default::queue::EXPIRE_BATCH_SIZE),
			ConfigKey::CommitMergeInterval => Value::Duration(default::store::COMMIT_MERGE_INTERVAL),
			ConfigKey::DurableSubscriptionBatchDefault => {
				Value::Uint64(default::durable_subscription::BATCH_DEFAULT)
			}
			ConfigKey::DurableSubscriptionBatchMax => {
				Value::Uint64(default::durable_subscription::BATCH_MAX)
			}
			ConfigKey::DurableSubscriptionLeaseDefault => {
				Value::Duration(default::durable_subscription::LEASE_DEFAULT)
			}
			ConfigKey::DurableSubscriptionLeaseMax => {
				Value::Duration(default::durable_subscription::LEASE_MAX)
			}
			ConfigKey::DurableSubscriptionIdleCap => {
				Value::Duration(default::durable_subscription::IDLE_CAP)
			}
		}
	}

	pub fn testing_value(&self) -> Value {
		match self {
			ConfigKey::OracleWindowSize => Value::Uint64(default::query::ORACLE_WINDOW_SIZE_TESTING),
			ConfigKey::OracleLsnStep => Value::Uint64(default::query::ORACLE_LSN_STEP),
			ConfigKey::QueryRowBatchSize => Value::Uint16(default::query::ROW_BATCH_SIZE_TESTING),
			ConfigKey::QueryBytes => Value::Uint64(default::query::MEMORY_LIMIT_TESTING.as_bytes()),
			ConfigKey::ExpireInterval => Value::Duration(default::lifecycle::EVICT_INTERVAL_TESTING),
			ConfigKey::ExpireBatchSize => Value::Uint64(default::lifecycle::EVICT_BATCH_SIZE_TESTING),
			ConfigKey::ExpireMaxBatchesPerTick => {
				Value::Uint64(default::lifecycle::EVICT_MAX_BATCHES_PER_TICK_TESTING)
			}
			ConfigKey::EpochBucketInterval => {
				Value::Duration(default::lifecycle::EPOCH_BUCKET_INTERVAL_TESTING)
			}
			ConfigKey::LifecycleStartupDelay => Value::Duration(default::lifecycle::STARTUP_DELAY_TESTING),
			ConfigKey::MinHistoryHorizon => {
				Value::Duration(default::lifecycle::HISTORY_HORIZON_MIN_TESTING)
			}
			ConfigKey::HistoricalGcBatchSize => {
				Value::Uint64(default::lifecycle::HISTORICAL_GC_BATCH_SIZE_TESTING)
			}
			ConfigKey::HistoricalGcInterval => {
				Value::Duration(default::lifecycle::HISTORICAL_GC_INTERVAL_TESTING)
			}
			ConfigKey::MultiPointBufferTotalBytes => {
				Value::Uint64(default::store::MULTI_POINT_BUFFER_TOTAL_TESTING.as_bytes())
			}
			ConfigKey::MultiRangeBufferTotalBytes => {
				Value::Uint64(default::store::MULTI_RANGE_BUFFER_TOTAL_TESTING.as_bytes())
			}
			ConfigKey::OperatorRangeTierBytes => {
				Value::Uint64(default::store::OPERATOR_RANGE_TIER_TESTING.as_bytes())
			}
			ConfigKey::MultiPointBufferShards => {
				Value::Uint16(default::store::MULTI_POINT_BUFFER_SHARDS_TESTING)
			}
			ConfigKey::MultiRangeBufferShards => {
				Value::Uint16(default::store::MULTI_RANGE_BUFFER_SHARDS_TESTING)
			}
			ConfigKey::MultiFlushInterval => Value::Duration(default::store::MULTI_FLUSH_INTERVAL_TESTING),
			ConfigKey::MultiFlushSliceBytes => {
				Value::Uint64(default::store::MULTI_FLUSH_BUDGET_TESTING.as_bytes())
			}
			ConfigKey::MultiWalAutocheckpoint => {
				Value::Uint64(default::store::MULTI_WAL_AUTOCHECKPOINT_PAGES_TESTING)
			}
			ConfigKey::OperatorResidentBytes => {
				Value::Uint64(default::store::OPERATOR_RESIDENT_BUDGET_TESTING.as_bytes())
			}
			ConfigKey::OperatorDirtyBytes => {
				Value::Uint64(default::store::OPERATOR_DIRTY_BUDGET_TESTING.as_bytes())
			}
			ConfigKey::OperatorResidentFlushEvery => {
				Value::Duration(default::store::OPERATOR_RESIDENT_FLUSH_EVERY_TESTING)
			}
			ConfigKey::OperatorWalAutocheckpoint => {
				Value::Uint64(default::store::OPERATOR_WAL_AUTOCHECKPOINT_PAGES_TESTING)
			}
			ConfigKey::SingleFlushEvery => Value::Duration(default::store::SINGLE_FLUSH_EVERY_TESTING),
			ConfigKey::FlowTick => Value::Duration(default::flow::TICK_TESTING),
			ConfigKey::FlowSampleInterval => Value::Duration(default::flow::SAMPLE_INTERVAL_TESTING),
			ConfigKey::FlowWakeCoalesce => Value::Duration(default::flow::WAKE_COALESCE_TESTING),
			ConfigKey::FlowFullWakeInterval => Value::Duration(default::flow::FULL_WAKE_INTERVAL_TESTING),
			ConfigKey::FlowActorBatchSize => Value::Uint16(default::flow::ACTOR_BATCH_SIZE_TESTING),
			ConfigKey::FlowCommitterShards => Value::Uint16(default::flow::COMMITTER_SHARDS_TESTING),
			ConfigKey::CommitQueueBytes => {
				Value::Uint64(default::commit::QUEUE_MEMORY_LIMIT_TESTING.as_bytes())
			}
			ConfigKey::FlowPullBatchBytes => Value::Uint64(default::flow::PULL_BATCH_TESTING.as_bytes()),
			ConfigKey::FlowLoadBatchBytes => Value::Uint64(default::flow::LOAD_BATCH_TESTING.as_bytes()),
			ConfigKey::FlowBackfillPieceBytes => {
				Value::Uint64(default::flow::BACKFILL_PIECE_TESTING.as_bytes())
			}
			ConfigKey::EphemeralSubscriptionLoadBatchBytes => {
				Value::Uint64(default::ephemeral_subscription::LOAD_BATCH_TESTING.as_bytes())
			}
			ConfigKey::EphemeralSubscriptionWaitTimeout => {
				Value::Duration(default::ephemeral_subscription::WAIT_TIMEOUT_TESTING)
			}
			ConfigKey::FlowJoinProbeBlockSize => {
				Value::Uint64(default::flow::JOIN_PROBE_BLOCK_SIZE_TESTING)
			}
			ConfigKey::FlowLookupTrackerEntries => {
				Value::Uint64(default::flow::LOOKUP_TRACKER_ENTRIES_TESTING)
			}
			ConfigKey::FlowLookupCacheEntries => Value::Uint64(default::flow::LOOKUP_CACHE_ENTRIES_TESTING),
			ConfigKey::ThreadsAsync => Value::Uint16(default::threads::ASYNC_TESTING),
			ConfigKey::ThreadsSignal => Value::Uint16(default::threads::SIGNAL_TESTING),
			ConfigKey::ThreadsStorage => Value::Uint16(default::threads::STORAGE_TESTING),
			ConfigKey::ThreadsRelief => Value::Uint16(default::threads::RELIEF_TESTING),
			ConfigKey::ThreadsFlow => Value::Uint16(default::threads::FLOW_TESTING),
			ConfigKey::ThreadsSubscription => Value::Uint16(default::threads::SUBSCRIPTION_TESTING),
			ConfigKey::ThreadsTask => Value::Uint16(default::threads::TASK_TESTING),
			ConfigKey::ThreadsCompute => Value::Uint16(default::threads::COMPUTE_TESTING),
			ConfigKey::ThreadsMaintenance => Value::Uint16(default::threads::MAINTENANCE_TESTING),
			ConfigKey::EphemeralSubscriptionWorkerThreads => {
				Value::Uint16(default::threads::EPHEMERAL_SUBSCRIPTION_WORKER_TESTING)
			}
			ConfigKey::MetricsFlushInterval => Value::Duration(default::metrics::FLUSH_INTERVAL_TESTING),
			ConfigKey::MetricsSampleInterval => Value::Duration(default::metrics::SAMPLE_INTERVAL_TESTING),
			ConfigKey::MetricsSnapshotInterval => {
				Self::duration_or_none(default::metrics::SNAPSHOT_INTERVAL_TESTING)
			}
			ConfigKey::MetricsSnapshotTtl => Value::Duration(default::metrics::SNAPSHOT_TTL_TESTING),
			ConfigKey::QueueLeaseTimeoutInterval => {
				Value::Duration(default::queue::LEASE_TIMEOUT_INTERVAL_TESTING)
			}
			ConfigKey::QueueLeaseTimeoutBatchSize => {
				Value::Uint64(default::queue::LEASE_TIMEOUT_BATCH_SIZE_TESTING)
			}
			ConfigKey::QueueExpireInterval => Value::Duration(default::queue::EXPIRE_INTERVAL_TESTING),
			ConfigKey::QueueExpireBatchSize => Value::Uint64(default::queue::EXPIRE_BATCH_SIZE_TESTING),
			ConfigKey::CommitMergeInterval => {
				Value::Duration(default::store::COMMIT_MERGE_INTERVAL_TESTING)
			}
			ConfigKey::DurableSubscriptionBatchDefault => {
				Value::Uint64(default::durable_subscription::BATCH_DEFAULT_TESTING)
			}
			ConfigKey::DurableSubscriptionBatchMax => {
				Value::Uint64(default::durable_subscription::BATCH_MAX_TESTING)
			}
			ConfigKey::DurableSubscriptionLeaseDefault => {
				Value::Duration(default::durable_subscription::LEASE_DEFAULT_TESTING)
			}
			ConfigKey::DurableSubscriptionLeaseMax => {
				Value::Duration(default::durable_subscription::LEASE_MAX_TESTING)
			}
			ConfigKey::DurableSubscriptionIdleCap => {
				Value::Duration(default::durable_subscription::IDLE_CAP_TESTING)
			}
		}
	}
}
