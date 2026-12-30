// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt, str::FromStr};

use reifydb_value::value::{Value, duration::Duration, value_type::ValueType};

use crate::{common::CommitVersion, default};

mod description;
mod metadata;
mod validate;
mod values;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AcceptError {
	TypeMismatch {
		expected: Vec<ValueType>,
		actual: ValueType,
	},

	InvalidValue(String),
}

impl fmt::Display for AcceptError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			AcceptError::TypeMismatch {
				expected,
				actual,
			} => {
				write!(f, "expected one of {:?}, got {:?}", expected, actual)
			}
			AcceptError::InvalidValue(reason) => write!(f, "{reason}"),
		}
	}
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ConfigProfile {
	Production,
	Testing,
}

pub fn active_config_profile() -> ConfigProfile {
	if default::testing() {
		ConfigProfile::Testing
	} else {
		ConfigProfile::Production
	}
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ConfigKey {
	OracleWindowSize,
	OracleLsnStep,
	QueryRowBatchSize,
	QueryBytes,
	ExpireInterval,
	ExpireBatchSize,
	ExpireMaxBatchesPerTick,
	ExpireRest,
	EpochBucketInterval,
	LifecycleStartupDelay,
	MinHistoryHorizon,
	HistoricalGcBatchSize,
	HistoricalGcInterval,
	MultiPointBufferTotalBytes,
	MultiRangeBufferTotalBytes,
	MultiPointBufferShards,
	MultiRangeBufferShards,
	MultiFlushInterval,
	MultiFlushSliceBytes,
	MultiBufferBytes,
	MultiWalAutocheckpoint,
	OperatorBufferBytes,
	OperatorBufferFlushEvery,
	OperatorWalAutocheckpoint,
	SingleFlushEvery,
	FlowTick,
	FlowSampleInterval,
	FlowWakeCoalesce,
	FlowFullWakeInterval,
	FlowAheadMax,
	FlowActorBatchSize,
	CommitQueueBytes,
	FlowPullBatchBytes,
	FlowLoadBatchBytes,
	FlowBackfillPieceBytes,
	EphemeralSubscriptionLoadBatchBytes,
	EphemeralSubscriptionWaitTimeout,
	FlowJoinProbeBlockSize,
	FlowLookupTrackerEntries,
	FlowLookupCacheEntries,
	ThreadsAsync,
	ThreadsSignal,
	ThreadsStorage,
	ThreadsRelief,
	ThreadsFlow,
	ThreadsSubscription,
	ThreadsTask,
	ThreadsCompute,
	ThreadsMaintenance,
	EphemeralSubscriptionWorkerThreads,
	MetricsFlushInterval,
	MetricsSampleInterval,
	MetricsSnapshotInterval,
	MetricsSnapshotTtl,
	QueueLeaseTimeoutInterval,
	QueueLeaseTimeoutBatchSize,
	QueueExpireInterval,
	QueueExpireBatchSize,
	CommitMergeInterval,
	DurableSubscriptionBatchDefault,
	DurableSubscriptionBatchMax,
	DurableSubscriptionLeaseDefault,
	DurableSubscriptionLeaseMax,
	DurableSubscriptionIdleCap,
}

impl fmt::Display for ConfigKey {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			ConfigKey::OracleWindowSize => write!(f, "ORACLE_WINDOW_SIZE"),
			ConfigKey::OracleLsnStep => write!(f, "ORACLE_LSN_STEP"),
			ConfigKey::QueryRowBatchSize => write!(f, "QUERY_ROW_BATCH_SIZE"),
			ConfigKey::QueryBytes => write!(f, "QUERY_BYTES"),
			ConfigKey::ExpireInterval => write!(f, "EXPIRE_INTERVAL"),
			ConfigKey::ExpireBatchSize => write!(f, "EXPIRE_BATCH_SIZE"),
			ConfigKey::ExpireMaxBatchesPerTick => write!(f, "EXPIRE_MAX_BATCHES_PER_TICK"),
			ConfigKey::ExpireRest => write!(f, "EXPIRE_REST"),
			ConfigKey::EpochBucketInterval => write!(f, "EPOCH_BUCKET_INTERVAL"),
			ConfigKey::LifecycleStartupDelay => write!(f, "LIFECYCLE_STARTUP_DELAY"),
			ConfigKey::MinHistoryHorizon => write!(f, "MIN_HISTORY_HORIZON"),
			ConfigKey::HistoricalGcBatchSize => write!(f, "HISTORICAL_GC_BATCH_SIZE"),
			ConfigKey::HistoricalGcInterval => write!(f, "HISTORICAL_GC_INTERVAL"),
			ConfigKey::MultiPointBufferTotalBytes => write!(f, "MULTI_POINT_BUFFER_TOTAL_BYTES"),
			ConfigKey::MultiRangeBufferTotalBytes => write!(f, "MULTI_RANGE_BUFFER_TOTAL_BYTES"),
			ConfigKey::MultiPointBufferShards => write!(f, "MULTI_POINT_BUFFER_SHARDS"),
			ConfigKey::MultiRangeBufferShards => write!(f, "MULTI_RANGE_BUFFER_SHARDS"),
			ConfigKey::MultiFlushInterval => write!(f, "MULTI_FLUSH_INTERVAL"),
			ConfigKey::MultiFlushSliceBytes => write!(f, "MULTI_FLUSH_SLICE_BYTES"),
			ConfigKey::MultiWalAutocheckpoint => write!(f, "MULTI_WAL_AUTOCHECKPOINT"),
			ConfigKey::MultiBufferBytes => write!(f, "MULTI_BUFFER_BYTES"),
			ConfigKey::OperatorBufferBytes => write!(f, "OPERATOR_BUFFER_BYTES"),
			ConfigKey::OperatorBufferFlushEvery => write!(f, "OPERATOR_BUFFER_FLUSH_EVERY"),
			ConfigKey::OperatorWalAutocheckpoint => write!(f, "OPERATOR_WAL_AUTOCHECKPOINT"),
			ConfigKey::SingleFlushEvery => write!(f, "SINGLE_FLUSH_EVERY"),
			ConfigKey::FlowTick => write!(f, "FLOW_TICK"),
			ConfigKey::FlowSampleInterval => write!(f, "FLOW_SAMPLE_INTERVAL"),
			ConfigKey::FlowWakeCoalesce => write!(f, "FLOW_WAKE_COALESCE"),
			ConfigKey::FlowFullWakeInterval => write!(f, "FLOW_FULL_WAKE_INTERVAL"),
			ConfigKey::FlowAheadMax => write!(f, "FLOW_AHEAD_MAX"),
			ConfigKey::FlowActorBatchSize => write!(f, "FLOW_ACTOR_BATCH_SIZE"),
			ConfigKey::CommitQueueBytes => write!(f, "COMMIT_QUEUE_BYTES"),
			ConfigKey::FlowPullBatchBytes => write!(f, "FLOW_PULL_BATCH_BYTES"),
			ConfigKey::FlowLoadBatchBytes => write!(f, "FLOW_LOAD_BATCH_BYTES"),
			ConfigKey::FlowBackfillPieceBytes => write!(f, "FLOW_BACKFILL_PIECE_BYTES"),
			ConfigKey::EphemeralSubscriptionLoadBatchBytes => {
				write!(f, "EPHEMERAL_SUBSCRIPTION_LOAD_BATCH_BYTES")
			}
			ConfigKey::EphemeralSubscriptionWaitTimeout => write!(f, "EPHEMERAL_SUBSCRIPTION_WAIT_TIMEOUT"),
			ConfigKey::FlowJoinProbeBlockSize => write!(f, "FLOW_JOIN_PROBE_BLOCK_SIZE"),
			ConfigKey::FlowLookupTrackerEntries => write!(f, "FLOW_LOOKUP_TRACKER_ENTRIES"),
			ConfigKey::FlowLookupCacheEntries => write!(f, "FLOW_LOOKUP_CACHE_ENTRIES"),
			ConfigKey::ThreadsAsync => write!(f, "THREADS_ASYNC"),
			ConfigKey::ThreadsSignal => write!(f, "THREADS_SIGNAL"),
			ConfigKey::ThreadsStorage => write!(f, "THREADS_STORAGE"),
			ConfigKey::ThreadsRelief => write!(f, "THREADS_RELIEF"),
			ConfigKey::ThreadsFlow => write!(f, "THREADS_FLOW"),
			ConfigKey::ThreadsSubscription => write!(f, "THREADS_SUBSCRIPTION"),
			ConfigKey::ThreadsTask => write!(f, "THREADS_TASK"),
			ConfigKey::ThreadsCompute => write!(f, "THREADS_COMPUTE"),
			ConfigKey::ThreadsMaintenance => write!(f, "THREADS_MAINTENANCE"),
			ConfigKey::EphemeralSubscriptionWorkerThreads => {
				write!(f, "EPHEMERAL_SUBSCRIPTION_WORKER_THREADS")
			}
			ConfigKey::MetricsFlushInterval => write!(f, "METRICS_FLUSH_INTERVAL"),
			ConfigKey::MetricsSampleInterval => write!(f, "METRICS_SAMPLE_INTERVAL"),
			ConfigKey::MetricsSnapshotInterval => write!(f, "METRICS_SNAPSHOT_INTERVAL"),
			ConfigKey::MetricsSnapshotTtl => write!(f, "METRICS_SNAPSHOT_TTL"),
			ConfigKey::QueueLeaseTimeoutInterval => write!(f, "QUEUE_LEASE_TIMEOUT_INTERVAL"),
			ConfigKey::QueueLeaseTimeoutBatchSize => write!(f, "QUEUE_LEASE_TIMEOUT_BATCH_SIZE"),
			ConfigKey::QueueExpireInterval => write!(f, "QUEUE_EXPIRE_INTERVAL"),
			ConfigKey::QueueExpireBatchSize => write!(f, "QUEUE_EXPIRE_BATCH_SIZE"),
			ConfigKey::CommitMergeInterval => write!(f, "COMMIT_MERGE_INTERVAL"),
			ConfigKey::DurableSubscriptionBatchDefault => write!(f, "DURABLE_SUBSCRIPTION_BATCH_DEFAULT"),
			ConfigKey::DurableSubscriptionBatchMax => write!(f, "DURABLE_SUBSCRIPTION_BATCH_MAX"),
			ConfigKey::DurableSubscriptionLeaseDefault => write!(f, "DURABLE_SUBSCRIPTION_LEASE_DEFAULT"),
			ConfigKey::DurableSubscriptionLeaseMax => write!(f, "DURABLE_SUBSCRIPTION_LEASE_MAX"),
			ConfigKey::DurableSubscriptionIdleCap => write!(f, "DURABLE_SUBSCRIPTION_IDLE_CAP"),
		}
	}
}

impl FromStr for ConfigKey {
	type Err = String;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		match s {
			"ORACLE_WINDOW_SIZE" => Ok(ConfigKey::OracleWindowSize),
			"ORACLE_LSN_STEP" => Ok(ConfigKey::OracleLsnStep),
			"QUERY_ROW_BATCH_SIZE" => Ok(ConfigKey::QueryRowBatchSize),
			"QUERY_BYTES" => Ok(ConfigKey::QueryBytes),
			"EXPIRE_INTERVAL" => Ok(ConfigKey::ExpireInterval),
			"EXPIRE_BATCH_SIZE" => Ok(ConfigKey::ExpireBatchSize),
			"EXPIRE_MAX_BATCHES_PER_TICK" => Ok(ConfigKey::ExpireMaxBatchesPerTick),
			"EXPIRE_REST" => Ok(ConfigKey::ExpireRest),
			"EPOCH_BUCKET_INTERVAL" => Ok(ConfigKey::EpochBucketInterval),
			"LIFECYCLE_STARTUP_DELAY" => Ok(ConfigKey::LifecycleStartupDelay),
			"MIN_HISTORY_HORIZON" => Ok(ConfigKey::MinHistoryHorizon),
			"HISTORICAL_GC_BATCH_SIZE" => Ok(ConfigKey::HistoricalGcBatchSize),
			"HISTORICAL_GC_INTERVAL" => Ok(ConfigKey::HistoricalGcInterval),
			"MULTI_POINT_BUFFER_TOTAL_BYTES" => Ok(ConfigKey::MultiPointBufferTotalBytes),
			"MULTI_RANGE_BUFFER_TOTAL_BYTES" => Ok(ConfigKey::MultiRangeBufferTotalBytes),
			"MULTI_POINT_BUFFER_SHARDS" => Ok(ConfigKey::MultiPointBufferShards),
			"MULTI_RANGE_BUFFER_SHARDS" => Ok(ConfigKey::MultiRangeBufferShards),
			"MULTI_FLUSH_INTERVAL" => Ok(ConfigKey::MultiFlushInterval),
			"MULTI_FLUSH_SLICE_BYTES" => Ok(ConfigKey::MultiFlushSliceBytes),
			"MULTI_WAL_AUTOCHECKPOINT" => Ok(ConfigKey::MultiWalAutocheckpoint),
			"MULTI_BUFFER_BYTES" => Ok(ConfigKey::MultiBufferBytes),
			"OPERATOR_BUFFER_BYTES" => Ok(ConfigKey::OperatorBufferBytes),
			"OPERATOR_BUFFER_FLUSH_EVERY" => Ok(ConfigKey::OperatorBufferFlushEvery),
			"OPERATOR_WAL_AUTOCHECKPOINT" => Ok(ConfigKey::OperatorWalAutocheckpoint),
			"SINGLE_FLUSH_EVERY" => Ok(ConfigKey::SingleFlushEvery),
			"FLOW_TICK" => Ok(ConfigKey::FlowTick),
			"FLOW_SAMPLE_INTERVAL" => Ok(ConfigKey::FlowSampleInterval),
			"FLOW_WAKE_COALESCE" => Ok(ConfigKey::FlowWakeCoalesce),
			"FLOW_FULL_WAKE_INTERVAL" => Ok(ConfigKey::FlowFullWakeInterval),
			"FLOW_AHEAD_MAX" => Ok(ConfigKey::FlowAheadMax),
			"FLOW_ACTOR_BATCH_SIZE" => Ok(ConfigKey::FlowActorBatchSize),
			"COMMIT_QUEUE_BYTES" => Ok(ConfigKey::CommitQueueBytes),
			"FLOW_PULL_BATCH_BYTES" => Ok(ConfigKey::FlowPullBatchBytes),
			"FLOW_LOAD_BATCH_BYTES" => Ok(ConfigKey::FlowLoadBatchBytes),
			"FLOW_BACKFILL_PIECE_BYTES" => Ok(ConfigKey::FlowBackfillPieceBytes),
			"EPHEMERAL_SUBSCRIPTION_LOAD_BATCH_BYTES" => Ok(ConfigKey::EphemeralSubscriptionLoadBatchBytes),
			"EPHEMERAL_SUBSCRIPTION_WAIT_TIMEOUT" => Ok(ConfigKey::EphemeralSubscriptionWaitTimeout),
			"FLOW_JOIN_PROBE_BLOCK_SIZE" => Ok(ConfigKey::FlowJoinProbeBlockSize),
			"FLOW_LOOKUP_TRACKER_ENTRIES" => Ok(ConfigKey::FlowLookupTrackerEntries),
			"FLOW_LOOKUP_CACHE_ENTRIES" => Ok(ConfigKey::FlowLookupCacheEntries),
			"THREADS_ASYNC" => Ok(ConfigKey::ThreadsAsync),
			"THREADS_SIGNAL" => Ok(ConfigKey::ThreadsSignal),
			"THREADS_STORAGE" => Ok(ConfigKey::ThreadsStorage),
			"THREADS_RELIEF" => Ok(ConfigKey::ThreadsRelief),
			"THREADS_FLOW" => Ok(ConfigKey::ThreadsFlow),
			"THREADS_SUBSCRIPTION" => Ok(ConfigKey::ThreadsSubscription),
			"THREADS_TASK" => Ok(ConfigKey::ThreadsTask),
			"THREADS_COMPUTE" => Ok(ConfigKey::ThreadsCompute),
			"THREADS_MAINTENANCE" => Ok(ConfigKey::ThreadsMaintenance),
			"EPHEMERAL_SUBSCRIPTION_WORKER_THREADS" => Ok(ConfigKey::EphemeralSubscriptionWorkerThreads),
			"METRICS_FLUSH_INTERVAL" => Ok(ConfigKey::MetricsFlushInterval),
			"METRICS_SAMPLE_INTERVAL" => Ok(ConfigKey::MetricsSampleInterval),
			"METRICS_SNAPSHOT_INTERVAL" => Ok(ConfigKey::MetricsSnapshotInterval),
			"METRICS_SNAPSHOT_TTL" => Ok(ConfigKey::MetricsSnapshotTtl),
			"QUEUE_LEASE_TIMEOUT_INTERVAL" => Ok(ConfigKey::QueueLeaseTimeoutInterval),
			"QUEUE_LEASE_TIMEOUT_BATCH_SIZE" => Ok(ConfigKey::QueueLeaseTimeoutBatchSize),
			"QUEUE_EXPIRE_INTERVAL" => Ok(ConfigKey::QueueExpireInterval),
			"QUEUE_EXPIRE_BATCH_SIZE" => Ok(ConfigKey::QueueExpireBatchSize),
			"COMMIT_MERGE_INTERVAL" => Ok(ConfigKey::CommitMergeInterval),
			"DURABLE_SUBSCRIPTION_BATCH_DEFAULT" => Ok(ConfigKey::DurableSubscriptionBatchDefault),
			"DURABLE_SUBSCRIPTION_BATCH_MAX" => Ok(ConfigKey::DurableSubscriptionBatchMax),
			"DURABLE_SUBSCRIPTION_LEASE_DEFAULT" => Ok(ConfigKey::DurableSubscriptionLeaseDefault),
			"DURABLE_SUBSCRIPTION_LEASE_MAX" => Ok(ConfigKey::DurableSubscriptionLeaseMax),
			"DURABLE_SUBSCRIPTION_IDLE_CAP" => Ok(ConfigKey::DurableSubscriptionIdleCap),
			_ => Err(format!("Unknown system configuration key: {}", s)),
		}
	}
}

#[derive(Debug, Clone)]
pub struct Config {
	pub key: ConfigKey,

	pub value: Value,

	pub value_default: Value,

	pub description: &'static str,

	pub requires_restart: bool,
}

pub trait GetConfig: Send + Sync {
	fn get_config(&self, key: ConfigKey) -> Value;

	fn get_config_at(&self, key: ConfigKey, version: CommitVersion) -> Value;

	fn get_config_uint64(&self, key: ConfigKey) -> u64 {
		let val = self.get_config(key);
		match val {
			Value::Uint64(v) => v,
			v => panic!("config key '{}' expected Uint64, got {:?}", key, v),
		}
	}

	fn get_config_uint8(&self, key: ConfigKey) -> u8 {
		let val = self.get_config(key);
		match val {
			Value::Uint8(v) => v,
			v => panic!("config key '{}' expected Uint8, got {:?}", key, v),
		}
	}

	fn get_config_uint16(&self, key: ConfigKey) -> u16 {
		let val = self.get_config(key);
		match val {
			Value::Uint16(v) => v,
			v => panic!("config key '{}' expected Uint16, got {:?}", key, v),
		}
	}

	fn get_config_bool(&self, key: ConfigKey) -> bool {
		let val = self.get_config(key);
		match val {
			Value::Bool(v) => v,
			v => panic!("config key '{}' expected Bool, got {:?}", key, v),
		}
	}

	fn get_config_duration(&self, key: ConfigKey) -> Duration {
		let val = self.get_config(key);
		match val {
			Value::Duration(v) => v,
			v => panic!("config key '{}' expected Duration, got {:?}", key, v),
		}
	}

	fn get_config_duration_opt(&self, key: ConfigKey) -> Option<Duration> {
		match self.get_config(key) {
			Value::None {
				..
			} => None,
			Value::Duration(v) => Some(v),
			v => panic!("config key '{}' expected Duration or None, got {:?}", key, v),
		}
	}

	fn get_config_uint64_opt(&self, key: ConfigKey) -> Option<u64> {
		match self.get_config(key) {
			Value::None {
				..
			} => None,
			Value::Uint64(v) => Some(v),
			v => panic!("config key '{}' expected Uint64 or None, got {:?}", key, v),
		}
	}
}

#[cfg(test)]
mod tests;
