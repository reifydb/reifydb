// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt, str::FromStr};

use reifydb_value::value::{Value, duration::Duration, value_type::ValueType};

use crate::common::CommitVersion;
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
			Self::TypeMismatch {
				expected,
				actual,
			} => {
				write!(f, "expected one of {:?}, got {:?}", expected, actual)
			}
			Self::InvalidValue(reason) => write!(f, "{reason}"),
		}
	}
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ConfigProfile {
	Production,
	Testing,
}

pub fn active_config_profile() -> ConfigProfile {
	if cfg!(feature = "testing") {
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
	EpochBucketInterval,
	LifecycleStartupDelay,
	MinHistoryHorizon,
	HistoricalGcBatchSize,
	HistoricalGcInterval,
	MultiPointBufferTotalBytes,
	MultiRangeBufferTotalBytes,
	OperatorRangeTierBytes,
	MultiPointBufferShards,
	MultiRangeBufferShards,
	MultiFlushInterval,
	MultiFlushSliceBytes,
	MultiWalAutocheckpoint,
	OperatorResidentBytes,
	OperatorDirtyBytes,
	OperatorResidentFlushEvery,
	OperatorWalAutocheckpoint,
	FlowTick,
	FlowSampleInterval,
	FlowWakeCoalesce,
	FlowFullWakeInterval,
	FlowActorBatchSize,
	FlowCommitterShards,
	CommitQueueBytes,
	FlowPullBatchBytes,
	FlowLoadBatchBytes,
	SubscriptionLoadBatchBytes,
	SubscriptionWaitTimeout,
	FlowJoinProbeBlockSize,
	FlowLookupTrackerEntries,
	FlowLookupCacheEntries,
	ThreadsAsync,
	ThreadsCoordination,
	ThreadsFlow,
	ThreadsTask,
	ThreadsCompute,
	ThreadsMaintenance,
	SubscriptionWorkerThreads,
	MetricsFlushInterval,
	MetricsSampleInterval,
	MetricsSnapshotInterval,
	MetricsSnapshotTtl,
	QueueLeaseTimeoutInterval,
	QueueLeaseTimeoutBatchSize,
	QueueExpireInterval,
	QueueExpireBatchSize,
	CommitMergeInterval,
}

impl fmt::Display for ConfigKey {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::OracleWindowSize => write!(f, "ORACLE_WINDOW_SIZE"),
			Self::OracleLsnStep => write!(f, "ORACLE_LSN_STEP"),
			Self::QueryRowBatchSize => write!(f, "QUERY_ROW_BATCH_SIZE"),
			Self::QueryBytes => write!(f, "QUERY_BYTES"),
			Self::ExpireInterval => write!(f, "EXPIRE_INTERVAL"),
			Self::ExpireBatchSize => write!(f, "EXPIRE_BATCH_SIZE"),
			Self::ExpireMaxBatchesPerTick => write!(f, "EXPIRE_MAX_BATCHES_PER_TICK"),
			Self::EpochBucketInterval => write!(f, "EPOCH_BUCKET_INTERVAL"),
			Self::LifecycleStartupDelay => write!(f, "LIFECYCLE_STARTUP_DELAY"),
			Self::MinHistoryHorizon => write!(f, "MIN_HISTORY_HORIZON"),
			Self::HistoricalGcBatchSize => write!(f, "HISTORICAL_GC_BATCH_SIZE"),
			Self::HistoricalGcInterval => write!(f, "HISTORICAL_GC_INTERVAL"),
			Self::MultiPointBufferTotalBytes => write!(f, "MULTI_POINT_BUFFER_TOTAL_BYTES"),
			Self::MultiRangeBufferTotalBytes => write!(f, "MULTI_RANGE_BUFFER_TOTAL_BYTES"),
			Self::OperatorRangeTierBytes => write!(f, "OPERATOR_RANGE_TIER_BYTES"),
			Self::MultiPointBufferShards => write!(f, "MULTI_POINT_BUFFER_SHARDS"),
			Self::MultiRangeBufferShards => write!(f, "MULTI_RANGE_BUFFER_SHARDS"),
			Self::MultiFlushInterval => write!(f, "MULTI_FLUSH_INTERVAL"),
			Self::MultiFlushSliceBytes => write!(f, "MULTI_FLUSH_SLICE_BYTES"),
			Self::MultiWalAutocheckpoint => write!(f, "MULTI_WAL_AUTOCHECKPOINT"),
			Self::OperatorResidentBytes => write!(f, "OPERATOR_RESIDENT_BYTES"),
			Self::OperatorDirtyBytes => write!(f, "OPERATOR_DIRTY_BYTES"),
			Self::OperatorResidentFlushEvery => write!(f, "OPERATOR_RESIDENT_FLUSH_EVERY"),
			Self::OperatorWalAutocheckpoint => write!(f, "OPERATOR_WAL_AUTOCHECKPOINT"),
			Self::FlowTick => write!(f, "FLOW_TICK"),
			Self::FlowSampleInterval => write!(f, "FLOW_SAMPLE_INTERVAL"),
			Self::FlowWakeCoalesce => write!(f, "FLOW_WAKE_COALESCE"),
			Self::FlowFullWakeInterval => write!(f, "FLOW_FULL_WAKE_INTERVAL"),
			Self::FlowActorBatchSize => write!(f, "FLOW_ACTOR_BATCH_SIZE"),
			Self::FlowCommitterShards => write!(f, "FLOW_COMMITTER_SHARDS"),
			Self::CommitQueueBytes => write!(f, "COMMIT_QUEUE_BYTES"),
			Self::FlowPullBatchBytes => write!(f, "FLOW_PULL_BATCH_BYTES"),
			Self::FlowLoadBatchBytes => write!(f, "FLOW_LOAD_BATCH_BYTES"),
			Self::SubscriptionLoadBatchBytes => write!(f, "SUBSCRIPTION_LOAD_BATCH_BYTES"),
			Self::SubscriptionWaitTimeout => write!(f, "SUBSCRIPTION_WAIT_TIMEOUT"),
			Self::FlowJoinProbeBlockSize => write!(f, "FLOW_JOIN_PROBE_BLOCK_SIZE"),
			Self::FlowLookupTrackerEntries => write!(f, "FLOW_LOOKUP_TRACKER_ENTRIES"),
			Self::FlowLookupCacheEntries => write!(f, "FLOW_LOOKUP_CACHE_ENTRIES"),
			Self::ThreadsAsync => write!(f, "THREADS_ASYNC"),
			Self::ThreadsCoordination => write!(f, "THREADS_COORDINATION"),
			Self::ThreadsFlow => write!(f, "THREADS_FLOW"),
			Self::ThreadsTask => write!(f, "THREADS_TASK"),
			Self::ThreadsCompute => write!(f, "THREADS_COMPUTE"),
			Self::ThreadsMaintenance => write!(f, "THREADS_MAINTENANCE"),
			Self::SubscriptionWorkerThreads => write!(f, "SUBSCRIPTION_WORKER_THREADS"),
			Self::MetricsFlushInterval => write!(f, "METRICS_FLUSH_INTERVAL"),
			Self::MetricsSampleInterval => write!(f, "METRICS_SAMPLE_INTERVAL"),
			Self::MetricsSnapshotInterval => write!(f, "METRICS_SNAPSHOT_INTERVAL"),
			Self::MetricsSnapshotTtl => write!(f, "METRICS_SNAPSHOT_TTL"),
			Self::QueueLeaseTimeoutInterval => write!(f, "QUEUE_LEASE_TIMEOUT_INTERVAL"),
			Self::QueueLeaseTimeoutBatchSize => write!(f, "QUEUE_LEASE_TIMEOUT_BATCH_SIZE"),
			Self::QueueExpireInterval => write!(f, "QUEUE_EXPIRE_INTERVAL"),
			Self::QueueExpireBatchSize => write!(f, "QUEUE_EXPIRE_BATCH_SIZE"),
			Self::CommitMergeInterval => write!(f, "COMMIT_MERGE_INTERVAL"),
		}
	}
}

impl FromStr for ConfigKey {
	type Err = String;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		match s {
			"ORACLE_WINDOW_SIZE" => Ok(Self::OracleWindowSize),
			"ORACLE_LSN_STEP" => Ok(Self::OracleLsnStep),
			"QUERY_ROW_BATCH_SIZE" => Ok(Self::QueryRowBatchSize),
			"QUERY_BYTES" => Ok(Self::QueryBytes),
			"EXPIRE_INTERVAL" => Ok(Self::ExpireInterval),
			"EXPIRE_BATCH_SIZE" => Ok(Self::ExpireBatchSize),
			"EXPIRE_MAX_BATCHES_PER_TICK" => Ok(Self::ExpireMaxBatchesPerTick),
			"EPOCH_BUCKET_INTERVAL" => Ok(Self::EpochBucketInterval),
			"LIFECYCLE_STARTUP_DELAY" => Ok(Self::LifecycleStartupDelay),
			"MIN_HISTORY_HORIZON" => Ok(Self::MinHistoryHorizon),
			"HISTORICAL_GC_BATCH_SIZE" => Ok(Self::HistoricalGcBatchSize),
			"HISTORICAL_GC_INTERVAL" => Ok(Self::HistoricalGcInterval),
			"MULTI_POINT_BUFFER_TOTAL_BYTES" => Ok(Self::MultiPointBufferTotalBytes),
			"MULTI_RANGE_BUFFER_TOTAL_BYTES" => Ok(Self::MultiRangeBufferTotalBytes),
			"OPERATOR_RANGE_TIER_BYTES" => Ok(Self::OperatorRangeTierBytes),
			"MULTI_POINT_BUFFER_SHARDS" => Ok(Self::MultiPointBufferShards),
			"MULTI_RANGE_BUFFER_SHARDS" => Ok(Self::MultiRangeBufferShards),
			"MULTI_FLUSH_INTERVAL" => Ok(Self::MultiFlushInterval),
			"MULTI_FLUSH_SLICE_BYTES" => Ok(Self::MultiFlushSliceBytes),
			"MULTI_WAL_AUTOCHECKPOINT" => Ok(Self::MultiWalAutocheckpoint),
			"OPERATOR_RESIDENT_BYTES" => Ok(Self::OperatorResidentBytes),
			"OPERATOR_DIRTY_BYTES" => Ok(Self::OperatorDirtyBytes),
			"OPERATOR_RESIDENT_FLUSH_EVERY" => Ok(Self::OperatorResidentFlushEvery),
			"OPERATOR_WAL_AUTOCHECKPOINT" => Ok(Self::OperatorWalAutocheckpoint),
			"FLOW_TICK" => Ok(Self::FlowTick),
			"FLOW_SAMPLE_INTERVAL" => Ok(Self::FlowSampleInterval),
			"FLOW_WAKE_COALESCE" => Ok(Self::FlowWakeCoalesce),
			"FLOW_FULL_WAKE_INTERVAL" => Ok(Self::FlowFullWakeInterval),
			"FLOW_ACTOR_BATCH_SIZE" => Ok(Self::FlowActorBatchSize),
			"FLOW_COMMITTER_SHARDS" => Ok(Self::FlowCommitterShards),
			"COMMIT_QUEUE_BYTES" => Ok(Self::CommitQueueBytes),
			"FLOW_PULL_BATCH_BYTES" => Ok(Self::FlowPullBatchBytes),
			"FLOW_LOAD_BATCH_BYTES" => Ok(Self::FlowLoadBatchBytes),
			"SUBSCRIPTION_LOAD_BATCH_BYTES" => Ok(Self::SubscriptionLoadBatchBytes),
			"SUBSCRIPTION_WAIT_TIMEOUT" => Ok(Self::SubscriptionWaitTimeout),
			"FLOW_JOIN_PROBE_BLOCK_SIZE" => Ok(Self::FlowJoinProbeBlockSize),
			"FLOW_LOOKUP_TRACKER_ENTRIES" => Ok(Self::FlowLookupTrackerEntries),
			"FLOW_LOOKUP_CACHE_ENTRIES" => Ok(Self::FlowLookupCacheEntries),
			"THREADS_ASYNC" => Ok(Self::ThreadsAsync),
			"THREADS_COORDINATION" => Ok(Self::ThreadsCoordination),
			"THREADS_FLOW" => Ok(Self::ThreadsFlow),
			"THREADS_TASK" => Ok(Self::ThreadsTask),
			"THREADS_COMPUTE" => Ok(Self::ThreadsCompute),
			"THREADS_MAINTENANCE" => Ok(Self::ThreadsMaintenance),
			"SUBSCRIPTION_WORKER_THREADS" => Ok(Self::SubscriptionWorkerThreads),
			"METRICS_FLUSH_INTERVAL" => Ok(Self::MetricsFlushInterval),
			"METRICS_SAMPLE_INTERVAL" => Ok(Self::MetricsSampleInterval),
			"METRICS_SNAPSHOT_INTERVAL" => Ok(Self::MetricsSnapshotInterval),
			"METRICS_SNAPSHOT_TTL" => Ok(Self::MetricsSnapshotTtl),
			"QUEUE_LEASE_TIMEOUT_INTERVAL" => Ok(Self::QueueLeaseTimeoutInterval),
			"QUEUE_LEASE_TIMEOUT_BATCH_SIZE" => Ok(Self::QueueLeaseTimeoutBatchSize),
			"QUEUE_EXPIRE_INTERVAL" => Ok(Self::QueueExpireInterval),
			"QUEUE_EXPIRE_BATCH_SIZE" => Ok(Self::QueueExpireBatchSize),
			"COMMIT_MERGE_INTERVAL" => Ok(Self::CommitMergeInterval),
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

	fn get_config_uint8(&self, key: ConfigKey) -> u64 {
		let val = self.get_config(key);
		match val {
			Value::Uint8(v) => v,
			v => panic!("config key '{}' expected Uint8, got {:?}", key, v),
		}
	}

	fn get_config_uint1(&self, key: ConfigKey) -> u8 {
		let val = self.get_config(key);
		match val {
			Value::Uint1(v) => v,
			v => panic!("config key '{}' expected Uint1, got {:?}", key, v),
		}
	}

	fn get_config_uint2(&self, key: ConfigKey) -> u16 {
		let val = self.get_config(key);
		match val {
			Value::Uint2(v) => v,
			v => panic!("config key '{}' expected Uint2, got {:?}", key, v),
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

	fn get_config_uint8_opt(&self, key: ConfigKey) -> Option<u64> {
		match self.get_config(key) {
			Value::None {
				..
			} => None,
			Value::Uint8(v) => Some(v),
			v => panic!("config key '{}' expected Uint8 or None, got {:?}", key, v),
		}
	}
}

#[cfg(test)]
mod tests;
