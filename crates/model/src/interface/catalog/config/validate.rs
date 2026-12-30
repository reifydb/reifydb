// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{epoch::BUCKET_WIDTH, value::Value};

use crate::interface::catalog::config::{AcceptError, ConfigKey};

impl ConfigKey {
	fn validate_canonical(&self, value: &Value) -> Result<(), String> {
		match self {
			ConfigKey::ExpireInterval => match value {
				Value::Duration(d) if !d.is_positive() && !d.is_zero() => {
					Err("EXPIRE_INTERVAL must not be negative".to_string())
				}
				_ => Ok(()),
			},
			ConfigKey::ExpireBatchSize => match value {
				Value::Uint64(0) => Err("EXPIRE_BATCH_SIZE must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::ExpireMaxBatchesPerTick => match value {
				Value::Uint64(0) => Err("EXPIRE_MAX_BATCHES_PER_TICK must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::EpochBucketInterval => match value {
				Value::Duration(d) if !d.is_positive() => {
					Err("EPOCH_BUCKET_INTERVAL must be greater than zero".to_string())
				}
				Value::Duration(d) if d.to_std().as_secs() < BUCKET_WIDTH.seconds() => Err(format!(
					"EPOCH_BUCKET_INTERVAL must be at least {}s: the version epoch resolves cutoffs at \
					 second granularity, so a shorter bucket truncates to zero and silently disables \
					 coarse compaction",
					BUCKET_WIDTH.seconds()
				)),
				_ => Ok(()),
			},
			ConfigKey::LifecycleStartupDelay => match value {
				Value::Duration(d) if d.is_negative() => {
					Err("LIFECYCLE_STARTUP_DELAY must not be negative".to_string())
				}
				_ => Ok(()),
			},
			ConfigKey::MinHistoryHorizon => match value {
				Value::Duration(d) if !d.is_positive() => {
					Err("MIN_HISTORY_HORIZON must be greater than zero".to_string())
				}
				_ => Ok(()),
			},
			ConfigKey::QueryRowBatchSize => match value {
				Value::Uint16(0) => Err("QUERY_ROW_BATCH_SIZE must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::QueryBytes => match value {
				Value::Uint64(0) => Err("QUERY_BYTES must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::OracleLsnStep => match value {
				Value::Uint64(0) => Err("ORACLE_LSN_STEP must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::CommitQueueBytes => match value {
				Value::Uint64(0) => {
					Err("COMMIT_QUEUE_BYTES must be greater than zero".to_string())
				}
				_ => Ok(()),
			},
			ConfigKey::FlowPullBatchBytes => match value {
				Value::Uint64(0) => Err("FLOW_PULL_BATCH_BYTES must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::FlowLoadBatchBytes => match value {
				Value::Uint64(0) => Err("FLOW_LOAD_BATCH_BYTES must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::FlowBackfillPieceBytes => match value {
				Value::Uint64(0) => Err("FLOW_BACKFILL_PIECE_BYTES must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::EphemeralSubscriptionLoadBatchBytes => match value {
				Value::Uint64(0) => Err("EPHEMERAL_SUBSCRIPTION_LOAD_BATCH_BYTES must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::MultiPointBufferTotalBytes => match value {
				Value::Uint64(0) => Err(
					"MULTI_POINT_BUFFER_TOTAL_BYTES must be greater than zero; use none to disable the point cache"
						.to_string(),
				),
				_ => Ok(()),
			},
			ConfigKey::MultiRangeBufferTotalBytes => match value {
				Value::Uint64(0) => Err(
					"MULTI_RANGE_BUFFER_TOTAL_BYTES must be greater than zero; use none to disable the range cache"
						.to_string(),
				),
				_ => Ok(()),
			},
			ConfigKey::MultiPointBufferShards => match value {
				Value::Uint16(0) => Err("MULTI_POINT_BUFFER_SHARDS must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::MultiRangeBufferShards => match value {
				Value::Uint16(0) => Err("MULTI_RANGE_BUFFER_SHARDS must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::MultiFlushInterval => match value {
				Value::Duration(d) if d.is_positive() => Ok(()),
				Value::Duration(_) => Err("MULTI_FLUSH_INTERVAL must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::CommitMergeInterval => match value {
				Value::Duration(d) if d.is_positive() => Ok(()),
				Value::Duration(_) => Err("COMMIT_MERGE_INTERVAL must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::DurableSubscriptionBatchDefault => match value {
				Value::Uint64(0) => Err("DURABLE_SUBSCRIPTION_BATCH_DEFAULT must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::DurableSubscriptionBatchMax => match value {
				Value::Uint64(0) => Err("DURABLE_SUBSCRIPTION_BATCH_MAX must be greater than zero".to_string()),
				Value::Uint64(n) if *n > u32::MAX as u64 => {
					Err(format!("DURABLE_SUBSCRIPTION_BATCH_MAX must be at most {}", u32::MAX))
				}
				_ => Ok(()),
			},
			ConfigKey::DurableSubscriptionLeaseDefault => match value {
				Value::Duration(d) if d.is_positive() => Ok(()),
				Value::Duration(_) => Err("DURABLE_SUBSCRIPTION_LEASE_DEFAULT must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::DurableSubscriptionLeaseMax => match value {
				Value::Duration(d) if d.is_positive() => Ok(()),
				Value::Duration(_) => Err("DURABLE_SUBSCRIPTION_LEASE_MAX must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::DurableSubscriptionIdleCap => match value {
				Value::Duration(d) if d.is_positive() => Ok(()),
				Value::Duration(_) => Err("DURABLE_SUBSCRIPTION_IDLE_CAP must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::MultiFlushSliceBytes => match value {
				Value::Uint64(n) if *n > 0 => Ok(()),
				Value::Uint64(_) => Err("MULTI_FLUSH_SLICE_BYTES must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::MultiWalAutocheckpoint => match value {
				Value::Uint64(0) => {
					Err("MULTI_WAL_AUTOCHECKPOINT must be greater than zero".to_string())
				}
				_ => Ok(()),
			},
			ConfigKey::MultiBufferBytes => match value {
				Value::Uint64(n) if *n > 0 => Ok(()),
				Value::Uint64(_) => Err("MULTI_BUFFER_BYTES must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::OperatorBufferBytes => match value {
				Value::Uint64(n) if *n > 0 => Ok(()),
				Value::Uint64(_) => Err("OPERATOR_BUFFER_BYTES must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::OperatorBufferFlushEvery => match value {
				Value::Duration(d) if d.is_positive() => Ok(()),
				Value::Duration(_) => Err("OPERATOR_BUFFER_FLUSH_EVERY must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::OperatorWalAutocheckpoint => match value {
				Value::Uint64(0) => {
					Err("OPERATOR_WAL_AUTOCHECKPOINT must be greater than zero".to_string())
				}
				_ => Ok(()),
			},
			ConfigKey::SingleFlushEvery => match value {
				Value::Duration(d) if d.is_positive() => Ok(()),
				Value::Duration(_) => Err("SINGLE_FLUSH_EVERY must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::HistoricalGcBatchSize => match value {
				Value::Uint64(0) => {
					Err("HISTORICAL_GC_BATCH_SIZE must be greater than zero".to_string())
				}
				_ => Ok(()),
			},
			ConfigKey::HistoricalGcInterval => match value {
				Value::Duration(d) => {
					if d.is_positive() {
						Ok(())
					} else {
						Err("HISTORICAL_GC_INTERVAL must be greater than zero".to_string())
					}
				}
				_ => Ok(()),
			},
			ConfigKey::FlowTick => match value {
				Value::Duration(d) => {
					if d.is_positive() {
						Ok(())
					} else {
						Err("FLOW_TICK must be greater than zero".to_string())
					}
				}
				_ => Ok(()),
			},
			ConfigKey::FlowSampleInterval => match value {
				Value::None {
					..
				} => Ok(()),
				Value::Duration(d) => {
					if d.is_positive() {
						Ok(())
					} else {
						Err("FLOW_SAMPLE_INTERVAL must be greater than zero".to_string())
					}
				}
				_ => Ok(()),
			},
			ConfigKey::FlowWakeCoalesce => match value {
				Value::Duration(d) if d.is_negative() => Err("FLOW_WAKE_COALESCE must not be negative".to_string()),
				_ => Ok(()),
			},
			ConfigKey::FlowFullWakeInterval => match value {
				Value::Duration(d) if d.is_negative() || d.is_zero() => {
					Err("FLOW_FULL_WAKE_INTERVAL must be positive".to_string())
				}
				_ => Ok(()),
			},
			ConfigKey::FlowAheadMax => match value {
				Value::Duration(d) if !d.is_positive() => {
					Err("FLOW_AHEAD_MAX must be greater than zero".to_string())
				}
				_ => Ok(()),
			},
			ConfigKey::FlowActorBatchSize => match value {
				Value::Uint16(0) => Err("FLOW_ACTOR_BATCH_SIZE must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::EphemeralSubscriptionWaitTimeout => match value {
				Value::Duration(d) => {
					if d.is_positive() {
						Ok(())
					} else {
						Err("EPHEMERAL_SUBSCRIPTION_WAIT_TIMEOUT must be greater than zero".to_string())
					}
				}
				_ => Ok(()),
			},
			ConfigKey::FlowJoinProbeBlockSize => match value {
				Value::Uint64(0) => {
					Err("FLOW_JOIN_PROBE_BLOCK_SIZE must be greater than zero".to_string())
				}
				_ => Ok(()),
			},
			ConfigKey::FlowLookupTrackerEntries => match value {
				Value::Uint64(0) => {
					Err("FLOW_LOOKUP_TRACKER_ENTRIES must be greater than zero".to_string())
				}
				_ => Ok(()),
			},
			ConfigKey::FlowLookupCacheEntries => match value {
				Value::Uint64(0) => Err("FLOW_LOOKUP_CACHE_ENTRIES must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::ThreadsAsync => match value {
				Value::Uint16(0) => Err("THREADS_ASYNC must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::ThreadsSignal => match value {
				Value::Uint16(0) => Err("THREADS_SIGNAL must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::ThreadsStorage => match value {
				Value::Uint16(0) => Err("THREADS_STORAGE must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::ThreadsRelief => match value {
				Value::Uint16(0) => Err("THREADS_RELIEF must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::ThreadsFlow => match value {
				Value::Uint16(0) => Err("THREADS_FLOW must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::ThreadsSubscription => match value {
				Value::Uint16(0) => Err("THREADS_SUBSCRIPTION must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::ThreadsTask => match value {
				Value::Uint16(0) => Err("THREADS_TASK must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::ThreadsCompute => match value {
				Value::Uint16(0) => Err("THREADS_COMPUTE must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::ThreadsMaintenance => match value {
				Value::Uint16(0) => Err("THREADS_MAINTENANCE must be greater than zero".to_string()),
				_ => Ok(()),
			},
			ConfigKey::EphemeralSubscriptionWorkerThreads => Ok(()),
			ConfigKey::MetricsFlushInterval => match value {
				Value::Duration(d) => {
					if d.is_positive() {
						Ok(())
					} else {
						Err("METRICS_FLUSH_INTERVAL must be greater than zero".to_string())
					}
				}
				_ => Ok(()),
			},
			ConfigKey::MetricsSampleInterval => match value {
				Value::Duration(d) => {
					if d.is_positive() {
						Ok(())
					} else {
						Err("METRICS_SAMPLE_INTERVAL must be greater than zero".to_string())
					}
				}
				_ => Ok(()),
			},
			ConfigKey::MetricsSnapshotInterval => match value {
				Value::None {
					..
				} => Ok(()),
				Value::Duration(d) => {
					if d.is_positive() {
						Ok(())
					} else {
						Err("METRICS_SNAPSHOT_INTERVAL must be greater than zero".to_string())
					}
				}
				_ => Ok(()),
			},
			ConfigKey::MetricsSnapshotTtl => match value {
				Value::Duration(d) => {
					if d.is_positive() {
						Ok(())
					} else {
						Err("METRICS_SNAPSHOT_TTL must be greater than zero".to_string())
					}
				}
				_ => Ok(()),
			},
			ConfigKey::QueueLeaseTimeoutInterval => match value {
				Value::Duration(d) if !d.is_positive() => {
					Err("QUEUE_LEASE_TIMEOUT_INTERVAL must be greater than zero".to_string())
				}
				_ => Ok(()),
			},
			ConfigKey::QueueExpireInterval => match value {
				Value::Duration(d) if !d.is_positive() => {
					Err("QUEUE_EXPIRE_INTERVAL must be greater than zero".to_string())
				}
				_ => Ok(()),
			},
			_ => Ok(()),
		}
	}

	pub fn accept(&self, value: Value) -> Result<Value, AcceptError> {
		if let Value::None {
			inner,
		} = &value
		{
			if self.is_optional() && self.expected_types().contains(inner) {
				return Ok(value);
			}
			return Err(AcceptError::TypeMismatch {
				expected: self.expected_types().to_vec(),
				actual: value.get_type(),
			});
		}

		if !self.expected_types().contains(&value.get_type()) {
			return Err(AcceptError::TypeMismatch {
				expected: self.expected_types().to_vec(),
				actual: value.get_type(),
			});
		}

		self.validate_canonical(&value).map_err(AcceptError::InvalidValue)?;
		Ok(value)
	}
}
