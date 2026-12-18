// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_optional_duration_default_is_typed_none() {
	let default = ConfigKey::MetricsSnapshotInterval.value_default();
	assert!(matches!(
		default,
		Value::None {
			inner: ValueType::Duration
		}
	));
}

#[test]
fn test_optional_duration_accept_passes_typed_none() {
	let none = Value::None {
		inner: ValueType::Duration,
	};
	let v = ConfigKey::MetricsSnapshotInterval.accept(none.clone()).unwrap();
	assert_eq!(v, none);
}

#[test]
fn test_optional_duration_accept_passes_positive_duration() {
	let one_sec = Value::duration_seconds(1);
	assert_eq!(ConfigKey::MetricsSnapshotInterval.accept(one_sec.clone()).unwrap(), one_sec);

	let one_hour = Value::duration_seconds(3600);
	assert_eq!(ConfigKey::MetricsSnapshotInterval.accept(one_hour.clone()).unwrap(), one_hour);
}

#[test]
fn test_optional_duration_accept_rejects_zero() {
	let zero = Value::duration_seconds(0);
	match ConfigKey::MetricsSnapshotInterval.accept(zero).unwrap_err() {
		AcceptError::InvalidValue(reason) => {
			assert!(reason.contains("greater than zero"), "unexpected reason: {reason}");
		}
		other => panic!("expected InvalidValue, got {other:?}"),
	}
}

#[test]
fn test_optional_duration_accept_rejects_negative() {
	let negative = Value::duration_seconds(-5);
	assert!(matches!(ConfigKey::MetricsSnapshotInterval.accept(negative), Err(AcceptError::InvalidValue(_))));
}

#[test]
fn test_other_keys_accept_in_type_values() {
	assert!(ConfigKey::OracleWindowSize.accept(Value::Uint64(0)).is_ok());
}

#[test]
fn test_optional_duration_round_trips_through_display_and_from_str() {
	let key: ConfigKey = "METRICS_SNAPSHOT_INTERVAL".parse().unwrap();
	assert_eq!(key, ConfigKey::MetricsSnapshotInterval);
	assert_eq!(format!("{}", ConfigKey::MetricsSnapshotInterval), "METRICS_SNAPSHOT_INTERVAL");
}

#[test]
fn test_optional_duration_in_all() {
	assert!(ConfigKey::all().contains(&ConfigKey::MetricsSnapshotInterval));
}

#[test]
fn test_query_memory_limit_defaults_and_round_trips() {
	assert_eq!(ConfigKey::QueryBytes.production_value(), Value::Uint64(1024 * 1024 * 1024));
	assert_eq!(ConfigKey::QueryBytes.expected_types(), &[ValueType::Uint64]);
	let key: ConfigKey = "QUERY_BYTES".parse().unwrap();
	assert_eq!(key, ConfigKey::QueryBytes);
	assert_eq!(format!("{}", ConfigKey::QueryBytes), "QUERY_BYTES");
}

#[test]
fn test_query_memory_limit_rejects_zero() {
	assert!(ConfigKey::QueryBytes.accept(Value::Uint64(0)).is_err());
	assert_eq!(ConfigKey::QueryBytes.accept(Value::Uint64(1)).unwrap(), Value::Uint64(1));
}

#[test]
fn test_query_memory_limit_requires_restart_and_optional() {
	assert!(!ConfigKey::QueryBytes.requires_restart());

	assert!(!ConfigKey::QueryBytes.is_optional());
}

#[test]
fn test_all_contains_every_compact_key_and_has_expected_len() {
	let all = ConfigKey::all();
	assert_eq!(all.len(), 64);
	assert!(all.contains(&ConfigKey::FlowLookupTrackerEntries));
	assert!(all.contains(&ConfigKey::FlowLookupCacheEntries));
	assert!(all.contains(&ConfigKey::MetricsSnapshotTtl));
	assert!(all.contains(&ConfigKey::FlowFullWakeInterval));
	assert!(all.contains(&ConfigKey::EphemeralSubscriptionLoadBatchBytes));
	assert!(all.contains(&ConfigKey::QueryBytes));
	assert!(all.contains(&ConfigKey::ExpireInterval));
	assert!(all.contains(&ConfigKey::ExpireBatchSize));
	assert!(all.contains(&ConfigKey::ExpireMaxBatchesPerTick));
	assert!(all.contains(&ConfigKey::MultiFlushInterval));
	assert!(all.contains(&ConfigKey::MultiWalAutocheckpoint));
	assert!(all.contains(&ConfigKey::OperatorResidentBytes));
	assert!(all.contains(&ConfigKey::OperatorDirtyBytes));
	assert!(all.contains(&ConfigKey::OperatorResidentFlushEvery));
	assert!(all.contains(&ConfigKey::OperatorWalAutocheckpoint));
	assert!(all.contains(&ConfigKey::SingleFlushEvery));
	assert!(all.contains(&ConfigKey::EphemeralSubscriptionWaitTimeout));
	assert!(all.contains(&ConfigKey::FlowJoinProbeBlockSize));
	assert!(all.contains(&ConfigKey::MinHistoryHorizon));
	assert!(all.contains(&ConfigKey::FlowLoadBatchBytes));
	assert!(all.contains(&ConfigKey::OperatorRangeTierBytes));
	assert!(all.contains(&ConfigKey::OperatorDirtyBytes));
	assert!(all.contains(&ConfigKey::MultiPointBufferShards));
	assert!(all.contains(&ConfigKey::MultiRangeBufferShards));
	assert!(all.contains(&ConfigKey::CommitQueueBytes));
	assert!(all.contains(&ConfigKey::FlowPullBatchBytes));
	assert!(all.contains(&ConfigKey::FlowLoadBatchBytes));
	assert!(all.contains(&ConfigKey::QueryRowBatchSize));
	assert!(all.contains(&ConfigKey::ThreadsAsync));
	assert!(!all.iter().any(|key| key.to_string() == "THREADS_COORDINATION"));
	assert!(all.contains(&ConfigKey::ThreadsSignal));
	assert!(all.contains(&ConfigKey::ThreadsStorage));
	assert!(all.contains(&ConfigKey::ThreadsRelief));
	assert!(all.contains(&ConfigKey::ThreadsFlow));
	assert!(all.contains(&ConfigKey::ThreadsSubscription));
	assert!(all.contains(&ConfigKey::ThreadsTask));
	assert!(all.contains(&ConfigKey::ThreadsCompute));
	assert!(all.contains(&ConfigKey::ThreadsMaintenance));
	assert!(all.contains(&ConfigKey::MetricsFlushInterval));
	assert!(all.contains(&ConfigKey::EphemeralSubscriptionWorkerThreads));
	assert!(all.contains(&ConfigKey::FlowSampleInterval));
	assert!(all.contains(&ConfigKey::MetricsSampleInterval));
	assert!(all.contains(&ConfigKey::MetricsSnapshotInterval));
	assert!(all.contains(&ConfigKey::QueueLeaseTimeoutInterval));
	assert!(all.contains(&ConfigKey::QueueLeaseTimeoutBatchSize));
	assert!(all.contains(&ConfigKey::QueueExpireInterval));
	assert!(all.contains(&ConfigKey::QueueExpireBatchSize));
	assert!(all.contains(&ConfigKey::CommitMergeInterval));
	assert!(all.contains(&ConfigKey::DurableSubscriptionBatchDefault));
	assert!(all.contains(&ConfigKey::DurableSubscriptionBatchMax));
	assert!(all.contains(&ConfigKey::DurableSubscriptionLeaseDefault));
	assert!(all.contains(&ConfigKey::DurableSubscriptionLeaseMax));
	assert!(all.contains(&ConfigKey::DurableSubscriptionIdleCap));
}

#[test]
fn test_metrics_sample_interval_is_always_on() {
	assert_eq!(ConfigKey::MetricsSampleInterval.value_default(), Value::duration_seconds(10));
	assert_eq!(ConfigKey::MetricsSampleInterval.expected_types(), &[ValueType::Duration]);
	assert!(!ConfigKey::MetricsSampleInterval.is_optional(), "there is no off value, only a cadence");
	assert!(ConfigKey::MetricsSampleInterval.requires_restart(), "read once at boot");

	let ten = Value::duration_seconds(10);
	assert_eq!(ConfigKey::MetricsSampleInterval.accept(ten.clone()).unwrap(), ten);
	let zero = Value::duration_seconds(0);
	assert!(matches!(ConfigKey::MetricsSampleInterval.accept(zero), Err(AcceptError::InvalidValue(_))));
}

#[test]
fn test_metrics_snapshot_interval_accepts_none_and_positive_rejects_zero() {
	assert_eq!(
		ConfigKey::MetricsSnapshotInterval.value_default(),
		Value::None {
			inner: ValueType::Duration
		},
		"snapshotting must be opt-in"
	);
	assert!(ConfigKey::MetricsSnapshotInterval.is_optional(), "none must stay accepted to turn it off");
	assert!(ConfigKey::MetricsSnapshotInterval.requires_restart(), "read once at boot");

	let none = Value::None {
		inner: ValueType::Duration,
	};
	assert_eq!(ConfigKey::MetricsSnapshotInterval.accept(none.clone()).unwrap(), none);

	let minute = Value::duration_seconds(60);
	assert_eq!(ConfigKey::MetricsSnapshotInterval.accept(minute.clone()).unwrap(), minute);

	let zero = Value::duration_seconds(0);
	match ConfigKey::MetricsSnapshotInterval.accept(zero).unwrap_err() {
		AcceptError::InvalidValue(reason) => {
			assert!(reason.contains("must be greater than zero"), "unexpected reason: {reason}");
		}
		other => panic!("expected InvalidValue, got {other:?}"),
	}
}

#[test]
fn test_metrics_sampler_keys_round_trip() {
	for (key, name) in [
		(ConfigKey::MetricsSampleInterval, "METRICS_SAMPLE_INTERVAL"),
		(ConfigKey::MetricsSnapshotInterval, "METRICS_SNAPSHOT_INTERVAL"),
	] {
		assert_eq!(format!("{key}"), name);
		assert_eq!(name.parse::<ConfigKey>().unwrap(), key);
	}
}

#[test]
fn test_flow_sample_interval_metadata() {
	assert_eq!(ConfigKey::FlowSampleInterval.value_default(), Value::duration_seconds(60));
	assert_eq!(ConfigKey::FlowSampleInterval.expected_types(), &[ValueType::Duration]);
	assert!(ConfigKey::FlowSampleInterval.is_optional());
}

#[test]
fn test_flow_sample_interval_round_trip() {
	assert_eq!("FLOW_SAMPLE_INTERVAL".parse::<ConfigKey>().unwrap(), ConfigKey::FlowSampleInterval);
	assert_eq!(format!("{}", ConfigKey::FlowSampleInterval), "FLOW_SAMPLE_INTERVAL");
}

#[test]
fn test_flow_sample_interval_accepts_none_and_positive_rejects_zero() {
	let none = Value::None {
		inner: ValueType::Duration,
	};
	assert_eq!(
		ConfigKey::FlowSampleInterval.accept(none.clone()).unwrap(),
		none,
		"none must be accepted so sampling can be turned off"
	);

	let minute = Value::duration_seconds(60);
	assert_eq!(ConfigKey::FlowSampleInterval.accept(minute.clone()).unwrap(), minute);

	let zero = Value::duration_seconds(0);
	assert!(matches!(ConfigKey::FlowSampleInterval.accept(zero), Err(AcceptError::InvalidValue(_))));
}

#[test]
fn test_flow_full_wake_interval_keeps_production_at_the_old_constant_and_rejects_a_busy_loop() {
	let key = ConfigKey::FlowFullWakeInterval;
	assert_eq!(key.production_value(), Value::duration_milliseconds(100));
	assert_eq!(key.testing_value(), Value::duration_milliseconds(1));
	assert!(key.requires_restart());
	assert!(!key.is_optional());
	assert_eq!(key.to_string().parse::<ConfigKey>().unwrap(), key);
	assert!(key.accept(Value::duration_milliseconds(0)).is_err());
	assert!(key.accept(Value::duration_milliseconds(-1)).is_err());
	assert!(key.accept(Value::duration_milliseconds(1)).is_ok());
}

#[test]
fn test_flow_latency_knobs_default_to_the_behaviour_they_replaced() {
	assert_eq!(ConfigKey::FlowWakeCoalesce.value_default(), Value::duration_milliseconds(20));
	assert_eq!(ConfigKey::FlowActorBatchSize.value_default(), Value::Uint16(8));
	assert_eq!(ConfigKey::FlowCommitterShards.value_default(), Value::Uint16(1));
	assert_eq!(ConfigKey::FlowWakeCoalesce.expected_types(), &[ValueType::Duration]);
	assert_eq!(ConfigKey::FlowActorBatchSize.expected_types(), &[ValueType::Uint16]);
	assert_eq!(ConfigKey::FlowCommitterShards.expected_types(), &[ValueType::Uint16]);
	for key in [ConfigKey::FlowWakeCoalesce, ConfigKey::FlowActorBatchSize, ConfigKey::FlowCommitterShards] {
		assert!(key.requires_restart(), "{key} is read once when the flow subsystem starts");
		assert!(!key.is_optional(), "{key} has no off state");
	}
}

#[test]
fn test_flow_latency_knobs_round_trip_their_names() {
	for (name, key) in [
		("FLOW_WAKE_COALESCE", ConfigKey::FlowWakeCoalesce),
		("FLOW_ACTOR_BATCH_SIZE", ConfigKey::FlowActorBatchSize),
		("FLOW_COMMITTER_SHARDS", ConfigKey::FlowCommitterShards),
	] {
		assert_eq!(name.parse::<ConfigKey>().unwrap(), key);
		assert_eq!(format!("{key}"), name);
	}
}

#[test]
fn test_flow_latency_knobs_reject_values_that_stall_or_break_the_flows() {
	let zero = Value::duration_seconds(0);
	assert_eq!(ConfigKey::FlowWakeCoalesce.accept(zero.clone()).unwrap(), zero, "zero turns coalescing off");
	assert!(matches!(
		ConfigKey::FlowWakeCoalesce.accept(Value::duration_milliseconds(-1)),
		Err(AcceptError::InvalidValue(_))
	));
	assert!(matches!(ConfigKey::FlowActorBatchSize.accept(Value::Uint16(0)), Err(AcceptError::InvalidValue(_))));
	assert!(matches!(ConfigKey::FlowCommitterShards.accept(Value::Uint16(0)), Err(AcceptError::InvalidValue(_))));
	assert_eq!(ConfigKey::FlowActorBatchSize.accept(Value::Uint16(1)).unwrap(), Value::Uint16(1));
	assert_eq!(ConfigKey::FlowCommitterShards.accept(Value::Uint16(4)).unwrap(), Value::Uint16(4));
}

#[test]
fn test_metrics_flush_interval_metadata() {
	assert_eq!(ConfigKey::MetricsFlushInterval.value_default(), Value::duration_seconds(10));
	assert_eq!(ConfigKey::MetricsFlushInterval.expected_types(), &[ValueType::Duration]);
	assert!(!ConfigKey::MetricsFlushInterval.is_optional());
	assert!(!ConfigKey::MetricsFlushInterval.requires_restart());
}

#[test]
fn test_metrics_flush_interval_round_trip() {
	assert_eq!("METRICS_FLUSH_INTERVAL".parse::<ConfigKey>().unwrap(), ConfigKey::MetricsFlushInterval);
	assert_eq!(format!("{}", ConfigKey::MetricsFlushInterval), "METRICS_FLUSH_INTERVAL");
}

#[test]
fn test_metrics_flush_interval_accepts_positive_rejects_zero() {
	let ten = Value::duration_seconds(10);
	assert_eq!(ConfigKey::MetricsFlushInterval.accept(ten.clone()).unwrap(), ten);

	let zero = Value::duration_seconds(0);
	assert!(matches!(ConfigKey::MetricsFlushInterval.accept(zero), Err(AcceptError::InvalidValue(_))));
}

#[test]
fn test_threads_keys_round_trip() {
	assert_eq!("THREADS_ASYNC".parse::<ConfigKey>().unwrap(), ConfigKey::ThreadsAsync);
	assert_eq!("THREADS_SIGNAL".parse::<ConfigKey>().unwrap(), ConfigKey::ThreadsSignal);
	assert_eq!("THREADS_STORAGE".parse::<ConfigKey>().unwrap(), ConfigKey::ThreadsStorage);
	assert_eq!("THREADS_RELIEF".parse::<ConfigKey>().unwrap(), ConfigKey::ThreadsRelief);
	assert_eq!("THREADS_FLOW".parse::<ConfigKey>().unwrap(), ConfigKey::ThreadsFlow);
	assert_eq!("THREADS_SUBSCRIPTION".parse::<ConfigKey>().unwrap(), ConfigKey::ThreadsSubscription);
	assert_eq!("THREADS_TASK".parse::<ConfigKey>().unwrap(), ConfigKey::ThreadsTask);
	assert_eq!("THREADS_COMPUTE".parse::<ConfigKey>().unwrap(), ConfigKey::ThreadsCompute);
	assert_eq!("THREADS_MAINTENANCE".parse::<ConfigKey>().unwrap(), ConfigKey::ThreadsMaintenance);
	assert_eq!(format!("{}", ConfigKey::ThreadsAsync), "THREADS_ASYNC");
	assert_eq!(format!("{}", ConfigKey::ThreadsSignal), "THREADS_SIGNAL");
	assert_eq!(format!("{}", ConfigKey::ThreadsStorage), "THREADS_STORAGE");
	assert_eq!(format!("{}", ConfigKey::ThreadsRelief), "THREADS_RELIEF");
	assert_eq!(format!("{}", ConfigKey::ThreadsFlow), "THREADS_FLOW");
	assert_eq!(format!("{}", ConfigKey::ThreadsSubscription), "THREADS_SUBSCRIPTION");
	assert_eq!(format!("{}", ConfigKey::ThreadsTask), "THREADS_TASK");
	assert_eq!(format!("{}", ConfigKey::ThreadsCompute), "THREADS_COMPUTE");
	assert_eq!(format!("{}", ConfigKey::ThreadsMaintenance), "THREADS_MAINTENANCE");
}

#[test]
fn test_threads_defaults() {
	assert_eq!(ConfigKey::ThreadsAsync.production_value(), Value::Uint16(1));
	assert_eq!(ConfigKey::ThreadsSignal.production_value(), Value::Uint16(2));
	assert_eq!(ConfigKey::ThreadsStorage.production_value(), Value::Uint16(6));
	assert_eq!(ConfigKey::ThreadsRelief.production_value(), Value::Uint16(1));
	assert_eq!(ConfigKey::ThreadsFlow.production_value(), Value::Uint16(2));
	assert_eq!(ConfigKey::ThreadsSubscription.production_value(), Value::Uint16(2));
	assert_eq!(ConfigKey::ThreadsTask.production_value(), Value::Uint16(2));
	assert_eq!(ConfigKey::ThreadsCompute.production_value(), Value::Uint16(2));
	assert_eq!(ConfigKey::ThreadsMaintenance.production_value(), Value::Uint16(1));
}

#[test]
fn test_threads_reject_zero() {
	for key in [
		ConfigKey::ThreadsAsync,
		ConfigKey::ThreadsSignal,
		ConfigKey::ThreadsStorage,
		ConfigKey::ThreadsRelief,
		ConfigKey::ThreadsFlow,
		ConfigKey::ThreadsSubscription,
		ConfigKey::ThreadsTask,
		ConfigKey::ThreadsCompute,
		ConfigKey::ThreadsMaintenance,
	] {
		match key.accept(Value::Uint16(0)).unwrap_err() {
			AcceptError::InvalidValue(reason) => {
				assert!(reason.contains("greater than zero"), "{key}: unexpected reason: {reason}");
			}
			other => panic!("{key}: expected InvalidValue, got {other:?}"),
		}
	}
}

#[test]
fn test_threads_accept_positive() {
	assert_eq!(ConfigKey::ThreadsAsync.accept(Value::Uint16(4)).unwrap(), Value::Uint16(4));
	assert_eq!(ConfigKey::ThreadsSignal.accept(Value::Uint16(8)).unwrap(), Value::Uint16(8));
	assert_eq!(ConfigKey::ThreadsStorage.accept(Value::Uint16(8)).unwrap(), Value::Uint16(8));
	assert_eq!(ConfigKey::ThreadsRelief.accept(Value::Uint16(8)).unwrap(), Value::Uint16(8));
	assert_eq!(ConfigKey::ThreadsFlow.accept(Value::Uint16(16)).unwrap(), Value::Uint16(16));
	assert_eq!(ConfigKey::ThreadsSubscription.accept(Value::Uint16(16)).unwrap(), Value::Uint16(16));
	assert_eq!(ConfigKey::ThreadsTask.accept(Value::Uint16(4)).unwrap(), Value::Uint16(4));
	assert_eq!(ConfigKey::ThreadsCompute.accept(Value::Uint16(2)).unwrap(), Value::Uint16(2));
	assert_eq!(ConfigKey::ThreadsMaintenance.accept(Value::Uint16(4)).unwrap(), Value::Uint16(4));
}

#[test]
fn test_threads_reject_int32_for_uint16_key() {
	assert!(matches!(ConfigKey::ThreadsTask.accept(Value::Int32(8)), Err(AcceptError::TypeMismatch { .. })));
}

#[test]
fn test_threads_require_restart() {
	assert!(ConfigKey::ThreadsAsync.requires_restart());
	assert!(ConfigKey::ThreadsSignal.requires_restart());
	assert!(ConfigKey::ThreadsStorage.requires_restart());
	assert!(ConfigKey::ThreadsRelief.requires_restart());
	assert!(ConfigKey::ThreadsFlow.requires_restart());
	assert!(ConfigKey::ThreadsSubscription.requires_restart());
	assert!(ConfigKey::ThreadsTask.requires_restart());
	assert!(ConfigKey::ThreadsCompute.requires_restart());
	assert!(ConfigKey::ThreadsMaintenance.requires_restart());
}

#[test]
fn test_query_row_batch_size_default_is_uint16_128() {
	assert_eq!(ConfigKey::QueryRowBatchSize.production_value(), Value::Uint16(128));
}

#[test]
fn test_query_row_batch_size_round_trips_through_display_and_from_str() {
	let key: ConfigKey = "QUERY_ROW_BATCH_SIZE".parse().unwrap();
	assert_eq!(key, ConfigKey::QueryRowBatchSize);
	assert_eq!(format!("{}", ConfigKey::QueryRowBatchSize), "QUERY_ROW_BATCH_SIZE");
}

#[test]
fn test_query_row_batch_size_accept_rejects_zero() {
	match ConfigKey::QueryRowBatchSize.accept(Value::Uint16(0)).unwrap_err() {
		AcceptError::InvalidValue(reason) => {
			assert!(reason.contains("greater than zero"), "unexpected reason: {reason}");
		}
		other => panic!("expected InvalidValue, got {other:?}"),
	}
}

#[test]
fn test_query_row_batch_size_accept_passes_positive() {
	assert_eq!(ConfigKey::QueryRowBatchSize.accept(Value::Uint16(1)).unwrap(), Value::Uint16(1));
	assert_eq!(ConfigKey::QueryRowBatchSize.accept(Value::Uint16(1024)).unwrap(), Value::Uint16(1024));
}

#[test]
fn test_query_row_batch_size_rejects_mismatched_type() {
	assert!(matches!(ConfigKey::QueryRowBatchSize.accept(Value::Int32(64)), Err(AcceptError::TypeMismatch { .. })));
	assert!(matches!(ConfigKey::QueryRowBatchSize.accept(Value::Int32(0)), Err(AcceptError::TypeMismatch { .. })));
}

#[test]
fn test_accept_rejects_int32_for_uint64_key() {
	assert!(matches!(
		ConfigKey::FlowLoadBatchBytes.accept(Value::Int32(1024)),
		Err(AcceptError::TypeMismatch { .. })
	));
	assert!(matches!(
		ConfigKey::FlowLoadBatchBytes.accept(Value::Int64(2048)),
		Err(AcceptError::TypeMismatch { .. })
	));
}

#[test]
fn test_accept_rejects_zero_of_canonical_type() {
	match ConfigKey::FlowLoadBatchBytes.accept(Value::Uint64(0)).unwrap_err() {
		AcceptError::InvalidValue(reason) => {
			assert!(reason.contains("greater than zero"));
		}
		other => panic!("expected InvalidValue, got {other:?}"),
	}
}

#[test]
fn test_accept_rejects_negative_int_for_uint64_key() {
	assert!(matches!(
		ConfigKey::FlowLoadBatchBytes.accept(Value::Int32(-1)),
		Err(AcceptError::TypeMismatch { .. })
	));
}

#[test]
fn test_accept_rejects_int_for_duration_key() {
	assert!(matches!(ConfigKey::MinHistoryHorizon.accept(Value::Int32(60)), Err(AcceptError::TypeMismatch { .. })));
}

#[test]
fn test_accept_idempotent_on_canonical_uint64() {
	let canonical = Value::Uint64(42);
	assert_eq!(ConfigKey::OracleWindowSize.accept(canonical.clone()).unwrap(), canonical);
}

#[test]
fn test_accept_idempotent_on_canonical_duration() {
	let canonical = Value::duration_seconds(5);
	assert_eq!(ConfigKey::MinHistoryHorizon.accept(canonical.clone()).unwrap(), canonical);
}

#[test]
fn test_accept_rejects_typed_none_for_non_optional_key() {
	let err = ConfigKey::FlowLoadBatchBytes
		.accept(Value::None {
			inner: ValueType::Uint64,
		})
		.unwrap_err();
	assert!(matches!(err, AcceptError::TypeMismatch { .. }));
}

#[test]
fn test_accept_passes_typed_none_for_optional_key() {
	let none = Value::None {
		inner: ValueType::Duration,
	};
	assert_eq!(ConfigKey::MetricsSnapshotInterval.accept(none.clone()).unwrap(), none);
}

#[test]
fn test_accept_rejects_wrong_inner_type_typed_none_for_optional_key() {
	let err = ConfigKey::MetricsSnapshotInterval
		.accept(Value::None {
			inner: ValueType::Uint64,
		})
		.unwrap_err();
	assert!(matches!(err, AcceptError::TypeMismatch { .. }));
}

#[test]
fn test_historical_gc_keys_round_trip() {
	assert_eq!("HISTORICAL_GC_BATCH_SIZE".parse::<ConfigKey>().unwrap(), ConfigKey::HistoricalGcBatchSize);
	assert_eq!("HISTORICAL_GC_INTERVAL".parse::<ConfigKey>().unwrap(), ConfigKey::HistoricalGcInterval);
	assert_eq!(format!("{}", ConfigKey::HistoricalGcBatchSize), "HISTORICAL_GC_BATCH_SIZE");
	assert_eq!(format!("{}", ConfigKey::HistoricalGcInterval), "HISTORICAL_GC_INTERVAL");
}

#[test]
fn test_historical_gc_defaults() {
	assert_eq!(ConfigKey::HistoricalGcBatchSize.production_value(), Value::Uint64(50_000));
	assert!(matches!(ConfigKey::HistoricalGcInterval.production_value(), Value::Duration(_)));
}

#[test]
fn test_historical_gc_batch_size_rejects_zero() {
	match ConfigKey::HistoricalGcBatchSize.accept(Value::Uint64(0)).unwrap_err() {
		AcceptError::InvalidValue(reason) => {
			assert!(reason.contains("greater than zero"), "unexpected reason: {reason}");
		}
		other => panic!("expected InvalidValue, got {other:?}"),
	}
}

#[test]
fn test_historical_gc_interval_rejects_zero() {
	let zero = Value::duration_seconds(0);
	match ConfigKey::HistoricalGcInterval.accept(zero).unwrap_err() {
		AcceptError::InvalidValue(reason) => {
			assert!(reason.contains("greater than zero"), "unexpected reason: {reason}");
		}
		other => panic!("expected InvalidValue, got {other:?}"),
	}
}

#[test]
fn test_operator_flush_budget_bytes_metadata() {
	assert_eq!(ConfigKey::OperatorResidentBytes.production_value(), Value::Uint64(128 * 1024 * 1024));
	assert_eq!(ConfigKey::OperatorResidentBytes.expected_types(), &[ValueType::Uint64]);
	assert!(!ConfigKey::OperatorResidentBytes.is_optional());
	assert!(
		ConfigKey::OperatorResidentBytes.requires_restart(),
		"the budget sizes a MemoryBudget built once with the commit tier; declaring it live would \
		 promise a rewrite that no running store can adopt"
	);
}

#[test]
fn test_operator_flush_budget_bytes_rejects_zero() {
	match ConfigKey::OperatorResidentBytes.accept(Value::Uint64(0)).unwrap_err() {
		AcceptError::InvalidValue(reason) => {
			assert!(reason.contains("greater than zero"), "unexpected reason: {reason}");
		}
		other => panic!("expected InvalidValue, got {other:?}"),
	}
	assert_eq!(ConfigKey::OperatorResidentBytes.accept(Value::Uint64(1)).unwrap(), Value::Uint64(1));
}

#[test]
fn test_operator_flush_budget_bytes_round_trips_through_display_and_from_str() {
	assert_eq!("OPERATOR_RESIDENT_BYTES".parse::<ConfigKey>().unwrap(), ConfigKey::OperatorResidentBytes);
	assert_eq!(format!("{}", ConfigKey::OperatorResidentBytes), "OPERATOR_RESIDENT_BYTES");
}

#[test]
fn test_operator_wal_autocheckpoint_metadata() {
	assert_eq!(ConfigKey::OperatorWalAutocheckpoint.production_value(), Value::Uint64(1000000));
	assert_eq!(ConfigKey::OperatorWalAutocheckpoint.expected_types(), &[ValueType::Uint64]);
	assert!(!ConfigKey::OperatorWalAutocheckpoint.is_optional());
	assert!(ConfigKey::OperatorWalAutocheckpoint.requires_restart());
}

#[test]
fn test_operator_wal_autocheckpoint_rejects_zero() {
	match ConfigKey::OperatorWalAutocheckpoint.accept(Value::Uint64(0)).unwrap_err() {
		AcceptError::InvalidValue(reason) => {
			assert!(reason.contains("greater than zero"), "unexpected reason: {reason}");
		}
		other => panic!("expected InvalidValue, got {other:?}"),
	}
	assert_eq!(ConfigKey::OperatorWalAutocheckpoint.accept(Value::Uint64(1)).unwrap(), Value::Uint64(1));
}

#[test]
fn test_operator_wal_autocheckpoint_round_trips_through_display_and_from_str() {
	assert_eq!("OPERATOR_WAL_AUTOCHECKPOINT".parse::<ConfigKey>().unwrap(), ConfigKey::OperatorWalAutocheckpoint);
	assert_eq!(format!("{}", ConfigKey::OperatorWalAutocheckpoint), "OPERATOR_WAL_AUTOCHECKPOINT");
}

#[test]
fn test_oracle_lsn_step_defaults_round_trips_and_rejects_zero() {
	let key = ConfigKey::OracleLsnStep;
	assert_eq!(key.production_value(), Value::Uint64(4096));
	assert_eq!(key.testing_value(), Value::Uint64(4096));
	assert_eq!(key.to_string().parse::<ConfigKey>().unwrap(), key);
	assert_eq!(key.to_string(), "ORACLE_LSN_STEP");
	assert!(!key.requires_restart());
	match key.accept(Value::Uint64(0)).unwrap_err() {
		AcceptError::InvalidValue(reason) => assert!(reason.contains("greater than zero")),
		other => panic!("expected InvalidValue, got {other:?}"),
	}
	assert_eq!(key.accept(Value::Uint64(1)).unwrap(), Value::Uint64(1));
}
