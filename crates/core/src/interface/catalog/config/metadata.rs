// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::value_type::ValueType;

use crate::interface::catalog::config::ConfigKey;

impl ConfigKey {
	pub fn description(&self) -> &'static str {
		match self {
			ConfigKey::OracleWindowSize => "Number of transactions per conflict-detection window.",
			ConfigKey::OracleLsnStep => {
				"Number of commit versions between two remembered commit log positions. A smaller step lets the commit log floor follow saved data more closely and keeps more positions in memory."
			}
			ConfigKey::QueryRowBatchSize => {
				"Number of rows produced per batch by query / DML pipeline operators."
			}
			ConfigKey::QueryBytes => {
				"Maximum bytes a single query may buffer in memory across its blocking operators (joins, sort, top k, distinct) and its accumulated result. A query that would exceed this fails with QUERY_006 instead of growing without bound. Read fresh for each query, so changes take effect immediately."
			}
			ConfigKey::ExpireInterval => {
				"How often the expire task scans objects with a row TTL for expired rows."
			}
			ConfigKey::ExpireBatchSize => {
				"Max rows examined (and thus evicted) per transaction during an expire tick."
			}
			ConfigKey::ExpireMaxBatchesPerTick => {
				"Upper bound on eviction transactions per expire tick. Caps how long one tick can run when draining a backlog; remaining work resumes on the next tick."
			}
			ConfigKey::EpochBucketInterval => {
				"Wall-clock width of one durable version-epoch bucket. The epoch log persists at most one \
				 (bucket, commit version) sample per bucket, and those samples are what let TTLs resolve a \
				 cutoff after a restart. Smaller buckets give finer expiry resolution at the cost of more \
				 persisted samples over the history horizon."
			}
			ConfigKey::LifecycleStartupDelay => {
				"How long after startup every lifecycle task computes cutoffs but deletes nothing. A \
				 process restarted after a long downtime wakes with a large expired backlog; the startup \
				 delay plus per-class budgets drain it over many ticks instead of one mass eviction."
			}
			ConfigKey::MinHistoryHorizon => {
				"Lower bound on the history horizon. The horizon is the longest row ttl declared on a table, ring buffer or series (view ttls do not count), never less than this minimum; epoch samples older than it are removed."
			}
			ConfigKey::HistoricalGcBatchSize => {
				"Max historical (key, version) pairs scanned per object per historical GC tick."
			}
			ConfigKey::HistoricalGcInterval => {
				"How often the historical-version GC actor sweeps __historical for versions older than the query done-until mark."
			}
			ConfigKey::MultiPointBufferTotalBytes => {
				"Total resident byte budget of the multi-version point cache, split evenly across \
				 MULTI_POINT_BUFFER_SHARDS. Must be at least the shard count. None disables the cache \
				 outright, so every point read that misses the commit buffer goes to the persistent tier. Read once at boot; changing it \
				 requires a restart."
			}
			ConfigKey::MultiRangeBufferTotalBytes => {
				"Total resident byte budget of the multi-version range cache, split evenly across \
				 MULTI_RANGE_BUFFER_SHARDS. Must be at least the shard count. None disables the cache \
				 outright, so every multi-version range scan goes to the persistent tier. Read once at boot; changing it \
				 requires a restart."
			}
			ConfigKey::OperatorRangeTierBytes => {
				"Resident byte budget for one tier of the operator-state range cache. Every cached keyspace \
				 carries its own tier, so total cache memory is this value times the number of cached \
				 keyspaces. None disables the cache outright, so every operator range scan goes to the \
				 persistent tier. Read once at boot; changing it requires a restart."
			}
			ConfigKey::MultiPointBufferShards => {
				"Number of lock-striped shards the multi-version point cache total budget is split across. \
				 Raising it divides the same memory into more, smaller shards. Must be >= 1. Read once at boot; changing it \
				 requires a restart."
			}
			ConfigKey::MultiRangeBufferShards => {
				"Number of lock-striped shards the multi-version range cache total budget is split across. \
				 Raising it divides the same memory into more, smaller shards. Must be >= 1. Read once at boot; changing it \
				 requires a restart."
			}
			ConfigKey::MultiFlushInterval => {
				"How often the persistent-flush actor drains the in-memory commit buffer into the multi \
				 store's SQLite tier. Longer intervals coalesce more writes per flush - a larger WAL - at \
				 the cost of more resident commit-buffer memory and a longer window before data is \
				 materialized in the persistent file. Read once at boot; changing it requires a restart."
			}
			ConfigKey::MultiFlushSliceBytes => {
				"Maximum bytes of buffered entries the persistent-flush class moves from the commit \
				 buffer to the SQLite tier in one slice. Bounds how long a single flush holds the lane, \
				 so a large backlog drains across ticks instead of stalling every other lifecycle class \
				 behind it."
			}
			ConfigKey::MultiWalAutocheckpoint => {
				"WAL frame threshold for the multi store's SQLite tier: sets the SQLite \
				 wal_autocheckpoint PRAGMA that governs when SQLite folds the WAL back into the main \
				 database. Higher values checkpoint less often with a larger WAL, reducing checkpoint \
				 I/O; lower values keep the WAL small at the cost of more frequent checkpoints. Read once \
				 at boot; changing it requires a restart."
			}
			ConfigKey::OperatorResidentBytes => {
				"Byte ceiling on resident operator state. Eviction returns clean state to this limit \
				 once it is exceeded. Dirty state is never evicted, so a tier holding mostly unwritten \
				 state stays above the limit until a flush turns it clean; OPERATOR_DIRTY_BYTES bounds \
				 that. No single operator may hold more than this divided by min(live operators, 16). Read once at boot; \
				 changing it requires a restart."
			}
			ConfigKey::OperatorDirtyBytes => {
				"Byte ceiling on unwritten operator state. A flush is triggered once dirty resident state \
				 exceeds this, which bounds both how much memory dirty state may hold and how much one \
				 drain has to write. It defaults to the resident budget, so the flush interval is the \
				 normal trigger and this stays a backstop for a workload that dirties state faster than \
				 the interval anticipates. Read once at boot; changing it requires a restart."
			}
			ConfigKey::OperatorResidentFlushEvery => {
				"How often the operator-state flush actor drains dirty resident state into the operator \
				 store's SQLite tier. Operator state stays resident after a flush and is freed \
				 separately by eviction, so memory pressure alone can leave state unflushed \
				 indefinitely, which holds the durable checkpoint back and with it the commit log floor. \
				 Read once at boot; changing it requires a restart."
			}
			ConfigKey::OperatorWalAutocheckpoint => {
				"WAL frame threshold for the operator store's SQLite tier: sets the SQLite \
				 wal_autocheckpoint PRAGMA that governs when SQLite folds the WAL back into the main \
				 database. Higher values checkpoint less often with a larger WAL, reducing checkpoint \
				 I/O; lower values keep the WAL small at the cost of more frequent checkpoints. Read \
				 once at boot; changing it requires a restart."
			}
			ConfigKey::SingleFlushEvery => {
				"How often the single store flush actor writes buffered single-version state into its \
				 SQLite tier. Under checkpoint sync each flush also syncs the commit log, so this bounds \
				 how long an acknowledged write can stay unsynced. Read once at boot; changing it \
				 requires a restart."
			}
			ConfigKey::FlowTick => "How often each deferred flow actor wakes up to dispatch due flows.",
			ConfigKey::FlowSampleInterval => {
				"How often each flow actor samples its operators' approximate memory into the \
				 system::metric::runtime::memory samples (scope operator::N). Runs on the operator's \
				 own thread, off the apply path. When none, operator sampling is disabled entirely; when \
				 set, must be > 0."
			}
			ConfigKey::FlowWakeCoalesce => {
				"How long a flow that folds its input waits after one wake before it takes the next, so upstream \
				 steps inside the window merge into one drain. Zero wakes on every step. Read once at boot; \
				 changing it requires a restart."
			}
			ConfigKey::FlowFullWakeInterval => {
				"How often the flow supervisor wakes every flow after a commit, so a flow with nothing to do moves \
				 its position forward. Read once at boot; changing it requires a restart."
			}
			ConfigKey::FlowActorBatchSize => {
				"How many messages a flow actor handles per turn on its worker thread before yielding to the \
				 other actors pinned to that thread. Smaller values let a woken flow run sooner. Must be >= 1. \
				 Read once at boot; changing it requires a restart."
			}
			ConfigKey::FlowCommitterShards => {
				"How many committer actors share the flow commits. Each flow always commits through the same \
				 shard, so its own commits stay in order while different flows commit side by side. Must be \
				 >= 1. Read once at boot; changing it requires a restart."
			}
			ConfigKey::CommitQueueBytes => {
				"Byte ceiling of the in-memory queue of released commits that feeds flow readers. With the \
				 commit log on, the oldest commits are evicted once the ceiling is exceeded and a reader that \
				 far behind reads them back from the commit log. With the commit log off, nothing above the \
				 slowest reader is evicted, so the ceiling is soft. Read once at boot; changing it requires a \
				 restart."
			}
			ConfigKey::FlowPullBatchBytes => {
				"Byte budget a reader applies per pull from the commit queue. A reader that has fallen \
				 behind receives up to this many bytes of decoded changes in one slice, so catch-up is \
				 vectorized instead of per-version."
			}
			ConfigKey::FlowLoadBatchBytes => {
				"Byte budget of one catch-up loader read from the commit log on behalf of flows that are \
				 behind the in-memory commit queue. Identical concurrent requests share a single read."
			}
			ConfigKey::FlowBackfillPieceBytes => {
				"Byte budget of one backfill piece. A view created over stored data fills itself in \
				 pieces, each committed on its own once its pending writes reach this budget. The budget \
				 is capped at half the commit log record limit."
			}
			ConfigKey::EphemeralSubscriptionLoadBatchBytes => {
				"Byte budget of one catch-up loader read from the commit log on behalf of the subscription \
				 reader when it is behind the in-memory commit queue. A read always returns at least one \
				 commit, so a commit larger than this budget still loads."
			}
			ConfigKey::EphemeralSubscriptionWaitTimeout => {
				"Backstop timeout for the subscription reader's wait for a dispatch reply from the \
				 subscription workers. A lost reply would otherwise wedge the reader forever; on timeout the \
				 process aborts with a report naming the consumer, the pending work and the batch. \
				 Must be > 0."
			}
			ConfigKey::FlowJoinProbeBlockSize => {
				"Number of opposite-side rows a streaming join pulls per block when probing its stored \
				 state. Bounds resident probe memory without dropping matches; smaller trades fewer \
				 resident rows for more scan round-trips."
			}
			ConfigKey::FlowLookupTrackerEntries => {
				"Number of partitions per lookup right storage whose last write version is kept for the \
				 lookup read cache. When full, the oldest write is forgotten and every partition of that \
				 storage counts as written at that version, which costs cache hits but never correctness."
			}
			ConfigKey::FlowLookupCacheEntries => {
				"Number of right rows each lookup operator keeps from earlier reads. A kept row is reused \
				 only when no write to its partition happened since it was read; when full, the oldest \
				 read is dropped and read again from storage on its next use."
			}
			ConfigKey::ThreadsAsync => {
				"Number of worker threads for the async runtime. Must be >= 1. \
				 Read at boot before the runtime starts; changes require restart."
			}
			ConfigKey::ThreadsSignal => {
				"Number of worker threads for the signal group (tiny high-frequency handlers: the event \
				 bus and the transaction watermark advancers); pinned dispatch with stealing. \
				 Must be >= 1. Changes require restart."
			}
			ConfigKey::ThreadsStorage => {
				"Number of worker threads for the storage group (persistent flush, series materialization, \
				 commit merge and historical gc writers); pinned dispatch with stealing. \
				 Must be >= 1. Changes require restart."
			}
			ConfigKey::ThreadsRelief => {
				"Number of worker threads for the relief group (operator resident and range evictors); \
				 pinned dispatch with stealing. Must be >= 1. Changes require restart."
			}
			ConfigKey::ThreadsFlow => {
				"Number of worker threads for the flow group (long-lived heavy-handler actors: \
				 materialized-view flow execution); pinned dispatch. \
				 Must be >= 1. Changes require restart."
			}
			ConfigKey::ThreadsSubscription => {
				"Number of worker threads for the subscription group (long-lived actors that load, \
				 read and fan out committed changes to ephemeral subscriptions); pinned dispatch. \
				 Must be >= 1. Changes require restart."
			}
			ConfigKey::ThreadsTask => {
				"Number of worker threads for the task pool (short-lived work: per-request \
				 actors and one-shot jobs). Must be >= 1. Changes require restart."
			}
			ConfigKey::ThreadsCompute => {
				"Number of worker threads for the compute pool (data-parallel work via install(), \
				 never actors). Must be >= 1. Changes require restart."
			}
			ConfigKey::ThreadsMaintenance => {
				"Number of worker threads for the maintenance actor pool (lifecycle tasks, operator range \
				 eviction, filter rebuilds). A long slice on one actor holds a thread, so a count of 1 lets \
				 the slowest task delay every other one. Must be >= 1. Changes require restart."
			}
			ConfigKey::EphemeralSubscriptionWorkerThreads => {
				"Number of subscription worker actors that fan out committed changes to ephemeral \
				 ephemeral_subscriptions in parallel. 0 means auto (size to the subscription thread pool). Higher values \
				 raise fan-out parallelism for many concurrent subscriptions. Changes require restart."
			}
			ConfigKey::MetricsFlushInterval => {
				"How often the metric collector flushes accumulated storage accounting into the \
				 system::metric KV store that backs the storage views. Must be > 0."
			}
			ConfigKey::MetricsSampleInterval => {
				"How often the metrics sampler polls every domain, rolls the window and publishes the \
				 system::metric ::current and ::total caches. Always on; there is no off value, only a \
				 cadence. Must be > 0. Read once at boot; changing it requires a restart."
			}
			ConfigKey::MetricsSnapshotInterval => {
				"How often the published ::current reading of every domain is appended to its ::snapshots \
				 series. When none, no snapshot is ever written; when set, must be > 0 and not shorter than \
				 METRICS_SAMPLE_INTERVAL. Read once at boot; changing it requires a restart."
			}
			ConfigKey::MetricsSnapshotTtl => {
				"How long a row stays in every system::metric ::snapshots series before the expire task \
				 drops it. Must be > 0. Applied to each snapshots series at boot; changing it requires a restart."
			}
			ConfigKey::QueueLeaseTimeoutInterval => {
				"How often the queue lease timeout task scans for leases whose deadline has passed. A dead worker's item cannot be redelivered sooner than this, so it should stay well below any declared lease ttl."
			}
			ConfigKey::QueueLeaseTimeoutBatchSize => {
				"Max queue item-state records one lease timeout slice may scan. Bounds the slice on a deep backlog; the scan resumes from its cursor on the next slice."
			}
			ConfigKey::CommitMergeInterval => {
				"How often the commit-merge task merges closed commit-buffer maps off the commit path. Commits merge inline only when the mergeable backlog outgrows the commit store's merge backlog."
			}
			ConfigKey::QueueExpireInterval => {
				"How often the queue expire task deletes finished items whose terminal attempt is older than the queue's declared retention.done, and deduplication records past their own ttl."
			}
			ConfigKey::QueueExpireBatchSize => {
				"Max records one queue expire slice may scan across its item and deduplication sweeps. Remaining work drains on the next slice."
			}
			ConfigKey::DurableSubscriptionBatchDefault => {
				"Records per batch a durable subscription consumer gets when its consume request names no batch size. Capped by DURABLE_SUBSCRIPTION_BATCH_MAX. Must be > 0."
			}
			ConfigKey::DurableSubscriptionBatchMax => {
				"Largest batch size a durable subscription consume request may ask for; a larger one is refused. Must be > 0."
			}
			ConfigKey::DurableSubscriptionLeaseDefault => {
				"Lease a durable subscription batch gets when its consume request names no lease. Capped by DURABLE_SUBSCRIPTION_LEASE_MAX. Must be > 0."
			}
			ConfigKey::DurableSubscriptionLeaseMax => {
				"Longest lease a durable subscription consume or extend request may ask for; a longer one is refused. Must be > 0."
			}
			ConfigKey::DurableSubscriptionIdleCap => {
				"Longest time an idle durable subscription consumer waits before it checks its queue and its source flow again without a wake. Must be > 0."
			}
		}
	}

	pub fn requires_restart(&self) -> bool {
		match self {
			ConfigKey::OracleWindowSize => false,
			ConfigKey::OracleLsnStep => false,
			ConfigKey::QueryRowBatchSize => false,
			ConfigKey::QueryBytes => false,
			ConfigKey::ExpireInterval => true,
			ConfigKey::ExpireBatchSize => false,
			ConfigKey::ExpireMaxBatchesPerTick => false,
			ConfigKey::EpochBucketInterval => true,
			ConfigKey::LifecycleStartupDelay => false,
			ConfigKey::MinHistoryHorizon => false,
			ConfigKey::HistoricalGcBatchSize => false,
			ConfigKey::HistoricalGcInterval => true,
			ConfigKey::MultiPointBufferTotalBytes => true,
			ConfigKey::MultiRangeBufferTotalBytes => true,
			ConfigKey::OperatorRangeTierBytes => true,
			ConfigKey::MultiPointBufferShards => true,
			ConfigKey::MultiRangeBufferShards => true,
			ConfigKey::MultiFlushInterval => true,
			ConfigKey::MultiFlushSliceBytes => false,
			ConfigKey::MultiWalAutocheckpoint => true,
			ConfigKey::OperatorResidentBytes => true,
			ConfigKey::OperatorDirtyBytes => true,
			ConfigKey::OperatorResidentFlushEvery => true,
			ConfigKey::OperatorWalAutocheckpoint => true,
			ConfigKey::SingleFlushEvery => true,
			ConfigKey::FlowTick => false,
			ConfigKey::FlowSampleInterval => false,
			ConfigKey::FlowWakeCoalesce => true,
			ConfigKey::FlowFullWakeInterval => true,
			ConfigKey::FlowActorBatchSize => true,
			ConfigKey::FlowCommitterShards => true,
			ConfigKey::CommitQueueBytes => true,
			ConfigKey::FlowPullBatchBytes => true,
			ConfigKey::FlowLoadBatchBytes => true,
			ConfigKey::FlowBackfillPieceBytes => false,
			ConfigKey::EphemeralSubscriptionLoadBatchBytes => true,
			ConfigKey::EphemeralSubscriptionWaitTimeout => false,
			ConfigKey::FlowJoinProbeBlockSize => false,
			ConfigKey::FlowLookupTrackerEntries => true,
			ConfigKey::FlowLookupCacheEntries => false,
			ConfigKey::ThreadsAsync => true,
			ConfigKey::ThreadsSignal => true,
			ConfigKey::ThreadsStorage => true,
			ConfigKey::ThreadsRelief => true,
			ConfigKey::ThreadsFlow => true,
			ConfigKey::ThreadsSubscription => true,
			ConfigKey::ThreadsTask => true,
			ConfigKey::ThreadsCompute => true,
			ConfigKey::ThreadsMaintenance => true,
			ConfigKey::EphemeralSubscriptionWorkerThreads => true,
			ConfigKey::MetricsFlushInterval => false,
			ConfigKey::MetricsSampleInterval => true,
			ConfigKey::MetricsSnapshotInterval => true,
			ConfigKey::MetricsSnapshotTtl => true,
			ConfigKey::QueueLeaseTimeoutInterval => false,
			ConfigKey::QueueLeaseTimeoutBatchSize => false,
			ConfigKey::QueueExpireInterval => false,
			ConfigKey::QueueExpireBatchSize => false,
			ConfigKey::CommitMergeInterval => true,
			ConfigKey::DurableSubscriptionBatchDefault => false,
			ConfigKey::DurableSubscriptionBatchMax => false,
			ConfigKey::DurableSubscriptionLeaseDefault => false,
			ConfigKey::DurableSubscriptionLeaseMax => false,
			ConfigKey::DurableSubscriptionIdleCap => false,
		}
	}

	pub fn expected_types(&self) -> &'static [ValueType] {
		match self {
			ConfigKey::OracleWindowSize => &[ValueType::Uint64],
			ConfigKey::OracleLsnStep => &[ValueType::Uint64],
			ConfigKey::QueryRowBatchSize => &[ValueType::Uint16],
			ConfigKey::QueryBytes => &[ValueType::Uint64],
			ConfigKey::ExpireInterval => &[ValueType::Duration],
			ConfigKey::ExpireBatchSize => &[ValueType::Uint64],
			ConfigKey::ExpireMaxBatchesPerTick => &[ValueType::Uint64],
			ConfigKey::EpochBucketInterval => &[ValueType::Duration],
			ConfigKey::LifecycleStartupDelay => &[ValueType::Duration],
			ConfigKey::MinHistoryHorizon => &[ValueType::Duration],
			ConfigKey::HistoricalGcBatchSize => &[ValueType::Uint64],
			ConfigKey::HistoricalGcInterval => &[ValueType::Duration],
			ConfigKey::MultiPointBufferTotalBytes => &[ValueType::Uint64],
			ConfigKey::MultiRangeBufferTotalBytes => &[ValueType::Uint64],
			ConfigKey::OperatorRangeTierBytes => &[ValueType::Uint64],
			ConfigKey::MultiPointBufferShards => &[ValueType::Uint16],
			ConfigKey::MultiRangeBufferShards => &[ValueType::Uint16],
			ConfigKey::MultiFlushInterval => &[ValueType::Duration],
			ConfigKey::MultiFlushSliceBytes => &[ValueType::Uint64],
			ConfigKey::MultiWalAutocheckpoint => &[ValueType::Uint64],
			ConfigKey::OperatorResidentBytes => &[ValueType::Uint64],
			ConfigKey::OperatorDirtyBytes => &[ValueType::Uint64],
			ConfigKey::OperatorResidentFlushEvery => &[ValueType::Duration],
			ConfigKey::OperatorWalAutocheckpoint => &[ValueType::Uint64],
			ConfigKey::SingleFlushEvery => &[ValueType::Duration],
			ConfigKey::FlowTick => &[ValueType::Duration],
			ConfigKey::FlowSampleInterval => &[ValueType::Duration],
			ConfigKey::FlowWakeCoalesce => &[ValueType::Duration],
			ConfigKey::FlowFullWakeInterval => &[ValueType::Duration],
			ConfigKey::FlowActorBatchSize => &[ValueType::Uint16],
			ConfigKey::FlowCommitterShards => &[ValueType::Uint16],
			ConfigKey::CommitQueueBytes => &[ValueType::Uint64],
			ConfigKey::FlowPullBatchBytes => &[ValueType::Uint64],
			ConfigKey::FlowLoadBatchBytes => &[ValueType::Uint64],
			ConfigKey::FlowBackfillPieceBytes => &[ValueType::Uint64],
			ConfigKey::EphemeralSubscriptionLoadBatchBytes => &[ValueType::Uint64],
			ConfigKey::EphemeralSubscriptionWaitTimeout => &[ValueType::Duration],
			ConfigKey::FlowJoinProbeBlockSize => &[ValueType::Uint64],
			ConfigKey::FlowLookupTrackerEntries => &[ValueType::Uint64],
			ConfigKey::FlowLookupCacheEntries => &[ValueType::Uint64],
			ConfigKey::ThreadsAsync => &[ValueType::Uint16],
			ConfigKey::ThreadsSignal => &[ValueType::Uint16],
			ConfigKey::ThreadsStorage => &[ValueType::Uint16],
			ConfigKey::ThreadsRelief => &[ValueType::Uint16],
			ConfigKey::ThreadsFlow => &[ValueType::Uint16],
			ConfigKey::ThreadsSubscription => &[ValueType::Uint16],
			ConfigKey::ThreadsTask => &[ValueType::Uint16],
			ConfigKey::ThreadsCompute => &[ValueType::Uint16],
			ConfigKey::ThreadsMaintenance => &[ValueType::Uint16],
			ConfigKey::EphemeralSubscriptionWorkerThreads => &[ValueType::Uint16],
			ConfigKey::MetricsFlushInterval => &[ValueType::Duration],
			ConfigKey::MetricsSampleInterval => &[ValueType::Duration],
			ConfigKey::MetricsSnapshotInterval => &[ValueType::Duration],
			ConfigKey::MetricsSnapshotTtl => &[ValueType::Duration],
			ConfigKey::QueueLeaseTimeoutInterval => &[ValueType::Duration],
			ConfigKey::QueueLeaseTimeoutBatchSize => &[ValueType::Uint64],
			ConfigKey::QueueExpireInterval => &[ValueType::Duration],
			ConfigKey::QueueExpireBatchSize => &[ValueType::Uint64],
			ConfigKey::CommitMergeInterval => &[ValueType::Duration],
			ConfigKey::DurableSubscriptionBatchDefault => &[ValueType::Uint64],
			ConfigKey::DurableSubscriptionBatchMax => &[ValueType::Uint64],
			ConfigKey::DurableSubscriptionLeaseDefault => &[ValueType::Duration],
			ConfigKey::DurableSubscriptionLeaseMax => &[ValueType::Duration],
			ConfigKey::DurableSubscriptionIdleCap => &[ValueType::Duration],
		}
	}

	pub fn is_optional(&self) -> bool {
		match self {
			ConfigKey::OracleWindowSize => false,
			ConfigKey::OracleLsnStep => false,
			ConfigKey::QueryRowBatchSize => false,
			ConfigKey::QueryBytes => false,
			ConfigKey::ExpireInterval => false,
			ConfigKey::ExpireBatchSize => false,
			ConfigKey::ExpireMaxBatchesPerTick => false,
			ConfigKey::EpochBucketInterval => false,
			ConfigKey::LifecycleStartupDelay => false,
			ConfigKey::MinHistoryHorizon => false,
			ConfigKey::HistoricalGcBatchSize => false,
			ConfigKey::HistoricalGcInterval => false,
			ConfigKey::MultiPointBufferTotalBytes => true,
			ConfigKey::MultiRangeBufferTotalBytes => true,
			ConfigKey::OperatorRangeTierBytes => true,
			ConfigKey::MultiPointBufferShards => false,
			ConfigKey::MultiRangeBufferShards => false,
			ConfigKey::MultiFlushInterval => false,
			ConfigKey::MultiFlushSliceBytes => false,
			ConfigKey::MultiWalAutocheckpoint => false,
			ConfigKey::OperatorResidentBytes => false,
			ConfigKey::OperatorDirtyBytes => false,
			ConfigKey::OperatorResidentFlushEvery => false,
			ConfigKey::OperatorWalAutocheckpoint => false,
			ConfigKey::SingleFlushEvery => false,
			ConfigKey::FlowTick => false,
			ConfigKey::FlowSampleInterval => true,
			ConfigKey::FlowWakeCoalesce => false,
			ConfigKey::FlowFullWakeInterval => false,
			ConfigKey::FlowActorBatchSize => false,
			ConfigKey::FlowCommitterShards => false,
			ConfigKey::CommitQueueBytes => false,
			ConfigKey::FlowPullBatchBytes => false,
			ConfigKey::FlowLoadBatchBytes => false,
			ConfigKey::FlowBackfillPieceBytes => false,
			ConfigKey::EphemeralSubscriptionLoadBatchBytes => false,
			ConfigKey::EphemeralSubscriptionWaitTimeout => false,
			ConfigKey::FlowJoinProbeBlockSize => false,
			ConfigKey::FlowLookupTrackerEntries => false,
			ConfigKey::FlowLookupCacheEntries => false,
			ConfigKey::ThreadsAsync => false,
			ConfigKey::ThreadsSignal => false,
			ConfigKey::ThreadsStorage => false,
			ConfigKey::ThreadsRelief => false,
			ConfigKey::ThreadsFlow => false,
			ConfigKey::ThreadsSubscription => false,
			ConfigKey::ThreadsTask => false,
			ConfigKey::ThreadsCompute => false,
			ConfigKey::ThreadsMaintenance => false,
			ConfigKey::EphemeralSubscriptionWorkerThreads => false,
			ConfigKey::MetricsFlushInterval => false,
			ConfigKey::MetricsSampleInterval => false,
			ConfigKey::MetricsSnapshotInterval => true,
			ConfigKey::MetricsSnapshotTtl => false,
			ConfigKey::QueueLeaseTimeoutInterval => false,
			ConfigKey::QueueLeaseTimeoutBatchSize => false,
			ConfigKey::QueueExpireInterval => false,
			ConfigKey::QueueExpireBatchSize => false,
			ConfigKey::CommitMergeInterval => false,
			ConfigKey::DurableSubscriptionBatchDefault => false,
			ConfigKey::DurableSubscriptionBatchMax => false,
			ConfigKey::DurableSubscriptionLeaseDefault => false,
			ConfigKey::DurableSubscriptionLeaseMax => false,
			ConfigKey::DurableSubscriptionIdleCap => false,
		}
	}
}
