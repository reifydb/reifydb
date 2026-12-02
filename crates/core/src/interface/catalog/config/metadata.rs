// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::value_type::ValueType;

use crate::interface::catalog::config::ConfigKey;

impl ConfigKey {
	pub fn description(&self) -> &'static str {
		match self {
			Self::OracleWindowSize => "Number of transactions per conflict-detection window.",
			Self::OracleLsnStep => {
				"Number of commit versions between two remembered commit log positions. A smaller step lets the commit log floor follow saved data more closely and keeps more positions in memory."
			}
			Self::QueryRowBatchSize => {
				"Number of rows produced per batch by query / DML pipeline operators."
			}
			Self::QueryBytes => {
				"Maximum bytes a single query may buffer in memory across its blocking operators (joins, sort, top k, distinct) and its accumulated result. A query that would exceed this fails with QUERY_006 instead of growing without bound. Read fresh for each query, so changes take effect immediately."
			}
			Self::ExpireInterval => {
				"How often the expire task scans objects with a row TTL for expired rows."
			}
			Self::ExpireBatchSize => {
				"Max rows examined (and thus evicted) per transaction during an expire tick."
			}
			Self::ExpireMaxBatchesPerTick => {
				"Upper bound on eviction transactions per expire tick. Caps how long one tick can run when draining a backlog; remaining work resumes on the next tick."
			}
			Self::EpochBucketInterval => {
				"Wall-clock width of one durable version-epoch bucket. The epoch log persists at most one \
				 (bucket, commit version) sample per bucket, and those samples are what let TTLs resolve a \
				 cutoff after a restart. Smaller buckets give finer expiry resolution at the cost of more \
				 persisted samples over the history horizon."
			}
			Self::LifecycleStartupDelay => {
				"How long after startup every lifecycle task computes cutoffs but deletes nothing. A \
				 process restarted after a long downtime wakes with a large expired backlog; the startup \
				 delay plus per-class budgets drain it over many ticks instead of one mass eviction."
			}
			Self::MinHistoryHorizon => {
				"Lower bound on the history horizon. The horizon is the longest row ttl declared on a table, ring buffer or series (view ttls do not count), never less than this minimum; epoch samples older than it are removed."
			}
			Self::HistoricalGcBatchSize => {
				"Max historical (key, version) pairs scanned per object per historical GC tick."
			}
			Self::HistoricalGcInterval => {
				"How often the historical-version GC actor sweeps __historical for versions older than the query done-until mark."
			}
			Self::MultiPointBufferTotalBytes => {
				"Total resident byte budget of the multi-version point cache, split evenly across \
				 MULTI_POINT_BUFFER_SHARDS. Must be at least the shard count. None disables the cache \
				 outright, so every point read that misses the commit buffer goes to the persistent tier. Read once at boot; changing it \
				 requires a restart."
			}
			Self::MultiRangeBufferTotalBytes => {
				"Total resident byte budget of the multi-version range cache, split evenly across \
				 MULTI_RANGE_BUFFER_SHARDS. Must be at least the shard count. None disables the cache \
				 outright, so every multi-version range scan goes to the persistent tier. Read once at boot; changing it \
				 requires a restart."
			}
			Self::OperatorRangeTierBytes => {
				"Resident byte budget for one tier of the operator-state range cache. Every cached keyspace \
				 carries its own tier, so total cache memory is this value times the number of cached \
				 keyspaces. None disables the cache outright, so every operator range scan goes to the \
				 persistent tier. Read once at boot; changing it requires a restart."
			}
			Self::MultiPointBufferShards => {
				"Number of lock-striped shards the multi-version point cache total budget is split across. \
				 Raising it divides the same memory into more, smaller shards. Must be >= 1. Read once at boot; changing it \
				 requires a restart."
			}
			Self::MultiRangeBufferShards => {
				"Number of lock-striped shards the multi-version range cache total budget is split across. \
				 Raising it divides the same memory into more, smaller shards. Must be >= 1. Read once at boot; changing it \
				 requires a restart."
			}
			Self::MultiFlushInterval => {
				"How often the persistent-flush actor drains the in-memory commit buffer into the multi \
				 store's SQLite tier. Longer intervals coalesce more writes per flush - a larger WAL - at \
				 the cost of more resident commit-buffer memory and a longer window before data is \
				 materialized in the persistent file. Read once at boot; changing it requires a restart."
			}
			Self::MultiFlushSliceBytes => {
				"Maximum bytes of buffered entries the persistent-flush class moves from the commit \
				 buffer to the SQLite tier in one slice. Bounds how long a single flush holds the lane, \
				 so a large backlog drains across ticks instead of stalling every other lifecycle class \
				 behind it."
			}
			Self::MultiWalAutocheckpoint => {
				"WAL frame threshold for the multi store's SQLite tier: sets the SQLite \
				 wal_autocheckpoint PRAGMA that governs when SQLite folds the WAL back into the main \
				 database. Higher values checkpoint less often with a larger WAL, reducing checkpoint \
				 I/O; lower values keep the WAL small at the cost of more frequent checkpoints. Read once \
				 at boot; changing it requires a restart."
			}
			Self::OperatorResidentBytes => {
				"Byte ceiling on resident operator state. Eviction returns clean state to this limit \
				 once it is exceeded. Dirty state is never evicted, so a tier holding mostly unwritten \
				 state stays above the limit until a flush turns it clean; OPERATOR_DIRTY_BYTES bounds \
				 that. No single operator may hold more than this divided by min(live operators, 16). Read once at boot; \
				 changing it requires a restart."
			}
			Self::OperatorDirtyBytes => {
				"Byte ceiling on unwritten operator state. A flush is triggered once dirty resident state \
				 exceeds this, which bounds both how much memory dirty state may hold and how much one \
				 drain has to write. It defaults to the resident budget, so the flush interval is the \
				 normal trigger and this stays a backstop for a workload that dirties state faster than \
				 the interval anticipates. Read once at boot; changing it requires a restart."
			}
			Self::OperatorResidentFlushEvery => {
				"How often the operator-state flush actor drains dirty resident state into the operator \
				 store's SQLite tier. Operator state stays resident after a flush and is freed \
				 separately by eviction, so memory pressure alone can leave state unflushed \
				 indefinitely, which holds the durable checkpoint back and with it the commit log floor. \
				 Read once at boot; changing it requires a restart."
			}
			Self::OperatorWalAutocheckpoint => {
				"WAL frame threshold for the operator store's SQLite tier: sets the SQLite \
				 wal_autocheckpoint PRAGMA that governs when SQLite folds the WAL back into the main \
				 database. Higher values checkpoint less often with a larger WAL, reducing checkpoint \
				 I/O; lower values keep the WAL small at the cost of more frequent checkpoints. Read \
				 once at boot; changing it requires a restart."
			}
			Self::FlowTick => "How often each deferred flow actor wakes up to dispatch due flows.",
			Self::FlowSampleInterval => {
				"How often each flow actor samples its operators' approximate memory into the \
				 system::metric::runtime::memory samples (scope operator::N). Runs on the operator's \
				 own thread, off the apply path. When none, operator sampling is disabled entirely; when \
				 set, must be > 0."
			}
			Self::FlowWakeCoalesce => {
				"How long a flow that folds its input waits after one wake before it takes the next, so upstream \
				 steps inside the window merge into one drain. Zero wakes on every step. Read once at boot; \
				 changing it requires a restart."
			}
			Self::FlowFullWakeInterval => {
				"How often the flow supervisor wakes every flow after a commit, so a flow with nothing to do moves \
				 its position forward. Read once at boot; changing it requires a restart."
			}
			Self::FlowActorBatchSize => {
				"How many messages a flow actor handles per turn on its worker thread before yielding to the \
				 other actors pinned to that thread. Smaller values let a woken flow run sooner. Must be >= 1. \
				 Read once at boot; changing it requires a restart."
			}
			Self::FlowCommitterShards => {
				"How many committer actors share the flow commits. Each flow always commits through the same \
				 shard, so its own commits stay in order while different flows commit side by side. Must be \
				 >= 1. Read once at boot; changing it requires a restart."
			}
			Self::CommitQueueBytes => {
				"Byte ceiling of the in-memory queue of released commits that feeds flow readers. With the \
				 commit log on, the oldest commits are evicted once the ceiling is exceeded and a reader that \
				 far behind reads them back from the commit log. With the commit log off, nothing above the \
				 slowest reader is evicted, so the ceiling is soft. Read once at boot; changing it requires a \
				 restart."
			}
			Self::FlowPullBatchBytes => {
				"Byte budget a reader applies per pull from the commit queue. A reader that has fallen \
				 behind receives up to this many bytes of decoded changes in one slice, so catch-up is \
				 vectorized instead of per-version."
			}
			Self::FlowLoadBatchBytes => {
				"Byte budget of one catch-up loader read from the commit log on behalf of flows that are \
				 behind the in-memory commit queue. Identical concurrent requests share a single read."
			}
			Self::SubscriptionLoadBatchBytes => {
				"Byte budget of one catch-up loader read from the commit log on behalf of the subscription \
				 reader when it is behind the in-memory commit queue. A read always returns at least one \
				 commit, so a commit larger than this budget still loads."
			}
			Self::SubscriptionWaitTimeout => {
				"Backstop timeout for the subscription reader's wait for a dispatch reply from the \
				 subscription workers. A lost reply would otherwise wedge the reader forever; on timeout the \
				 process aborts with a report naming the consumer, the pending work and the batch. \
				 Must be > 0."
			}
			Self::FlowJoinProbeBlockSize => {
				"Number of opposite-side rows a streaming join pulls per block when probing its stored \
				 state. Bounds resident probe memory without dropping matches; smaller trades fewer \
				 resident rows for more scan round-trips."
			}
			Self::FlowLookupTrackerEntries => {
				"Number of partitions per lookup right storage whose last write version is kept for the \
				 lookup read cache. When full, the oldest write is forgotten and every partition of that \
				 storage counts as written at that version, which costs cache hits but never correctness."
			}
			Self::FlowLookupCacheEntries => {
				"Number of right rows each lookup operator keeps from earlier reads. A kept row is reused \
				 only when no write to its partition happened since it was read; when full, the oldest \
				 read is dropped and read again from storage on its next use."
			}
			Self::ThreadsAsync => {
				"Number of worker threads for the async runtime. Must be >= 1. \
				 Read at boot before the runtime starts; changes require restart."
			}
			Self::ThreadsCoordination => {
				"Number of worker threads for the coordination group (long-lived actors with \
				 tiny high-frequency handlers and periodic background actors); pinned dispatch. \
				 Must be >= 1. Changes require restart."
			}
			Self::ThreadsFlow => {
				"Number of worker threads for the flow group (long-lived heavy-handler actors: \
				 materialized-view flow execution); pinned dispatch. \
				 Must be >= 1. Changes require restart."
			}
			Self::ThreadsTask => {
				"Number of worker threads for the task pool (short-lived work: per-request \
				 actors and one-shot jobs). Must be >= 1. Changes require restart."
			}
			Self::ThreadsCompute => {
				"Number of worker threads for the compute pool (data-parallel work via install(), \
				 never actors). Must be >= 1. Changes require restart."
			}
			Self::ThreadsMaintenance => {
				"Number of worker threads for the maintenance actor pool (lifecycle tasks, operator range \
				 eviction, filter rebuilds). A long slice on one actor holds a thread, so a count of 1 lets \
				 the slowest task delay every other one. Must be >= 1. Changes require restart."
			}
			Self::SubscriptionWorkerThreads => {
				"Number of subscription worker actors that fan out committed changes to ephemeral \
				 subscriptions in parallel. 0 means auto (size to the system thread pool). Higher values \
				 raise fan-out parallelism for many concurrent subscriptions. Changes require restart."
			}
			Self::MetricsFlushInterval => {
				"How often the metric collector flushes accumulated storage accounting into the \
				 system::metric KV store that backs the storage views. Must be > 0."
			}
			Self::MetricsSampleInterval => {
				"How often the metrics sampler polls every domain, rolls the window and publishes the \
				 system::metric ::current and ::total caches. Always on; there is no off value, only a \
				 cadence. Must be > 0. Read once at boot; changing it requires a restart."
			}
			Self::MetricsSnapshotInterval => {
				"How often the published ::current reading of every domain is appended to its ::snapshots \
				 series. When none, no snapshot is ever written; when set, must be > 0 and not shorter than \
				 METRICS_SAMPLE_INTERVAL. Read once at boot; changing it requires a restart."
			}
			Self::MetricsSnapshotTtl => {
				"How long a row stays in every system::metric ::snapshots series before the expire task \
				 drops it. Must be > 0. Applied to each snapshots series at boot; changing it requires a restart."
			}
			Self::QueueLeaseTimeoutInterval => {
				"How often the queue lease timeout task scans for leases whose deadline has passed. A dead worker's item cannot be redelivered sooner than this, so it should stay well below any declared lease ttl."
			}
			Self::QueueLeaseTimeoutBatchSize => {
				"Max queue item-state records one lease timeout slice may scan. Bounds the slice on a deep backlog; the scan resumes from its cursor on the next slice."
			}
			Self::CommitMergeInterval => {
				"How often the commit-merge task merges closed commit-buffer maps off the commit path. Commits merge inline only when the mergeable backlog outgrows the commit store's merge backlog."
			}
			Self::QueueExpireInterval => {
				"How often the queue expire task deletes finished items whose terminal attempt is older than the queue's declared retention.done, and deduplication records past their own ttl."
			}
			Self::QueueExpireBatchSize => {
				"Max records one queue expire slice may scan across its item and deduplication sweeps. Remaining work drains on the next slice."
			}
		}
	}

	pub fn requires_restart(&self) -> bool {
		match self {
			Self::OracleWindowSize => false,
			Self::OracleLsnStep => false,
			Self::QueryRowBatchSize => false,
			Self::QueryBytes => false,
			Self::ExpireInterval => true,
			Self::ExpireBatchSize => false,
			Self::ExpireMaxBatchesPerTick => false,
			Self::EpochBucketInterval => true,
			Self::LifecycleStartupDelay => false,
			Self::MinHistoryHorizon => false,
			Self::HistoricalGcBatchSize => false,
			Self::HistoricalGcInterval => true,
			Self::MultiPointBufferTotalBytes => true,
			Self::MultiRangeBufferTotalBytes => true,
			Self::OperatorRangeTierBytes => true,
			Self::MultiPointBufferShards => true,
			Self::MultiRangeBufferShards => true,
			Self::MultiFlushInterval => true,
			Self::MultiFlushSliceBytes => false,
			Self::MultiWalAutocheckpoint => true,
			Self::OperatorResidentBytes => true,
			Self::OperatorDirtyBytes => true,
			Self::OperatorResidentFlushEvery => true,
			Self::OperatorWalAutocheckpoint => true,
			Self::FlowTick => false,
			Self::FlowSampleInterval => false,
			Self::FlowWakeCoalesce => true,
			Self::FlowFullWakeInterval => true,
			Self::FlowActorBatchSize => true,
			Self::FlowCommitterShards => true,
			Self::CommitQueueBytes => true,
			Self::FlowPullBatchBytes => true,
			Self::FlowLoadBatchBytes => true,
			Self::SubscriptionLoadBatchBytes => true,
			Self::SubscriptionWaitTimeout => false,
			Self::FlowJoinProbeBlockSize => false,
			Self::FlowLookupTrackerEntries => true,
			Self::FlowLookupCacheEntries => false,
			Self::ThreadsAsync => true,
			Self::ThreadsCoordination => true,
			Self::ThreadsFlow => true,
			Self::ThreadsTask => true,
			Self::ThreadsCompute => true,
			Self::ThreadsMaintenance => true,
			Self::SubscriptionWorkerThreads => true,
			Self::MetricsFlushInterval => false,
			Self::MetricsSampleInterval => true,
			Self::MetricsSnapshotInterval => true,
			Self::MetricsSnapshotTtl => true,
			Self::QueueLeaseTimeoutInterval => false,
			Self::QueueLeaseTimeoutBatchSize => false,
			Self::QueueExpireInterval => false,
			Self::QueueExpireBatchSize => false,
			Self::CommitMergeInterval => true,
		}
	}

	pub fn expected_types(&self) -> &'static [ValueType] {
		match self {
			Self::OracleWindowSize => &[ValueType::Uint8],
			Self::OracleLsnStep => &[ValueType::Uint8],
			Self::QueryRowBatchSize => &[ValueType::Uint2],
			Self::QueryBytes => &[ValueType::Uint8],
			Self::ExpireInterval => &[ValueType::Duration],
			Self::ExpireBatchSize => &[ValueType::Uint8],
			Self::ExpireMaxBatchesPerTick => &[ValueType::Uint8],
			Self::EpochBucketInterval => &[ValueType::Duration],
			Self::LifecycleStartupDelay => &[ValueType::Duration],
			Self::MinHistoryHorizon => &[ValueType::Duration],
			Self::HistoricalGcBatchSize => &[ValueType::Uint8],
			Self::HistoricalGcInterval => &[ValueType::Duration],
			Self::MultiPointBufferTotalBytes => &[ValueType::Uint8],
			Self::MultiRangeBufferTotalBytes => &[ValueType::Uint8],
			Self::OperatorRangeTierBytes => &[ValueType::Uint8],
			Self::MultiPointBufferShards => &[ValueType::Uint2],
			Self::MultiRangeBufferShards => &[ValueType::Uint2],
			Self::MultiFlushInterval => &[ValueType::Duration],
			Self::MultiFlushSliceBytes => &[ValueType::Uint8],
			Self::MultiWalAutocheckpoint => &[ValueType::Uint8],
			Self::OperatorResidentBytes => &[ValueType::Uint8],
			Self::OperatorDirtyBytes => &[ValueType::Uint8],
			Self::OperatorResidentFlushEvery => &[ValueType::Duration],
			Self::OperatorWalAutocheckpoint => &[ValueType::Uint8],
			Self::FlowTick => &[ValueType::Duration],
			Self::FlowSampleInterval => &[ValueType::Duration],
			Self::FlowWakeCoalesce => &[ValueType::Duration],
			Self::FlowFullWakeInterval => &[ValueType::Duration],
			Self::FlowActorBatchSize => &[ValueType::Uint2],
			Self::FlowCommitterShards => &[ValueType::Uint2],
			Self::CommitQueueBytes => &[ValueType::Uint8],
			Self::FlowPullBatchBytes => &[ValueType::Uint8],
			Self::FlowLoadBatchBytes => &[ValueType::Uint8],
			Self::SubscriptionLoadBatchBytes => &[ValueType::Uint8],
			Self::SubscriptionWaitTimeout => &[ValueType::Duration],
			Self::FlowJoinProbeBlockSize => &[ValueType::Uint8],
			Self::FlowLookupTrackerEntries => &[ValueType::Uint8],
			Self::FlowLookupCacheEntries => &[ValueType::Uint8],
			Self::ThreadsAsync => &[ValueType::Uint2],
			Self::ThreadsCoordination => &[ValueType::Uint2],
			Self::ThreadsFlow => &[ValueType::Uint2],
			Self::ThreadsTask => &[ValueType::Uint2],
			Self::ThreadsCompute => &[ValueType::Uint2],
			Self::ThreadsMaintenance => &[ValueType::Uint2],
			Self::SubscriptionWorkerThreads => &[ValueType::Uint2],
			Self::MetricsFlushInterval => &[ValueType::Duration],
			Self::MetricsSampleInterval => &[ValueType::Duration],
			Self::MetricsSnapshotInterval => &[ValueType::Duration],
			Self::MetricsSnapshotTtl => &[ValueType::Duration],
			Self::QueueLeaseTimeoutInterval => &[ValueType::Duration],
			Self::QueueLeaseTimeoutBatchSize => &[ValueType::Uint8],
			Self::QueueExpireInterval => &[ValueType::Duration],
			Self::QueueExpireBatchSize => &[ValueType::Uint8],
			Self::CommitMergeInterval => &[ValueType::Duration],
		}
	}

	pub fn is_optional(&self) -> bool {
		match self {
			Self::OracleWindowSize => false,
			Self::OracleLsnStep => false,
			Self::QueryRowBatchSize => false,
			Self::QueryBytes => false,
			Self::ExpireInterval => false,
			Self::ExpireBatchSize => false,
			Self::ExpireMaxBatchesPerTick => false,
			Self::EpochBucketInterval => false,
			Self::LifecycleStartupDelay => false,
			Self::MinHistoryHorizon => false,
			Self::HistoricalGcBatchSize => false,
			Self::HistoricalGcInterval => false,
			Self::MultiPointBufferTotalBytes => true,
			Self::MultiRangeBufferTotalBytes => true,
			Self::OperatorRangeTierBytes => true,
			Self::MultiPointBufferShards => false,
			Self::MultiRangeBufferShards => false,
			Self::MultiFlushInterval => false,
			Self::MultiFlushSliceBytes => false,
			Self::MultiWalAutocheckpoint => false,
			Self::OperatorResidentBytes => false,
			Self::OperatorDirtyBytes => false,
			Self::OperatorResidentFlushEvery => false,
			Self::OperatorWalAutocheckpoint => false,
			Self::FlowTick => false,
			Self::FlowSampleInterval => true,
			Self::FlowWakeCoalesce => false,
			Self::FlowFullWakeInterval => false,
			Self::FlowActorBatchSize => false,
			Self::FlowCommitterShards => false,
			Self::CommitQueueBytes => false,
			Self::FlowPullBatchBytes => false,
			Self::FlowLoadBatchBytes => false,
			Self::SubscriptionLoadBatchBytes => false,
			Self::SubscriptionWaitTimeout => false,
			Self::FlowJoinProbeBlockSize => false,
			Self::FlowLookupTrackerEntries => false,
			Self::FlowLookupCacheEntries => false,
			Self::ThreadsAsync => false,
			Self::ThreadsCoordination => false,
			Self::ThreadsFlow => false,
			Self::ThreadsTask => false,
			Self::ThreadsCompute => false,
			Self::ThreadsMaintenance => false,
			Self::SubscriptionWorkerThreads => false,
			Self::MetricsFlushInterval => false,
			Self::MetricsSampleInterval => false,
			Self::MetricsSnapshotInterval => true,
			Self::MetricsSnapshotTtl => false,
			Self::QueueLeaseTimeoutInterval => false,
			Self::QueueLeaseTimeoutBatchSize => false,
			Self::QueueExpireInterval => false,
			Self::QueueExpireBatchSize => false,
			Self::CommitMergeInterval => false,
		}
	}
}
