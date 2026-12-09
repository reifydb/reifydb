// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::interface::catalog::id::{
	buffer::{RingBufferId, SeriesId},
	column::ColumnId,
	object::{NamespaceId, TableId},
};
pub mod buffer;
pub mod column;
pub mod connector;
pub mod ephemeral_subscription;
pub mod index;
pub mod object;
pub mod routine;

pub(crate) const RESERVED_USER_ID_START: u64 = 16385;

const RESERVED_NAMESPACE_IDS: [u64; 60] = [
	NamespaceId::ROOT.0,
	NamespaceId::SYSTEM.0,
	NamespaceId::DEFAULT.0,
	NamespaceId::SYSTEM_CONFIG.0,
	NamespaceId::SYSTEM_METRIC.0,
	NamespaceId::SYSTEM_PROCEDURE.0,
	NamespaceId::SYSTEM_BINDING.0,
	NamespaceId::SYSTEM_QUEUE.0,
	NamespaceId::RQL.0,
	NamespaceId::SYSTEM_METRIC_PROFILER.0,
	NamespaceId::SYSTEM_METRIC_PROFILER_SPAN.0,
	NamespaceId::SYSTEM_METRIC_RUNTIME.0,
	NamespaceId::SYSTEM_METRIC_RUNTIME_MEMORY.0,
	NamespaceId::SYSTEM_METRIC_RUNTIME_MVCC.0,
	NamespaceId::SYSTEM_METRIC_RUNTIME_OPERATOR.0,
	NamespaceId::SYSTEM_METRIC_PROC.0,
	NamespaceId::SYSTEM_METRIC_PROC_PROCESS.0,
	NamespaceId::SYSTEM_METRIC_PROC_PROCESS_IO.0,
	NamespaceId::SYSTEM_METRIC_PROC_PROCESS_MEMORY.0,
	NamespaceId::SYSTEM_METRIC_PROC_PROCESS_SCHED.0,
	NamespaceId::SYSTEM_METRIC_PROC_CGROUP.0,
	NamespaceId::SYSTEM_METRIC_PROC_CGROUP_IO.0,
	NamespaceId::SYSTEM_METRIC_PROC_CGROUP_MEMORY.0,
	NamespaceId::SYSTEM_METRIC_PROC_CGROUP_CPU.0,
	NamespaceId::SYSTEM_METRIC_PROC_CGROUP_PRESSURE.0,
	NamespaceId::SYSTEM_METRIC_STORE.0,
	NamespaceId::SYSTEM_METRIC_STORE_MULTI.0,
	NamespaceId::SYSTEM_METRIC_STORE_MULTI_COMMIT.0,
	NamespaceId::SYSTEM_METRIC_STORE_MULTI_PERSISTENT.0,
	NamespaceId::SYSTEM_METRIC_STORE_MULTI_RANGE.0,
	NamespaceId::SYSTEM_METRIC_STORE_MULTI_POINT.0,
	NamespaceId::SYSTEM_METRIC_STORE_SINGLE.0,
	NamespaceId::SYSTEM_METRIC_STORE_SINGLE_COMMIT.0,
	NamespaceId::SYSTEM_METRIC_STORE_SINGLE_PERSISTENT.0,
	NamespaceId::SYSTEM_METRIC_STORE_OPERATOR.0,
	NamespaceId::SYSTEM_METRIC_STORE_OPERATOR_RANGE.0,
	NamespaceId::SYSTEM_METRIC_STORE_OPERATOR_RANGE_KEYSPACE.0,
	NamespaceId::SYSTEM_METRIC_STORE_OPERATOR_PERSISTENT.0,
	NamespaceId::SYSTEM_METRIC_INSTRUMENT.0,
	NamespaceId::SYSTEM_METRIC_EPOCH.0,
	NamespaceId::SYSTEM_METRIC_LIFECYCLE.0,
	NamespaceId::SYSTEM_SOURCE.0,
	NamespaceId::STORAGE.0,
	NamespaceId::SYSTEM_METRIC_FLOW.0,
	NamespaceId::SYSTEM_METRIC_FLOW_STATE.0,
	NamespaceId::SYSTEM_METRIC_FLOW_LATENCY.0,
	NamespaceId::SYSTEM_FLOW.0,
	NamespaceId::SYSTEM_FLOW_OPERATOR.0,
	NamespaceId::SYSTEM_FLOW_OPERATOR_LIBRARY.0,
	NamespaceId::SYSTEM_AUTHENTICATION.0,
	NamespaceId::SYSTEM_ENUM.0,
	NamespaceId::SYSTEM_EVENT.0,
	NamespaceId::SYSTEM_VIRTUAL_TABLE.0,
	NamespaceId::SYSTEM_ROW_SHAPE.0,
	NamespaceId::SYSTEM_POLICY.0,
	NamespaceId::SYSTEM_SUBSCRIPTION.0,
	NamespaceId::SYSTEM_PRIMARY_KEY.0,
	NamespaceId::SYSTEM_COLUMN.0,
	NamespaceId::SYSTEM_IDENTITY.0,
	NamespaceId::SYSTEM_WINDOWED_VIEW_GROUP.0,
];

const RESERVED_SOURCE_IDS: [u64; 13] = [
	RingBufferId::REQUEST_HISTORY.0,
	RingBufferId::STATEMENT_STATS.0,
	SeriesId::RUNTIME_MEMORY_SNAPSHOTS.0,
	SeriesId::RUNTIME_MVCC_SNAPSHOTS.0,
	SeriesId::RUNTIME_OPERATORS_SNAPSHOTS.0,
	SeriesId::PROFILER_SPANS_SNAPSHOTS.0,
	SeriesId::INSTRUMENTS_SNAPSHOTS.0,
	SeriesId::EPOCH_SNAPSHOTS.0,
	SeriesId::LIFECYCLE_SNAPSHOTS.0,
	SeriesId::STORAGE_SNAPSHOTS.0,
	SeriesId::FLOW_STATE_SNAPSHOTS.0,
	SeriesId::FLOW_LATENCY_SNAPSHOTS.0,
	TableId::SOURCE_COMPLETENESS.0,
];

const RESERVED_RINGBUFFER_COLUMNS: [ColumnId; 17] = [
	ColumnId::REQUEST_HISTORY_TIMESTAMP,
	ColumnId::REQUEST_HISTORY_OPERATION,
	ColumnId::REQUEST_HISTORY_FINGERPRINT,
	ColumnId::REQUEST_HISTORY_TOTAL_DURATION,
	ColumnId::REQUEST_HISTORY_COMPUTE_DURATION,
	ColumnId::REQUEST_HISTORY_SUCCESS,
	ColumnId::REQUEST_HISTORY_STATEMENT_COUNT,
	ColumnId::REQUEST_HISTORY_NORMALIZED_RQL,
	ColumnId::STATEMENT_STATS_SNAPSHOT_TIMESTAMP,
	ColumnId::STATEMENT_STATS_FINGERPRINT,
	ColumnId::STATEMENT_STATS_NORMALIZED_RQL,
	ColumnId::STATEMENT_STATS_CALLS,
	ColumnId::STATEMENT_STATS_TOTAL_DURATION,
	ColumnId::STATEMENT_STATS_MEAN_DURATION,
	ColumnId::STATEMENT_STATS_MAX_DURATION,
	ColumnId::STATEMENT_STATS_TOTAL_ROWS,
	ColumnId::STATEMENT_STATS_ERRORS,
];

const RESERVED_COLUMN_GROUPS: [&[ColumnId]; 11] = [
	&RESERVED_RINGBUFFER_COLUMNS,
	&ColumnId::RUNTIME_MEMORY_SNAPSHOTS_COLUMNS,
	&ColumnId::RUNTIME_MVCC_SNAPSHOTS_COLUMNS,
	&ColumnId::RUNTIME_OPERATORS_SNAPSHOTS_COLUMNS,
	&ColumnId::INSTRUMENTS_SNAPSHOTS_COLUMNS,
	&ColumnId::PROFILER_SPANS_SNAPSHOTS_COLUMNS,
	&ColumnId::EPOCH_SNAPSHOTS_COLUMNS,
	&ColumnId::LIFECYCLE_SNAPSHOTS_COLUMNS,
	&ColumnId::STORAGE_SNAPSHOTS_COLUMNS,
	&ColumnId::SOURCE_COMPLETENESS_COLUMNS,
	&ColumnId::FLOW_LATENCY_SNAPSHOTS_COLUMNS,
];

const _: () = {
	assert!(
		reserved_u64_all_below(&RESERVED_SOURCE_IDS, RESERVED_USER_ID_START),
		"reserved system source id leaks into the user range"
	);
	assert!(!reserved_u64_has_duplicate(&RESERVED_SOURCE_IDS), "duplicate reserved system source id");
	assert!(
		reserved_columns_all_below(&RESERVED_COLUMN_GROUPS, RESERVED_USER_ID_START),
		"reserved system column id leaks into the user range"
	);
	assert!(!reserved_columns_has_duplicate(&RESERVED_COLUMN_GROUPS), "duplicate reserved system column id");
	assert!(
		reserved_u64_all_below(&RESERVED_NAMESPACE_IDS, RESERVED_USER_ID_START),
		"reserved system namespace id leaks into the user range"
	);
	assert!(!reserved_u64_has_duplicate(&RESERVED_NAMESPACE_IDS), "duplicate reserved system namespace id");
};

const fn reserved_u64_all_below(values: &[u64], limit: u64) -> bool {
	let mut i = 0;
	while i < values.len() {
		if values[i] >= limit {
			return false;
		}
		i += 1;
	}
	true
}

const fn reserved_u64_has_duplicate(values: &[u64]) -> bool {
	let mut i = 0;
	while i < values.len() {
		let mut j = i + 1;
		while j < values.len() {
			if values[i] == values[j] {
				return true;
			}
			j += 1;
		}
		i += 1;
	}
	false
}

const fn reserved_columns_all_below(groups: &[&[ColumnId]], limit: u64) -> bool {
	let mut g = 0;
	while g < groups.len() {
		let group = groups[g];
		let mut i = 0;
		while i < group.len() {
			if group[i].0 >= limit {
				return false;
			}
			i += 1;
		}
		g += 1;
	}
	true
}

const fn reserved_columns_has_duplicate(groups: &[&[ColumnId]]) -> bool {
	let mut g1 = 0;
	while g1 < groups.len() {
		let mut i1 = 0;
		while i1 < groups[g1].len() {
			let value = groups[g1][i1].0;
			let mut g2 = g1;
			let mut i2 = i1 + 1;
			while g2 < groups.len() {
				while i2 < groups[g2].len() {
					if groups[g2][i2].0 == value {
						return true;
					}
					i2 += 1;
				}
				g2 += 1;
				i2 = 0;
			}
			i1 += 1;
		}
		g1 += 1;
	}
	false
}

#[cfg(test)]
mod tests;
