// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_store_multi::{
	MultiStore,
	store::MultiObjectSize,
	tier::{point::MultiPointShardMetrics, range::MultiRangeShardMetrics},
};
use reifydb_store_operator::{range::tiers::RangeKeyspaceMetrics, store::OperatorStore};
use reifydb_store_single::SingleStore;
use reifydb_value::value::{Value, value_type::ValueType};

use crate::{
	framework::accumulator::MetricsRow,
	sampler::{counter_count, level_bytes, level_count, level_ratio},
};

pub(crate) fn multi_range_rows(store: &MultiStore) -> Vec<MetricsRow> {
	store.range_shard_metrics().iter().map(multi_range_row).collect()
}

fn multi_range_row(metrics: &MultiRangeShardMetrics) -> MetricsRow {
	MetricsRow {
		dimensions: vec![Value::Uint16(metrics.shard as u16)],
		measures: vec![
			level_bytes("used", metrics.used),
			level_bytes("limit", metrics.limit),
			level_count("partitions", metrics.partitions as u64),
			level_count("entries", metrics.entries as u64),
			level_count("complete_partitions", metrics.complete_partitions as u64),
			counter_count("hits", metrics.counters.hits),
			counter_count("misses", metrics.counters.misses),
			counter_count("exempt", metrics.counters.exempt),
			counter_count("materializes", metrics.counters.materializes),
			counter_count("materializes_refused", metrics.counters.materializes_refused),
			counter_count("materializes_raced", metrics.counters.materializes_raced),
			counter_count("evictions", metrics.counters.evictions),
			counter_count("point_hits", metrics.counters.point_hits),
			counter_count("point_misses", metrics.counters.point_misses),
			counter_count("served", metrics.serve.served),
			counter_count("rows", metrics.serve.rows),
			counter_count("head_advances", metrics.serve.head_advances),
		],
	}
}

pub(crate) fn multi_point_rows(store: &MultiStore) -> Vec<MetricsRow> {
	store.point_shard_metrics().iter().map(multi_point_row).collect()
}

fn multi_point_row(metrics: &MultiPointShardMetrics) -> MetricsRow {
	MetricsRow {
		dimensions: vec![Value::Uint16(metrics.shard as u16)],
		measures: vec![
			level_bytes("used", metrics.used),
			level_bytes("limit", metrics.limit),
			level_count("entries", metrics.entries as u64),
			counter_count("hits", metrics.reads.hits),
			counter_count("previous_hits", metrics.reads.previous_hits),
			counter_count("misses", metrics.reads.misses),
			counter_count("insertions", metrics.counters.insertions),
			counter_count("evictions", metrics.counters.evictions),
		],
	}
}

pub(crate) fn multi_commit_rows(store: &MultiStore) -> Vec<MetricsRow> {
	let metrics = store.commit_metrics();
	vec![MetricsRow {
		dimensions: Vec::new(),
		measures: vec![
			level_bytes("current_bytes", metrics.current_bytes),
			level_bytes("historical_bytes", metrics.historical_bytes),
			level_count("table_count", metrics.table_count.as_u64()),
			level_count("current_entries", metrics.current_entries.as_u64()),
		],
	}]
}

pub(crate) fn single_commit_rows(store: &SingleStore) -> Vec<MetricsRow> {
	let Some(metrics) = store.commit_metrics() else {
		return Vec::new();
	};
	vec![MetricsRow {
		dimensions: Vec::new(),
		measures: vec![
			level_count("resident_entries", metrics.resident_entries.as_u64()),
			level_bytes("resident_bytes", metrics.resident_bytes),
		],
	}]
}

pub(crate) fn operator_range_keyspace_rows(store: &OperatorStore) -> Vec<MetricsRow> {
	store.range_keyspace_metrics().iter().map(operator_range_keyspace_row).collect()
}

pub(crate) fn operator_range_keyspace_row(metrics: &RangeKeyspaceMetrics) -> MetricsRow {
	MetricsRow {
		dimensions: vec![Value::Utf8(metrics.bucket.name().to_string())],
		measures: vec![
			level_bytes("used", metrics.used),
			level_bytes("limit", metrics.limit),
			level_count("partitions", metrics.partitions as u64),
			level_count("intervals", metrics.intervals as u64),
			level_count("entries", metrics.entries as u64),
			counter_count("hits", metrics.counters.hits),
			counter_count("misses", metrics.counters.misses),
			counter_count("exempt", metrics.counters.exempt),
			counter_count("materializes", metrics.counters.materializes),
			counter_count("materializes_refused", metrics.counters.materializes_refused),
			counter_count("materializes_raced", metrics.counters.materializes_raced),
			counter_count("evictions", metrics.counters.evictions),
			counter_count("point_hits", metrics.counters.point_hits),
			counter_count("point_misses", metrics.counters.point_misses),
		],
	}
}

pub(crate) fn multi_persistent_rows(store: &MultiStore) -> Vec<MetricsRow> {
	let Some(metrics) = store.persistent_page_cache_metrics() else {
		return Vec::new();
	};
	let probe = store.persistent_probe_metrics().unwrap_or_default();
	let filter = store.persistent_filter_metrics().unwrap_or_default();
	vec![MetricsRow {
		dimensions: Vec::new(),
		measures: vec![
			level_bytes("used", metrics.used),
			level_count("connections_sampled", metrics.connections_sampled.as_u64()),
			level_count("connections_total", metrics.connections_total.as_u64()),
			counter_count("hits", metrics.hits.as_u64()),
			counter_count("misses", metrics.misses.as_u64()),
			counter_count("persistent_probes", probe.persistent_probes.as_u64()),
			counter_count("persistent_absent", probe.persistent_absent.as_u64()),
			level_ratio("filter_fill_ratio", filter.fill_ratio),
			level_count("filter_estimated_keys", filter.estimated_keys),
			level_count("filter_rejected", filter.rejected),
			level_count("filter_enabled", filter.enabled as u64),
			level_count("filter_rebuilds", filter.rebuilds),
		],
	}]
}

pub(crate) fn multi_object_rows(store: &MultiStore) -> Vec<MetricsRow> {
	store.object_sizes().iter().map(multi_object_row).collect()
}

fn multi_object_row(size: &MultiObjectSize) -> MetricsRow {
	let object = match size.object {
		Some(storage) => Value::Uint64(storage.as_u64()),
		None => Value::none_of(ValueType::Uint64),
	};
	let mut measures = vec![level_bytes("memory_bytes", size.memory_bytes)];
	if let Some(rows) = size.estimated_rows {
		measures.push(level_count("estimated_rows", rows.as_u64()));
	}
	if let Some(bytes) = size.estimated_disk_bytes {
		measures.push(level_bytes("estimated_disk_bytes", bytes));
	}
	MetricsRow {
		dimensions: vec![object],
		measures,
	}
}

pub(crate) fn single_persistent_rows(store: &SingleStore) -> Vec<MetricsRow> {
	let Some(metrics) = store.persistent_page_cache_metrics() else {
		return Vec::new();
	};
	let probe = store.persistent_probe_metrics().unwrap_or_default();
	vec![MetricsRow {
		dimensions: Vec::new(),
		measures: vec![
			level_bytes("used", metrics.used),
			level_count("connections_sampled", metrics.connections_sampled.as_u64()),
			level_count("connections_total", metrics.connections_total.as_u64()),
			counter_count("hits", metrics.hits.as_u64()),
			counter_count("misses", metrics.misses.as_u64()),
			counter_count("persistent_probes", probe.persistent_probes.as_u64()),
			counter_count("persistent_absent", probe.persistent_absent.as_u64()),
		],
	}]
}

pub(crate) fn operator_persistent_rows(store: &OperatorStore) -> Vec<MetricsRow> {
	let Some(metrics) = store.persistent_page_cache_metrics() else {
		return Vec::new();
	};
	vec![MetricsRow {
		dimensions: Vec::new(),
		measures: vec![
			level_bytes("used", metrics.used),
			level_count("connections_sampled", metrics.connections_sampled.as_u64()),
			level_count("connections_total", metrics.connections_total.as_u64()),
			counter_count("hits", metrics.hits.as_u64()),
			counter_count("misses", metrics.misses.as_u64()),
		],
	}]
}
