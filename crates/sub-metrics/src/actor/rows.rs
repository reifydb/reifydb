// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{metrics::storage::metrics::MetricsReader, vtable::system::metrics::MetricsObject};
use reifydb_core::{
	interface::{catalog::metrics::storage::MultiStorageMetrics, store::Tier},
	key::operator::state::KeyspaceId,
	metrics::sample::{MetricKind, Reading},
};
use reifydb_engine::engine::StandardEngine;
use reifydb_store_single::SingleStore;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	byte_size::ByteSize,
	count::Count,
	error::ValueError,
	value::{Value, value_type::ValueType},
};

use crate::framework::accumulator::{Measure, MetricsRow};

fn tier_name(tier: Tier) -> &'static str {
	match tier {
		Tier::Buffer => "buffer",
		Tier::Persistent => "persistent",
	}
}

fn level_bytes(metric: &'static str, bytes: u64) -> Measure {
	Measure {
		metric,
		reading: Reading::Bytes(ByteSize::from_bytes(bytes)),
		kind: MetricKind::Level,
	}
}

fn level_count(metric: &'static str, count: u64) -> Measure {
	Measure {
		metric,
		reading: Reading::Count(Count::new(count)),
		kind: MetricKind::Level,
	}
}

pub(crate) fn flow_state_rows(
	engine: &StandardEngine,
	txn: &mut Transaction<'_>,
) -> Result<Vec<MetricsRow>, ValueError> {
	let names = engine.apply_operator_names(txn)?;
	let library = engine.operator_store();
	Ok(engine
		.operator_state()
		.census()?
		.into_iter()
		.map(|entry| {
			let name = names.get(&entry.operator).cloned();
			let unmanaged_because = name
				.as_deref()
				.and_then(|name| library.get(name))
				.and_then(|info| info.unmanaged_because);
			MetricsRow {
				dimensions: vec![
					Value::Uint64(entry.operator.0),
					utf8_or_none(name),
					utf8_or_none(unmanaged_because),
					Value::Utf8(entry.keyspace.name().to_string()),
					Value::Utf8(phase_name(entry.keyspace).to_string()),
				],
				measures: vec![
					level_count("keys", entry.keys),
					level_bytes("key_bytes", entry.key_bytes.as_bytes()),
					level_bytes("value_bytes", entry.value_bytes.as_bytes()),
					level_bytes("total_bytes", (entry.key_bytes + entry.value_bytes).as_bytes()),
				],
			}
		})
		.collect())
}

fn utf8_or_none(value: Option<String>) -> Value {
	match value {
		Some(value) => Value::Utf8(value),
		None => Value::none_of(ValueType::Utf8),
	}
}

fn phase_name(keyspace: KeyspaceId) -> &'static str {
	if keyspace.is_data() {
		"data"
	} else {
		"identity"
	}
}

pub(crate) fn storage_rows(
	reader: &MetricsReader<SingleStore>,
	txn: &mut Transaction<'_>,
) -> Result<Vec<MetricsRow>, ValueError> {
	let mut rows = Vec::new();
	for tier in [Tier::Buffer, Tier::Persistent] {
		for (metric_id, combined) in reader.scan_tier(tier)? {
			let Some(resolved) = MetricsObject::resolve(txn, metric_id)? else {
				continue;
			};
			rows.push(storage_row(
				resolved.object.name(),
				resolved.id,
				resolved.namespace_id,
				tier,
				&combined.storage,
			));
		}
	}
	Ok(rows)
}

fn storage_row(
	object_kind: &'static str,
	id: u64,
	namespace_id: u64,
	tier: Tier,
	storage: &MultiStorageMetrics,
) -> MetricsRow {
	MetricsRow {
		dimensions: vec![
			Value::Utf8(object_kind.to_string()),
			Value::Uint64(id),
			Value::Uint64(namespace_id),
			Value::Utf8(tier_name(tier).to_string()),
		],
		measures: vec![
			level_bytes("estimated_live_key_bytes", storage.estimated_current_key_bytes),
			level_bytes("estimated_live_value_bytes", storage.estimated_current_value_bytes),
			level_bytes("estimated_live_bytes", storage.estimated_current_bytes()),
			level_count("estimated_live_count", storage.estimated_current_count),
			level_bytes("estimated_superseded_key_bytes", storage.estimated_historical_key_bytes),
			level_bytes("estimated_superseded_value_bytes", storage.estimated_historical_value_bytes),
			level_bytes("estimated_superseded_bytes", storage.estimated_historical_bytes()),
			level_count("estimated_superseded_count", storage.estimated_historical_count),
			level_bytes("estimated_total_bytes", storage.estimated_total_bytes()),
		],
	}
}
