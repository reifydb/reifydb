// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, sync::Arc};

use reifydb_core::marker::{LatencyReader, MarkerSweep, ViewLatency};
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{id::object::ViewId, storage::StorageId},
	internal_error,
	lifecycle::{
		event_time::EventTimeReader,
		floor::{ConsumerPositions, row_expiry_floor},
		metrics::LifecycleMetrics,
	},
	metrics::sample::{MetricKind, Reading},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		Value, datetime::DateTime, digest::Digest, duration::Duration, identity::IdentityId,
		value_type::ValueType,
	},
};

use crate::{
	domains::epoch::EpochGauge,
	framework::accumulator::{Measure, MetricsRow},
	sampler::{counter_count, level_count, level_duration},
};

pub(crate) fn epoch_rows(engine: &StandardEngine, gauge: &EpochGauge) -> Vec<MetricsRow> {
	let epoch = engine.version_epoch();
	let stats = epoch.stats();
	let guaranteed = epoch.sampling().guaranteed_coverage();
	let (durable_samples, pruned) = gauge.read();
	vec![MetricsRow {
		dimensions: Vec::new(),
		measures: vec![
			level_count("samples", stats.samples as u64),
			level_count("durable_samples", durable_samples),
			Measure {
				metric: "coverage",
				reading: Reading::Duration(stats.coverage.to_duration()),
				kind: MetricKind::Level,
			},
			Measure {
				metric: "guaranteed_coverage",
				reading: Reading::Duration(guaranteed.to_duration()),
				kind: MetricKind::Level,
			},
			counter_count("pruned", pruned),
			counter_count("unresolved_lookups", stats.unresolved_lookups),
		],
	}]
}

pub(crate) fn lifecycle_rows(metrics: &LifecycleMetrics) -> Vec<MetricsRow> {
	metrics.report()
		.into_iter()
		.map(|(class, snapshot)| {
			let binding = match snapshot.binding {
				Some(term) => Value::Utf8(term.to_string()),
				None => Value::none_of(ValueType::Utf8),
			};
			let measures = vec![
				Measure {
					metric: "floor_version",
					reading: Reading::Version(snapshot.floor_version),
					kind: MetricKind::Level,
				},
				level_count("backlog_hint", snapshot.backlog_hint),
				counter_count("work_done", snapshot.work_done),
				counter_count("slices", snapshot.slices),
				counter_count("stuck_slices", snapshot.stuck_slices),
				counter_count("budget_exhausted_slices", snapshot.budget_exhausted_slices),
				counter_count("gated_slices", snapshot.gated_slices),
				counter_count("abandoned_partition_cleanups", snapshot.abandoned_partition_cleanups),
			];
			MetricsRow {
				dimensions: vec![Value::Utf8(class.name().to_string()), binding],
				measures,
			}
		})
		.collect()
}

pub(crate) fn sweep_markers(engine: &StandardEngine) {
	let ioc = engine.ioc();
	if let Some(markers) = ioc.try_resolve::<Arc<dyn MarkerSweep>>() {
		let version_floor =
			ioc.try_resolve::<Arc<dyn ConsumerPositions>>().and_then(|positions| positions.position_min());
		markers.sweep(version_floor);
	}
}

pub(crate) fn latency_rows(engine: &StandardEngine) -> Result<Vec<MetricsRow>, ValueError> {
	let Some(reader) = engine.ioc().try_resolve::<Arc<dyn LatencyReader>>() else {
		return Ok(Vec::new());
	};
	let mut taken: BTreeMap<ViewId, ViewLatency> =
		reader.take().into_iter().map(|latency| (latency.view, latency)).collect();
	let catalog = engine.catalog();
	let mut query = engine.begin_query(IdentityId::system())?;
	let mut txn = Transaction::Query(&mut query);
	let mut rows = Vec::new();
	for view in catalog.list_views_all(&mut txn)? {
		let Some(namespace) = catalog.find_namespace(&mut txn, view.namespace())? else {
			return Err(internal_error!("view {} has no namespace {:?}", view.name(), view.namespace()));
		};
		let measures = match taken.remove(&view.id()) {
			Some(latency) => latency_measures(latency)?,
			None => vec![level_count("samples", 0)],
		};
		rows.push(MetricsRow {
			dimensions: vec![
				Value::Uint64(view.id().0),
				Value::Utf8(format!("{}::{}", namespace.name(), view.name())),
			],
			measures,
		});
	}
	Ok(rows)
}

pub(crate) fn event_time_rows(engine: &StandardEngine) -> Result<Vec<MetricsRow>, ValueError> {
	let Some(reader) = engine.ioc().try_resolve::<Arc<dyn EventTimeReader>>() else {
		return Ok(Vec::new());
	};
	let catalog = engine.catalog();
	let now = engine.clock().now();
	let mut query = engine.begin_query(IdentityId::system())?;
	let mut txn = Transaction::Query(&mut query);
	let mut rows = Vec::new();
	for (storage, settings) in catalog.list_row_settings() {
		let Some(ttl) = settings.ttl else {
			continue;
		};
		let (object_id, kind, namespace, name, time) = match storage {
			StorageId::Table(id) => match catalog.find_table(&mut txn, id)? {
				Some(table) => (id.number(), "table", table.namespace, table.name, table.time),
				None => continue,
			},
			StorageId::Series(id) => match catalog.find_series(&mut txn, id)? {
				Some(series) => (id.number(), "series", series.namespace, series.name, series.time),
				None => continue,
			},
			StorageId::RingBuffer(id) => match catalog.find_ringbuffer(&mut txn, id)? {
				Some(ringbuffer) => (
					id.number(),
					"ringbuffer",
					ringbuffer.namespace,
					ringbuffer.name,
					ringbuffer.time,
				),
				None => continue,
			},
			StorageId::View(_) | StorageId::Queue(_) => continue,
		};
		let TimeSource::Event {
			..
		} = time
		else {
			continue;
		};
		let Some(owner) = catalog.find_namespace(&mut txn, namespace)? else {
			return Err(internal_error!("{kind} {name} has no namespace {namespace:?}"));
		};
		let mut measures = vec![level_duration("ttl", ttl.duration)];
		if let Some(watermark) = reader.watermark(storage.into()) {
			measures.push(level_datetime("watermark", watermark));
			if let Some(floor) = row_expiry_floor(watermark, ttl.duration) {
				measures.push(level_datetime("floor", floor));
			}
			measures.push(level_duration("lag", now - watermark));
		}
		rows.push(MetricsRow {
			dimensions: vec![
				Value::Uint64(object_id),
				Value::Utf8(format!("{}::{}", owner.name(), name)),
				Value::Utf8(kind.to_string()),
			],
			measures,
		});
	}
	Ok(rows)
}

fn level_datetime(metric: &'static str, time: DateTime) -> Measure {
	Measure {
		metric,
		reading: Reading::DateTime(time),
		kind: MetricKind::Level,
	}
}

pub(crate) fn latency_measures(latency: ViewLatency) -> Result<Vec<Measure>, ValueError> {
	let mut measures = vec![level_count("samples", latency.n)];
	digest_measures(&mut measures, ["p50", "p90"], "p100", "digest", latency.p100, latency.end_to_end)?;
	digest_measures(
		&mut measures,
		["hop_p50", "hop_p90"],
		"hop_p100",
		"hop_digest",
		latency.hop_p100,
		latency.hop,
	)?;
	Ok(measures)
}

fn digest_measures(
	measures: &mut Vec<Measure>,
	percentiles: [&'static str; 2],
	p100_metric: &'static str,
	digest_metric: &'static str,
	p100: Duration,
	digest: Digest,
) -> Result<(), ValueError> {
	if digest.count() > 0 {
		for (metric, p) in percentiles.into_iter().zip([0.5, 0.9]) {
			let Value::Duration(value) = digest.percentile_value(p).map_err(|cause| {
				internal_error!("reading {} of a latency digest: {}", metric, cause)
			})?
			else {
				return Err(internal_error!(
					"a latency digest must hold durations, {} does not",
					metric
				));
			};
			measures.push(level_duration(metric, value.min(p100)));
		}
		measures.push(level_duration(p100_metric, p100));
	}
	measures.push(Measure {
		metric: digest_metric,
		reading: Reading::Digest(Arc::new(digest)),
		kind: MetricKind::Level,
	});
	Ok(())
}
