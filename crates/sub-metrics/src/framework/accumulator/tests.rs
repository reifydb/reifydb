// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::metrics::sample::{MetricKind, Reading};
use reifydb_value::{
	byte_size::ByteSize,
	count::Count,
	value::{Value, datetime::DateTime, value_type::ValueType},
};

use super::{Measure, MetricsAccumulator, MetricsRow, PublishedSurface};
use crate::framework::spec::{MetricsDomain, Surface};

fn now(millis: i64) -> DateTime {
	DateTime::from_epoch_millis(millis).unwrap()
}

fn counter_row(scope: &str, metric: &'static str, value: u64) -> MetricsRow {
	MetricsRow {
		dimensions: vec![Value::Utf8(scope.to_string())],
		measures: vec![Measure {
			metric,
			reading: Reading::Count(Count::new(value)),
			kind: MetricKind::Counter,
		}],
	}
}

fn level_row(scope: &str, metric: &'static str, value: u64) -> MetricsRow {
	MetricsRow {
		dimensions: vec![Value::Utf8(scope.to_string())],
		measures: vec![Measure {
			metric,
			reading: Reading::Count(Count::new(value)),
			kind: MetricKind::Level,
		}],
	}
}

fn surface(published: &[PublishedSurface], domain: MetricsDomain, surface: Surface) -> &PublishedSurface {
	published.iter().find(|p| p.domain == domain && p.surface == surface).unwrap()
}

fn column_values(columns: &PublishedSurface, name: &str) -> Vec<Value> {
	let position = columns.layout.position(name).unwrap();
	columns.rows.iter().map(|row| columns.layout.values(row)[position].clone()).collect()
}

fn long_value(columns: &PublishedSurface, scope: &str, metric: &str) -> Option<(f64, String)> {
	let scopes = column_values(columns, "scope");
	let metrics = column_values(columns, "metric");
	let values = column_values(columns, "value");
	let kinds = column_values(columns, "kind");
	for i in 0..scopes.len() {
		if scopes[i] == Value::Utf8(scope.to_string()) && metrics[i] == Value::Utf8(metric.to_string()) {
			let Value::Float64(v) = values[i] else {
				panic!("value column must be float64")
			};
			let Value::Utf8(k) = kinds[i].clone() else {
				panic!("kind column must be utf8")
			};
			return Some((v.value(), k));
		}
	}
	None
}

fn operators_accumulator() -> MetricsAccumulator {
	MetricsAccumulator::new([MetricsDomain::RuntimeOperators.spec()])
}

#[test]
fn counter_first_window_is_the_full_value() {
	let mut acc = operators_accumulator();
	acc.push(MetricsDomain::RuntimeOperators, Surface::Current, vec![counter_row("n1", "evictions", 10)]);
	let published = acc.roll(now(1_000)).unwrap();

	let current = surface(&published, MetricsDomain::RuntimeOperators, Surface::Current);
	assert_eq!(long_value(current, "n1", "evictions"), Some((10.0, "delta".to_string())));
	let total = surface(&published, MetricsDomain::RuntimeOperators, Surface::Total);
	assert_eq!(long_value(total, "n1", "evictions"), Some((10.0, "counter".to_string())));
}

#[test]
fn counter_windows_are_deltas_not_since_boot() {
	let mut acc = operators_accumulator();
	acc.push(MetricsDomain::RuntimeOperators, Surface::Current, vec![counter_row("n1", "evictions", 10)]);
	acc.roll(now(1_000)).unwrap();
	acc.push(MetricsDomain::RuntimeOperators, Surface::Current, vec![counter_row("n1", "evictions", 30)]);
	let published = acc.roll(now(2_000)).unwrap();

	let current = surface(&published, MetricsDomain::RuntimeOperators, Surface::Current);
	assert_eq!(long_value(current, "n1", "evictions"), Some((20.0, "delta".to_string())));
	let total = surface(&published, MetricsDomain::RuntimeOperators, Surface::Total);
	assert_eq!(long_value(total, "n1", "evictions"), Some((30.0, "counter".to_string())));
}

#[test]
fn counter_regression_publishes_zero_and_resets_the_baseline() {
	let mut acc = operators_accumulator();
	acc.push(MetricsDomain::RuntimeOperators, Surface::Current, vec![counter_row("n1", "evictions", 30)]);
	acc.roll(now(1_000)).unwrap();
	acc.push(MetricsDomain::RuntimeOperators, Surface::Current, vec![counter_row("n1", "evictions", 5)]);
	let published = acc.roll(now(2_000)).unwrap();
	let current = surface(&published, MetricsDomain::RuntimeOperators, Surface::Current);
	assert_eq!(long_value(current, "n1", "evictions"), Some((0.0, "delta".to_string())));

	acc.push(MetricsDomain::RuntimeOperators, Surface::Current, vec![counter_row("n1", "evictions", 8)]);
	let published = acc.roll(now(3_000)).unwrap();
	let current = surface(&published, MetricsDomain::RuntimeOperators, Surface::Current);
	assert_eq!(long_value(current, "n1", "evictions"), Some((3.0, "delta".to_string())));
}

#[test]
fn level_passes_through_and_never_reaches_total() {
	let mut acc = operators_accumulator();
	acc.push(MetricsDomain::RuntimeOperators, Surface::Current, vec![level_row("n1", "state_bytes", 42)]);
	let published = acc.roll(now(1_000)).unwrap();

	let current = surface(&published, MetricsDomain::RuntimeOperators, Surface::Current);
	assert_eq!(long_value(current, "n1", "state_bytes"), Some((42.0, "level".to_string())));
	let total = surface(&published, MetricsDomain::RuntimeOperators, Surface::Total);
	assert_eq!(long_value(total, "n1", "state_bytes"), None);

	let published = acc.roll(now(2_000)).unwrap();
	let current = surface(&published, MetricsDomain::RuntimeOperators, Surface::Current);
	assert_eq!(long_value(current, "n1", "state_bytes"), Some((42.0, "level".to_string())));
}

#[test]
fn distribution_routes_by_surface_and_the_window_clears_on_roll() {
	let mut acc = MetricsAccumulator::new([MetricsDomain::Instruments.spec()]);
	let dist = |value: u64| MetricsRow {
		dimensions: vec![Value::Utf8("h".to_string())],
		measures: vec![Measure {
			metric: "p50",
			reading: Reading::Count(Count::new(value)),
			kind: MetricKind::Distribution,
		}],
	};
	acc.push(MetricsDomain::Instruments, Surface::Current, vec![dist(5)]);
	acc.push(MetricsDomain::Instruments, Surface::Total, vec![dist(7)]);
	let published = acc.roll(now(1_000)).unwrap();

	let current = surface(&published, MetricsDomain::Instruments, Surface::Current);
	assert_eq!(long_value(current, "h", "p50"), Some((5.0, "distribution".to_string())));
	let total = surface(&published, MetricsDomain::Instruments, Surface::Total);
	assert_eq!(long_value(total, "h", "p50"), Some((7.0, "distribution".to_string())));

	let published = acc.roll(now(2_000)).unwrap();
	let current = surface(&published, MetricsDomain::Instruments, Surface::Current);
	assert_eq!(long_value(current, "h", "p50"), None, "window distribution must clear on roll");
	let total = surface(&published, MetricsDomain::Instruments, Surface::Total);
	assert_eq!(long_value(total, "h", "p50"), Some((7.0, "distribution".to_string())));
}

#[test]
fn an_optional_dimension_publishes_one_type_whatever_order_its_rows_arrive_in() {
	fn lifecycle_row(class: &str, binding: Option<&str>) -> MetricsRow {
		MetricsRow {
			dimensions: vec![
				Value::Utf8(class.to_string()),
				match binding {
					Some(term) => Value::Utf8(term.to_string()),
					None => Value::none_of(ValueType::Utf8),
				},
			],
			measures: vec![Measure {
				metric: "backlog_hint",
				reading: Reading::Count(Count::new(1)),
				kind: MetricKind::Level,
			}],
		}
	}

	let declared = ValueType::Utf8;
	for rows in [
		vec![lifecycle_row("a", Some("x")), lifecycle_row("b", Some("y"))],
		vec![lifecycle_row("a", Some("x")), lifecycle_row("b", None)],
		vec![lifecycle_row("a", None), lifecycle_row("b", Some("x"))],
	] {
		let mut acc = MetricsAccumulator::new(MetricsDomain::ALL.map(MetricsDomain::spec));
		acc.push(MetricsDomain::Lifecycle, Surface::Current, rows);
		let published = acc.roll(now(1_000)).unwrap();
		let columns = surface(&published, MetricsDomain::Lifecycle, Surface::Current);
		let position = columns.layout.position("binding").unwrap();
		assert_eq!(
			(
				columns.layout.columns()[position].field_type.value_type.clone(),
				columns.layout.columns()[position].field_type.optional
			),
			(declared.clone(), true),
			"binding must publish Option(Utf8) regardless of which row lands first"
		);
		assert_eq!(column_values(columns, "binding").len(), 2);
	}
}

#[test]
fn wide_pivot_keeps_dimensions_aligned_with_measures() {
	let mut acc = MetricsAccumulator::new([MetricsDomain::StoreMultiRange.spec()]);
	let shard_row = |shard: u16, used: u64, materializes: u64| MetricsRow {
		dimensions: vec![Value::Uint16(shard)],
		measures: vec![
			Measure {
				metric: "used",
				reading: Reading::Bytes(ByteSize::from_bytes(used)),
				kind: MetricKind::Level,
			},
			Measure {
				metric: "materializes",
				reading: Reading::Count(Count::new(materializes)),
				kind: MetricKind::Counter,
			},
		],
	};
	acc.push(MetricsDomain::StoreMultiRange, Surface::Current, vec![shard_row(0, 100, 3), shard_row(1, 200, 9)]);
	let published = acc.roll(now(1_000)).unwrap();

	let current = surface(&published, MetricsDomain::StoreMultiRange, Surface::Current);
	assert_eq!(column_values(current, "shard"), vec![Value::Uint16(0), Value::Uint16(1)]);
	assert_eq!(column_values(current, "used"), vec![Value::Uint64(100), Value::Uint64(200)]);
	assert_eq!(column_values(current, "materializes"), vec![Value::Uint64(3), Value::Uint64(9)]);

	let total = surface(&published, MetricsDomain::StoreMultiRange, Surface::Total);
	assert_eq!(column_values(total, "materializes"), vec![Value::Uint64(3), Value::Uint64(9)]);
	assert!(total.layout.position("used").is_none(), "levels must not appear in a wide ::total surface");
}

#[test]
fn a_census_drops_rows_that_stop_being_reported() {
	let mut acc = MetricsAccumulator::new([MetricsDomain::Storage.spec()]);
	let storage_row = |id: u64, bytes: u64| MetricsRow {
		dimensions: vec![
			Value::Utf8("table".to_string()),
			Value::Uint64(id),
			Value::Uint64(1),
			Value::Utf8("buffer".to_string()),
		],
		measures: vec![Measure {
			metric: "estimated_live_bytes",
			reading: Reading::Bytes(ByteSize::from_bytes(bytes)),
			kind: MetricKind::Level,
		}],
	};

	acc.push(MetricsDomain::Storage, Surface::Current, vec![storage_row(1, 100), storage_row(2, 200)]);
	let published = acc.roll(now(1_000)).unwrap();
	let current = surface(&published, MetricsDomain::Storage, Surface::Current);
	assert_eq!(column_values(current, "object_id"), vec![Value::Uint64(1), Value::Uint64(2)]);
	assert_eq!(column_values(current, "estimated_live_bytes"), vec![Value::Uint64(100), Value::Uint64(200)]);

	acc.push(MetricsDomain::Storage, Surface::Current, vec![storage_row(2, 200)]);
	let published = acc.roll(now(2_000)).unwrap();
	let current = surface(&published, MetricsDomain::Storage, Surface::Current);
	assert_eq!(
		column_values(current, "object_id"),
		vec![Value::Uint64(2)],
		"a gauge row that stops being reported must not survive the next push"
	);
}

#[test]
fn a_surviving_census_row_keeps_measures_the_new_push_omits() {
	let mut acc = MetricsAccumulator::new([MetricsDomain::Storage.spec()]);
	let dimensions = vec![
		Value::Utf8("table".to_string()),
		Value::Uint64(1),
		Value::Uint64(1),
		Value::Utf8("buffer".to_string()),
	];
	let measure = |metric: &'static str, bytes: u64| Measure {
		metric,
		reading: Reading::Bytes(ByteSize::from_bytes(bytes)),
		kind: MetricKind::Level,
	};

	acc.push(
		MetricsDomain::Storage,
		Surface::Current,
		vec![MetricsRow {
			dimensions: dimensions.clone(),
			measures: vec![measure("estimated_live_bytes", 100), measure("estimated_total_bytes", 300)],
		}],
	);
	acc.roll(now(1_000)).unwrap();

	acc.push(
		MetricsDomain::Storage,
		Surface::Current,
		vec![MetricsRow {
			dimensions,
			measures: vec![measure("estimated_live_bytes", 150)],
		}],
	);
	let published = acc.roll(now(2_000)).unwrap();
	let current = surface(&published, MetricsDomain::Storage, Surface::Current);
	assert_eq!(column_values(current, "estimated_live_bytes"), vec![Value::Uint64(150)]);
	assert_eq!(
		column_values(current, "estimated_total_bytes"),
		vec![Value::Uint64(300)],
		"a wipe would republish this as zero; only per-row eviction keeps it"
	);
}

#[test]
fn an_update_domain_keeps_rows_that_stop_being_reported() {
	let mut acc = operators_accumulator();
	acc.push(
		MetricsDomain::RuntimeOperators,
		Surface::Current,
		vec![level_row("n1", "state_bytes", 42), level_row("n2", "state_bytes", 7)],
	);
	acc.roll(now(1_000)).unwrap();

	acc.push(MetricsDomain::RuntimeOperators, Surface::Current, vec![level_row("n1", "state_bytes", 42)]);
	let published = acc.roll(now(2_000)).unwrap();
	let current = surface(&published, MetricsDomain::RuntimeOperators, Surface::Current);
	assert_eq!(
		long_value(current, "n2", "state_bytes"),
		Some((7.0, "level".to_string())),
		"a folding domain must hold a level whose producer went quiet"
	);
}

#[test]
fn ts_is_the_roll_timestamp_on_every_row() {
	let mut acc = operators_accumulator();
	acc.push(
		MetricsDomain::RuntimeOperators,
		Surface::Current,
		vec![counter_row("n1", "evictions", 10), level_row("n2", "state_bytes", 5)],
	);
	let stamp = now(123_000);
	let published = acc.roll(stamp).unwrap();
	for p in &published {
		for value in column_values(p, "ts") {
			assert_eq!(value, Value::DateTime(stamp));
		}
	}
}
