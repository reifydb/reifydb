// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::id::object::ViewId,
	key::operator::state::KeyspaceId,
	marker::{LATENCY_DIGEST_ACCURACY_PPM, ViewLatency},
};
use reifydb_store::tier::range::RangeMetrics;
use reifydb_store_operator::range::tiers::RangeKeyspaceMetrics;
use reifydb_value::value::{digest::Digest, value_type::ValueType};

use super::*;
use crate::sampler::{engine_rows::latency_measures, store_rows::operator_range_keyspace_row};

fn range_sample() -> RangeKeyspaceMetrics {
	RangeKeyspaceMetrics {
		bucket: KeyspaceId::SOURCE_WATERMARK,
		used: ByteSize::from_bytes(20_733),
		limit: ByteSize::from_bytes(131_072),
		partitions: 115,
		intervals: 203,
		entries: 419,
		counters: RangeMetrics {
			hits: 1_207,
			misses: 89,
			exempt: 17,
			materializes: 41,
			materializes_refused: 5,
			materializes_raced: 2,
			evictions: 63,
			point_hits: 704,
			point_absences: 118,
			point_misses: 22,
		},
	}
}

#[test]
fn range_keyspace_row_names_the_keyspace_rather_than_numbering_it() {
	let row = operator_range_keyspace_row(&range_sample());
	assert_eq!(
		row.dimensions,
		vec![Value::Utf8("SOURCE_WATERMARK".to_string())],
		"the dimension must be the keyspace name; a raw u8 breaks the moment a constant is renumbered"
	);
}

#[test]
fn the_real_custom_keyspace_keeps_its_plain_name() {
	let mut metrics = range_sample();
	metrics.bucket = KeyspaceId::CUSTOM_UNMANAGED;
	let row = operator_range_keyspace_row(&metrics);
	assert_eq!(row.dimensions, vec![Value::Utf8("CUSTOM_UNMANAGED".to_string())]);
}

#[test]
fn range_keyspace_row_carries_every_declared_measure_exactly_once() {
	let row = operator_range_keyspace_row(&range_sample());
	let declared: Vec<&str> =
		MetricsDomain::StoreOperatorRangeKeyspace.spec().measures.iter().map(|m| m.name).collect();
	let built: Vec<&str> = row.measures.iter().map(|m| m.metric).collect();
	assert_eq!(built, declared, "a declared measure the row omits publishes as none forever");
}

#[test]
fn range_keyspace_row_maps_each_field_to_its_own_measure() {
	let row = operator_range_keyspace_row(&range_sample());
	let find =
		|name: &str| row.measures.iter().find(|m| m.metric == name).unwrap_or_else(|| panic!("missing {name}"));

	assert_eq!(find("used").reading, Reading::Bytes(ByteSize::from_bytes(20_733)));
	assert_eq!(find("partitions").reading, Reading::Count(Count::new(115)));
	assert_eq!(find("entries").reading, Reading::Count(Count::new(419)));
	assert_eq!(find("hits").reading, Reading::Count(Count::new(1_207)));
	assert_eq!(find("misses").reading, Reading::Count(Count::new(89)));
	assert_eq!(find("materializes").reading, Reading::Count(Count::new(41)));
	assert_eq!(find("materializes_refused").reading, Reading::Count(Count::new(5)));
	assert_eq!(find("materializes_raced").reading, Reading::Count(Count::new(2)));
	assert_eq!(find("evictions").reading, Reading::Count(Count::new(63)));
	assert_eq!(find("point_hits").reading, Reading::Count(Count::new(704)));
	assert_eq!(find("point_misses").reading, Reading::Count(Count::new(22)));
}

#[test]
fn range_keyspace_row_kinds_match_the_declared_spec() {
	let row = operator_range_keyspace_row(&range_sample());
	let spec = MetricsDomain::StoreOperatorRangeKeyspace.spec();
	for measure in &row.measures {
		let declared = spec.measures.iter().find(|m| m.name == measure.metric).expect("declared");
		assert_eq!(
			measure.kind, declared.kind,
			"{} must be pushed with the kind the spec declares, otherwise a level accumulates as a counter",
			measure.metric
		);
	}
}

#[test]
fn keyspace_rows_report_nothing_for_a_store_without_a_cache_tier() {
	let store = OperatorStore::testing_memory();
	assert!(
		operator_range_keyspace_rows(&store).is_empty(),
		"an absent range tier must publish no rows, never one row of zeros claiming a perfect cache"
	);
}

#[test]
fn smaps_is_read_on_the_first_tick_then_only_once_its_interval_has_passed() {
	let start = DateTime::from_nanos(1_000_000_000_000);
	let at = |seconds: i64| DateTime::from_nanos(start.to_nanos() + seconds * 1_000_000_000);
	let interval = SMAPS_INTERVAL.to_std().as_secs() as i64;

	assert!(smaps_due(None, start));
	assert!(!smaps_due(Some(start), at(10)));
	assert!(!smaps_due(Some(start), at(interval - 1)));
	assert!(smaps_due(Some(start), at(interval)));
	assert!(smaps_due(Some(start), at(interval + 10)));
}

#[test]
fn a_digest_percentile_never_reads_above_the_exact_p100() {
	let samples_ms = [3.1, 5.4, 9.8, 12.6, 13.0, 18.2, 27.5, 41.0, 54.133166];
	let mut digest = Digest::new(ValueType::Duration, LATENCY_DIGEST_ACCURACY_PPM).unwrap();
	for ms in samples_ms {
		digest.add_value(&Value::Duration(Duration::from_nanoseconds((ms * 1e6) as i64).unwrap())).unwrap();
	}
	let p100 = Duration::from_nanoseconds(54_133_166).unwrap();
	let Value::Duration(raw_p90) = digest.percentile_value(0.9).unwrap() else {
		panic!("a duration digest must read back a duration");
	};
	assert!(raw_p90 > p100, "the case needs a digest p90 above the exact max, got {raw_p90:?} vs {p100:?}");

	let measures = latency_measures(ViewLatency {
		view: ViewId(1),
		n: samples_ms.len() as u64,
		p100,
		end_to_end: digest.clone(),
		hop_p100: p100,
		hop: digest,
	})
	.unwrap();
	let read = |metric: &str| match measures.iter().find(|m| m.metric == metric).map(|m| &m.reading) {
		Some(Reading::Duration(d)) => *d,
		other => panic!("{metric} must be a duration measure, got {other:?}"),
	};
	for [p50, p90, top] in [["p50", "p90", "p100"], ["hop_p50", "hop_p90", "hop_p100"]] {
		assert!(read(p50) <= read(p90), "{p50} must not exceed {p90}");
		assert!(read(p90) <= read(top), "{p90} must not exceed the exact {top}");
		assert_eq!(
			read(p90),
			p100,
			"{p90} on the largest sample must read the exact max, not its bucket middle"
		);
	}
}
