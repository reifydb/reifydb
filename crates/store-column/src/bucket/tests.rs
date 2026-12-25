// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::id::RowShapeId;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::id::{buffer::SeriesId, object::NamespaceId},
};

use super::*;

#[test]
fn bucket_for_aligns_to_width() {
	let b = bucket_for(137, 100);
	assert_eq!(b.start, 100);
	assert_eq!(b.end, 200);
	assert_eq!(b.width, 100);
	assert!(137 >= b.start && 137 < b.end);
	assert!(!(200 >= b.start && 200 < b.end));
}

fn series_with(key: SeriesKey) -> Series {
	Series {
		id: SeriesId::persistent(1),
		namespace: NamespaceId(1),
		name: "s".into(),
		columns: vec![],
		row_shape: RowShapeId(1),
		tag: None,
		key,
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Processing,
		encoding: None,
	}
}

#[test]
fn integer_bucket_closed_when_newest_key_advances() {
	let s = series_with(SeriesKey::Integer {
		column: "k".into(),
	});
	let b = Bucket {
		start: 0,
		end: 100,
		width: 100,
	};
	let mut meta = SeriesPartitionMetadata::new();
	meta.newest_key = 99;
	assert!(!is_closed(&b, &s, &meta, DateTime::from_nanos(0), Duration::zero()));
	meta.newest_key = 100;
	assert!(is_closed(&b, &s, &meta, DateTime::from_nanos(0), Duration::zero()));
}

#[test]
fn datetime_bucket_closes_after_seal_delay_elapses() {
	let s = series_with(SeriesKey::DateTime {
		column: "ts".into(),
		precision: TimestampPrecision::Millisecond,
	});
	let b = Bucket {
		start: 0,
		end: 1000,
		width: 1000,
	};
	let meta = SeriesPartitionMetadata::new();
	let bucket_end = DateTime::from_nanos(1_000_000_000);
	assert!(!is_closed(&b, &s, &meta, bucket_end, Duration::from_milliseconds(100).unwrap()));
	let past_seal_delay = DateTime::from_nanos(1_000_000_000 + 250_000_000);
	assert!(is_closed(&b, &s, &meta, past_seal_delay, Duration::from_milliseconds(100).unwrap()));
}

#[test]
fn integer_bucket_seals_after_seal_delay_with_no_write() {
	let s = series_with(SeriesKey::Integer {
		column: "k".into(),
	});
	let b = Bucket {
		start: 0,
		end: 100,
		width: 100,
	};
	let mut meta = SeriesPartitionMetadata::new();
	meta.newest_key = 50;
	meta.last_write_at = DateTime::from_nanos(1_000_000_000);
	let seal_delay = Duration::from_milliseconds(100).unwrap();
	let past_seal_delay = DateTime::from_nanos(1_000_000_000 + 250_000_000);
	assert!(is_closed(&b, &s, &meta, past_seal_delay, seal_delay));
}

#[test]
fn integer_bucket_stays_open_before_seal_delay_elapses() {
	let s = series_with(SeriesKey::Integer {
		column: "k".into(),
	});
	let b = Bucket {
		start: 0,
		end: 100,
		width: 100,
	};
	let mut meta = SeriesPartitionMetadata::new();
	meta.newest_key = 50;
	meta.last_write_at = DateTime::from_nanos(1_000_000_000);
	let seal_delay = Duration::from_milliseconds(100).unwrap();
	let within_seal_delay = DateTime::from_nanos(1_000_000_000 + 50_000_000);
	assert!(!is_closed(&b, &s, &meta, within_seal_delay, seal_delay));
}

#[test]
fn a_silent_integer_partition_seals_every_open_bucket() {
	let s = series_with(SeriesKey::Integer {
		column: "k".into(),
	});
	let mut meta = SeriesPartitionMetadata::new();
	meta.newest_key = 50;
	meta.last_write_at = DateTime::from_nanos(1_000_000_000);
	let seal_delay = Duration::from_milliseconds(100).unwrap();
	let past_seal_delay = DateTime::from_nanos(1_000_000_000 + 250_000_000);
	for start in [0u64, 100, 200] {
		let b = Bucket {
			start,
			end: start + 100,
			width: 100,
		};
		assert!(
			meta.newest_key < b.end,
			"precondition: bucket {start} must be open under the key rule, or this asserts nothing"
		);
		assert!(is_closed(&b, &s, &meta, past_seal_delay, seal_delay), "bucket {start} must seal");
	}
}

#[test]
fn the_datetime_arm_ignores_metadata_entirely() {
	let s = series_with(SeriesKey::DateTime {
		column: "ts".into(),
		precision: TimestampPrecision::Millisecond,
	});
	let b = Bucket {
		start: 0,
		end: 1000,
		width: 1000,
	};
	let mut meta = SeriesPartitionMetadata::new();
	meta.newest_key = u64::MAX;
	meta.last_write_at = DateTime::from_nanos(0);
	let seal_delay = Duration::from_milliseconds(100).unwrap();
	let bucket_end = DateTime::from_nanos(1_000_000_000);
	assert!(!is_closed(&b, &s, &meta, bucket_end, seal_delay));
}

#[test]
fn the_last_bucket_ends_at_the_biggest_key() {
	// An end that wraps puts the bucket below its own start, and every block above it then looks stale.
	let b = bucket_for(u64::MAX, 10);
	assert_eq!((b.start, b.end), (18_446_744_073_709_551_610, u64::MAX));
}

#[test]
fn a_datetime_bucket_that_ends_past_the_last_datetime_stays_open() {
	// Such an end has no datetime, so it must read as the far future and never as closed.
	let meta = SeriesPartitionMetadata::new();
	for precision in [
		TimestampPrecision::Second,
		TimestampPrecision::Millisecond,
		TimestampPrecision::Microsecond,
		TimestampPrecision::Nanosecond,
	] {
		let s = series_with(SeriesKey::DateTime {
			column: "ts".into(),
			precision,
		});
		let b = bucket_for(u64::MAX, 10);
		let year_2025 = DateTime::from_nanos(1_735_689_600_000_000_000);
		assert!(!is_closed(&b, &s, &meta, year_2025, Duration::zero()));
	}
}
