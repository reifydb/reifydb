// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::series::{Series, SeriesKey, SeriesPartitionMetadata, TimestampPrecision};
use reifydb_value::value::{datetime::DateTime, duration::Duration};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bucket {
	pub start: u64,
	pub end: u64,
	pub width: u64,
}

pub fn bucket_for(key: u64, width: u64) -> Bucket {
	assert!(width > 0, "bucket_for: width must be > 0");
	let start = (key / width) * width;
	Bucket {
		start,
		end: start + width,
		width,
	}
}

pub fn is_closed(
	bucket: &Bucket,
	series: &Series,
	metadata: &SeriesPartitionMetadata,
	now: DateTime,
	seal_delay: Duration,
) -> bool {
	match &series.key {
		SeriesKey::DateTime {
			precision,
			..
		} => {
			let bucket_end_wall = to_datetime(bucket.end, *precision);
			now.saturating_duration_since(bucket_end_wall).to_std() > seal_delay.to_std()
		}
		SeriesKey::Integer {
			..
		} => {
			metadata.newest_key >= bucket.end
				|| now.saturating_duration_since(metadata.last_write_at).to_std() > seal_delay.to_std()
		}
	}
}

fn to_datetime(key: u64, precision: TimestampPrecision) -> DateTime {
	let nanos: u128 = match precision {
		TimestampPrecision::Second => (key as u128) * 1_000_000_000,
		TimestampPrecision::Millisecond => (key as u128) * 1_000_000,
		TimestampPrecision::Microsecond => (key as u128) * 1_000,
		TimestampPrecision::Nanosecond => key as u128,
	};
	DateTime::from_nanos(i64::try_from(nanos).expect("series key past the datetime range"))
}

#[cfg(test)]
mod tests;
