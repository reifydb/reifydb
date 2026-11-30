// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{bytes::RowBuilder, shape::RowShape};
use reifydb_core::common::{TimeDomain, TimeSource};

pub(crate) fn write_time_source(
	shape: &RowShape,
	row: &mut impl RowBuilder,
	domain_index: usize,
	ts_index: usize,
	time: &TimeSource,
) {
	shape.set::<u8>(row, domain_index, time.domain().to_u8());
	match time.ts() {
		Some(ts) => shape.set_utf8(row, ts_index, ts),
		None => shape.set_none(row, ts_index),
	}
}

pub(crate) fn read_time_source(shape: &RowShape, row: &[u8], domain_index: usize, ts_index: usize) -> TimeSource {
	match TimeDomain::from_u8(shape.try_get::<u8>(row, domain_index).unwrap_or(0)) {
		TimeDomain::None => TimeSource::None,
		TimeDomain::Processing => TimeSource::Processing,
		TimeDomain::Event => match shape.try_get_utf8(row, ts_index) {
			Some(ts) if !ts.is_empty() => TimeSource::Event {
				ts: ts.to_string(),
			},
			_ => TimeSource::None,
		},
	}
}

#[cfg(test)]
mod tests;
