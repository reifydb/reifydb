// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Display;

use reifydb_codec::row::{bytes::RowBuilder, shape::RowShape};
use reifydb_model::{
	common::{TimeDomain, TimeSource},
	internal_err,
};
use reifydb_value::error::ValueError;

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

pub(crate) fn read_time_source(
	shape: &RowShape,
	row: &[u8],
	domain_index: usize,
	ts_index: usize,
	object: impl Display,
) -> Result<TimeSource, ValueError> {
	let Some(byte) = shape.try_get::<u8>(row, domain_index) else {
		return internal_err!("catalog time source of {} does not decode: no domain byte", object);
	};
	match TimeDomain::from_u8(byte) {
		Some(TimeDomain::Processing) => Ok(TimeSource::Processing),
		Some(TimeDomain::Event) => match shape.try_get_utf8(row, ts_index) {
			Some(ts) if !ts.is_empty() => Ok(TimeSource::Event {
				ts: ts.to_string(),
			}),
			_ => internal_err!(
				"catalog time source of {} does not decode: event time without a ts column",
				object
			),
		},
		None => {
			internal_err!("catalog time source of {} does not decode: unknown domain byte {}", object, byte)
		}
	}
}

#[cfg(test)]
mod tests;
