// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cmp::Reverse;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_profiler::record::AggregateRecord;
use reifydb_value::{
	error::ValueError,
	value::{Value, datetime::DateTime, duration::Duration, value_type::ValueType},
};

use crate::framework::{
	spec::{MetricsDomain, Surface},
	surface_layout,
};

pub fn spans_columns(records: &mut [AggregateRecord], now: DateTime) -> Result<(RowLayout, Vec<Row>), ValueError> {
	records.sort_by(|a, b| {
		(Reverse(a.total_us), a.category.name(), &a.span_name, &a.dimensions).cmp(&(
			Reverse(b.total_us),
			b.category.name(),
			&b.span_name,
			&b.dimensions,
		))
	});
	let layout = surface_layout(&MetricsDomain::ProfilerSpans.spec().columns(Surface::Current))?;
	let rows = records
		.iter()
		.map(|record| {
			let percentiles = record.percentiles();
			let extras = record.extras();
			let values = vec![
				Value::DateTime(now),
				Value::utf8(record.category.name()),
				Value::utf8(record.span_name.as_str()),
				record.dimensions
					.first()
					.map_or(Value::none_of(ValueType::Utf8), |value| Value::utf8(value.as_str())),
				record.dimensions
					.get(1)
					.map_or(Value::none_of(ValueType::Utf8), |value| Value::utf8(value.as_str())),
				Value::uint64(record.calls),
				Value::Duration(record.total()),
				Value::Duration(percentiles.p50),
				Value::Duration(percentiles.p75),
				Value::Duration(percentiles.p90),
				Value::Duration(percentiles.p95),
				Value::Duration(percentiles.p98),
				Value::Duration(percentiles.p100),
				Value::uint64(extras[0]),
				Value::uint64(extras[1]),
				Value::Duration(Duration::from_micros_infallible(extras[2])),
			];
			Row::new(Default::default(), values.into_iter().collect())
		})
		.collect();
	Ok((layout, rows))
}
