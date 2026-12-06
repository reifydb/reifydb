// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_core::{
	metrics::sample::MetricKind,
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{Value, datetime::DateTime, value_type::ValueType},
};

use crate::framework::{
	accumulator::{DomainState, MeasureState, column_error, delta_reading, wide_value},
	spec::{DomainShape, Surface},
};

pub(crate) fn build_surface(state: &DomainState, now: DateTime, surface: Surface) -> Result<RecordBatch, ValueError> {
	match state.spec.shape {
		DomainShape::Long => build_long(state, now, surface),
		DomainShape::Wide => build_wide(state, now, surface),
	}
}

fn build_long(state: &DomainState, now: DateTime, surface: Surface) -> Result<RecordBatch, ValueError> {
	let mut ts = ColumnBuilder::with_capacity(ValueType::DateTime, 0);
	let mut scope = ColumnBuilder::with_capacity(ValueType::Utf8, 0);
	let mut metric = ColumnBuilder::with_capacity(ValueType::Utf8, 0);
	let mut value = ColumnBuilder::with_capacity(ValueType::Float64, 0);
	let mut unit = ColumnBuilder::with_capacity(ValueType::Utf8, 0);
	let mut kind = ColumnBuilder::with_capacity(ValueType::Utf8, 0);

	for (dimensions, row) in &state.rows {
		let Some(Value::Utf8(row_scope)) = dimensions.first() else {
			continue;
		};
		for (name, measure) in &row.measures {
			let published = match (measure, surface) {
				(
					MeasureState::Level {
						latest,
					},
					Surface::Current,
				) => Some((latest.clone(), MetricKind::Level)),
				(
					MeasureState::Counter {
						total,
						baseline,
					},
					Surface::Current,
				) => Some((delta_reading(total, *baseline)?, MetricKind::Delta)),
				(
					MeasureState::Counter {
						total,
						..
					},
					Surface::Total,
				) => Some((total.clone(), MetricKind::Counter)),
				(
					MeasureState::Cumulative {
						latest,
					},
					Surface::Current,
				) => Some((latest.clone(), MetricKind::Cumulative)),
				(
					MeasureState::Cumulative {
						..
					},
					Surface::Total,
				) => None,
				(
					MeasureState::Distribution {
						current,
						..
					},
					Surface::Current,
				) => current.clone().map(|reading| (reading, MetricKind::Distribution)),
				(
					MeasureState::Distribution {
						total,
						..
					},
					Surface::Total,
				) => total.clone().map(|reading| (reading, MetricKind::Distribution)),
				(
					MeasureState::Level {
						..
					},
					Surface::Total,
				) => None,
			};
			if let Some((reading, published_kind)) = published {
				reifydb_assertions! {
					assert!(
						!(surface == Surface::Current
							&& published_kind == MetricKind::Counter),
						"a long-format ::current publish must never contain a Counter row (scope {}, metric {})",
						row_scope,
						name
					);
				}
				ts.push(now);
				scope.push(row_scope.as_str());
				metric.push(*name);
				value.push(reading.as_f64());
				unit.push(reading.unit());
				kind.push(published_kind.name());
			}
		}
	}

	batch(vec![
		ts.finish("ts"),
		scope.finish("scope"),
		metric.finish("metric"),
		value.finish("value"),
		unit.finish("unit"),
		kind.finish("kind"),
	])
}

fn build_wide(state: &DomainState, now: DateTime, surface: Surface) -> Result<RecordBatch, ValueError> {
	let spec = &state.spec;
	let measures = spec.surface_measures(surface);
	let capacity = state.rows.len();

	let mut ts = ColumnBuilder::with_capacity(ValueType::DateTime, capacity);
	let mut dimension_buffers: Vec<ColumnBuilder> = spec
		.dimensions
		.iter()
		.map(|dimension| ColumnBuilder::with_capacity(dimension.buffer_type(), capacity))
		.collect();
	let mut measure_buffers: Vec<ColumnBuilder> =
		measures.iter().map(|measure| ColumnBuilder::with_capacity(measure.buffer_type(), capacity)).collect();

	for (dimensions, row) in &state.rows {
		ts.push(now);
		for ((dimension, buffer), value) in
			spec.dimensions.iter().zip(dimension_buffers.iter_mut()).zip(dimensions)
		{
			buffer.push_typed(value.clone(), &dimension.buffer_type()).map_err(|cause| {
				column_error(spec.domain, surface, "dimension", dimension.name, cause)
			})?;
		}
		for (buffer, measure) in measure_buffers.iter_mut().zip(&measures) {
			let value = wide_value(row.measures.get(measure.name), measure, surface)?;
			buffer.push_typed(value, &measure.buffer_type())
				.map_err(|cause| column_error(spec.domain, surface, "measure", measure.name, cause))?;
		}
	}

	let mut out = vec![ts.finish("ts")];
	for (dimension, buffer) in spec.dimensions.iter().zip(dimension_buffers) {
		out.push(buffer.finish(dimension.name));
	}
	for (measure, buffer) in measures.iter().zip(measure_buffers) {
		out.push(buffer.finish(measure.name));
	}
	batch(out)
}
