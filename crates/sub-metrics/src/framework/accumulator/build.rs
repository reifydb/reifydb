// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{internal_error, metrics::sample::MetricKind};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{
		Value,
		constraint::TypeConstraint,
		datetime::DateTime,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::framework::{
	accumulator::{DomainState, MeasureState, column_error, delta_reading, wide_value},
	spec::{DomainShape, Surface},
	surface_layout,
};

pub(crate) fn build_surface(
	state: &DomainState,
	now: DateTime,
	surface: Surface,
) -> Result<(RowLayout, Vec<Row>), ValueError> {
	let layout = surface_layout(&state.spec.columns(surface))?;
	let rows = match state.spec.shape {
		DomainShape::Long => build_long(state, now, surface)?,
		DomainShape::Wide => build_wide(state, now, surface)?,
	};
	Ok((
		layout,
		rows.into_iter().map(|values| Row::new(Default::default(), values.into_iter().collect())).collect(),
	))
}

fn build_long(state: &DomainState, now: DateTime, surface: Surface) -> Result<Vec<Vec<Value>>, ValueError> {
	let mut rows = Vec::new();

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
				rows.push(vec![
					Value::DateTime(now),
					Value::utf8(row_scope.as_str()),
					Value::utf8(*name),
					Value::float64(reading.as_f64()),
					Value::utf8(reading.unit()),
					Value::utf8(published_kind.name()),
				]);
			}
		}
	}

	Ok(rows)
}

fn build_wide(state: &DomainState, now: DateTime, surface: Surface) -> Result<Vec<Vec<Value>>, ValueError> {
	let spec = &state.spec;
	let measures = spec.surface_measures(surface);

	let mut rows = Vec::with_capacity(state.rows.len());
	for (dimensions, row) in &state.rows {
		let mut values = Vec::with_capacity(1 + spec.dimensions.len() + measures.len());
		values.push(Value::DateTime(now));
		for (dimension, value) in spec.dimensions.iter().zip(dimensions) {
			values.push(typed_value(value.clone(), &dimension.buffer_type()).map_err(|cause| {
				column_error(spec.domain, surface, "dimension", dimension.name, cause)
			})?);
		}
		for measure in &measures {
			let value = wide_value(row.measures.get(measure.name), measure, surface)?;
			values.push(typed_value(value, &measure.buffer_type())
				.map_err(|cause| column_error(spec.domain, surface, "measure", measure.name, cause))?);
		}
		rows.push(values);
	}
	Ok(rows)
}

fn typed_value(value: Value, declared: &TypeSpec) -> Result<Value, ValueError> {
	let inner_type = &declared.value_type;
	match (declared.optional, value) {
		(
			true,
			Value::None {
				inner: none_type,
			},
		) => {
			if none_type != *inner_type {
				return Err(internal_error!(
					"column declares Option({:?}) but received a none of type {:?}",
					inner_type,
					none_type
				));
			}
			Ok(Value::None {
				inner: none_type,
			})
		}
		(
			false,
			Value::None {
				inner: none_type,
			},
		) => Err(internal_error!(
			"column declares {:?} but received a none of type {:?}; a required column can hold neither a none nor another type",
			inner_type,
			none_type
		)),
		(true, value) => {
			let value = coerced(value, inner_type)?;
			let value_type = value.get_type();
			if !same_family(&value, inner_type) && value_type != *inner_type {
				return Err(internal_error!(
					"column declares Option({:?}) but received a value of type {:?}",
					inner_type,
					value_type
				));
			}
			Ok(value)
		}
		(false, value) => {
			let value = coerced(value, inner_type)?;
			let value_type = value.get_type();
			if !same_family(&value, inner_type) && value_type != *inner_type {
				return Err(internal_error!(
					"column declares {:?} but received a value of type {:?}; a required column can hold neither a none nor another type",
					inner_type,
					value_type
				));
			}
			Ok(value)
		}
	}
}

fn same_family(value: &Value, declared: &ValueType) -> bool {
	matches!((value, declared), (Value::Decimal(_), ValueType::Decimal { .. }))
}

fn coerced(mut value: Value, declared: &ValueType) -> Result<Value, ValueError> {
	if same_family(&value, declared) {
		TypeConstraint::unconstrained(declared.clone()).coerce(&mut value)?;
	}
	Ok(value)
}
