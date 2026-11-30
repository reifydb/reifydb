// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, BTreeSet};

use arrow_array::RecordBatch;
use reifydb_core::{
	internal_error,
	metrics::sample::{MetricKind, Reading},
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_value::{
	byte_size::ByteSize,
	count::Count,
	error::ValueError,
	reifydb_assertions,
	value::{Value, datetime::DateTime, digest::Digest, duration::Duration, value_type::ValueType},
};

use crate::framework::spec::{DomainShape, DomainSpec, MeasureSpec, MetricsDomain, PushKind, Surface};

#[derive(Clone, Debug)]
pub struct Measure {
	pub metric: &'static str,
	pub reading: Reading,
	pub kind: MetricKind,
}

#[derive(Clone, Debug)]
pub struct MetricsRow {
	pub dimensions: Vec<Value>,
	pub measures: Vec<Measure>,
}

pub struct PublishedSurface {
	pub domain: MetricsDomain,
	pub surface: Surface,
	pub columns: RecordBatch,
}

pub struct MetricsAccumulator {
	domains: BTreeMap<MetricsDomain, DomainState>,
}

struct DomainState {
	spec: DomainSpec,
	rows: BTreeMap<Vec<Value>, RowState>,
}

#[derive(Default)]
struct RowState {
	measures: BTreeMap<&'static str, MeasureState>,
}

enum MeasureState {
	Level {
		latest: Reading,
	},
	Counter {
		total: Reading,
		baseline: Option<f64>,
	},
	Cumulative {
		latest: Reading,
	},
	Distribution {
		current: Option<Reading>,
		total: Option<Reading>,
	},
}

impl MetricsAccumulator {
	pub fn new(specs: impl IntoIterator<Item = DomainSpec>) -> Self {
		Self {
			domains: specs
				.into_iter()
				.map(|spec| {
					(
						spec.domain,
						DomainState {
							spec,
							rows: BTreeMap::new(),
						},
					)
				})
				.collect(),
		}
	}

	pub fn push(&mut self, domain: MetricsDomain, surface: Surface, rows: Vec<MetricsRow>) {
		let Some(state) = self.domains.get_mut(&domain) else {
			reifydb_assertions! {
				assert!(false, "push for domain {:?} which the accumulator was not built with", domain);
			}
			return;
		};
		if domain.push_kind() == PushKind::Census && surface == Surface::Current {
			let present: BTreeSet<&Vec<Value>> = rows.iter().map(|row| &row.dimensions).collect();
			state.rows.retain(|dimensions, _| present.contains(dimensions));
		}
		for row in rows {
			let expected_dimensions = match state.spec.shape {
				DomainShape::Long => 1,
				DomainShape::Wide => state.spec.dimensions.len(),
			};
			assert!(
				row.dimensions.len() == expected_dimensions,
				"row for domain {:?} carries {} dimensions, spec declares {}",
				domain,
				row.dimensions.len(),
				expected_dimensions
			);
			let row_state = state.rows.entry(row.dimensions).or_default();
			for measure in row.measures {
				row_state.apply(measure, surface);
			}
		}
	}

	pub fn replace(&mut self, domain: MetricsDomain, surface: Surface, rows: Vec<MetricsRow>) {
		self.push(domain, surface, Vec::new());
		self.push(domain, surface, rows);
	}

	pub fn roll(&mut self, now: DateTime) -> Result<Vec<PublishedSurface>, ValueError> {
		let mut published = Vec::new();
		for state in self.domains.values_mut() {
			published.push(PublishedSurface {
				domain: state.spec.domain,
				surface: Surface::Current,
				columns: build_surface(state, now, Surface::Current)?,
			});
			if state.spec.has_total {
				published.push(PublishedSurface {
					domain: state.spec.domain,
					surface: Surface::Total,
					columns: build_surface(state, now, Surface::Total)?,
				});
			}
			advance_window(state);
		}
		Ok(published)
	}
}

impl RowState {
	fn apply(&mut self, measure: Measure, surface: Surface) {
		reifydb_assertions! {
			assert!(
				!matches!(measure.kind, MetricKind::Delta | MetricKind::Dimension),
				"producers push Level, Counter, Cumulative or Distribution; got {:?} for metric {}",
				measure.kind,
				measure.metric
			);
		}
		match measure.kind {
			MetricKind::Level => {
				self.measures.insert(
					measure.metric,
					MeasureState::Level {
						latest: measure.reading,
					},
				);
			}
			MetricKind::Counter => {
				match self.measures.entry(measure.metric).or_insert_with(|| MeasureState::Counter {
					total: measure.reading.clone(),
					baseline: None,
				}) {
					MeasureState::Counter {
						total,
						..
					} => *total = measure.reading,
					other => {
						*other = MeasureState::Counter {
							total: measure.reading,
							baseline: None,
						}
					}
				}
			}
			MetricKind::Cumulative => {
				self.measures.insert(
					measure.metric,
					MeasureState::Cumulative {
						latest: measure.reading,
					},
				);
			}
			MetricKind::Distribution => {
				let slot = match self.measures.entry(measure.metric).or_insert_with(|| {
					MeasureState::Distribution {
						current: None,
						total: None,
					}
				}) {
					MeasureState::Distribution {
						current,
						total,
					} => match surface {
						Surface::Current => current,
						Surface::Total => total,
					},
					other => {
						*other = MeasureState::Distribution {
							current: None,
							total: None,
						};
						let MeasureState::Distribution {
							current,
							total,
						} = other
						else {
							unreachable!()
						};
						match surface {
							Surface::Current => current,
							Surface::Total => total,
						}
					}
				};
				*slot = Some(measure.reading);
			}
			MetricKind::Delta | MetricKind::Dimension => {}
		}
	}
}

fn advance_window(state: &mut DomainState) {
	for row in state.rows.values_mut() {
		for measure in row.measures.values_mut() {
			match measure {
				MeasureState::Counter {
					total,
					baseline,
				} => *baseline = Some(total.as_f64()),
				MeasureState::Distribution {
					current,
					..
				} => *current = None,
				MeasureState::Level {
					..
				} => {}
				MeasureState::Cumulative {
					..
				} => {}
			}
		}
	}
}

fn build_surface(state: &DomainState, now: DateTime, surface: Surface) -> Result<RecordBatch, ValueError> {
	match state.spec.shape {
		DomainShape::Long => build_long(state, now, surface),
		DomainShape::Wide => build_wide(state, now, surface),
	}
}

fn build_long(state: &DomainState, now: DateTime, surface: Surface) -> Result<RecordBatch, ValueError> {
	let mut ts = ColumnBuilder::with_capacity(ValueType::DateTime, 0);
	let mut scope = ColumnBuilder::with_capacity(ValueType::Utf8, 0);
	let mut metric = ColumnBuilder::with_capacity(ValueType::Utf8, 0);
	let mut value = ColumnBuilder::with_capacity(ValueType::Float8, 0);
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

fn column_error(
	domain: MetricsDomain,
	surface: Surface,
	role: &'static str,
	name: &'static str,
	cause: ValueError,
) -> ValueError {
	internal_error!("metrics {:?} {:?} {} column {}: {}", domain, surface, role, name, cause)
}

fn wide_value(state: Option<&MeasureState>, spec: &MeasureSpec, surface: Surface) -> Result<Value, ValueError> {
	let reading = match (state, surface) {
		(
			Some(MeasureState::Level {
				latest,
			}),
			Surface::Current,
		) => Some(latest.clone()),
		(
			Some(MeasureState::Counter {
				total,
				baseline,
			}),
			Surface::Current,
		) => Some(delta_reading(total, *baseline)?),
		(
			Some(MeasureState::Counter {
				total,
				..
			}),
			Surface::Total,
		) => Some(total.clone()),
		(
			Some(MeasureState::Cumulative {
				latest,
			}),
			Surface::Current,
		) => Some(latest.clone()),
		(
			Some(MeasureState::Distribution {
				current,
				..
			}),
			Surface::Current,
		) => current.clone(),
		(
			Some(MeasureState::Distribution {
				total,
				..
			}),
			Surface::Total,
		) => total.clone(),
		_ => None,
	};
	match reading {
		Some(reading) => reading_value(&reading, &spec.data_type),
		None => {
			if spec.optional {
				Ok(Value::none_of(spec.data_type.clone()))
			} else {
				zero_value(&spec.data_type)
			}
		}
	}
}

fn micros_duration(micros: f64) -> Result<Duration, ValueError> {
	if micros.is_nan() || micros < 0.0 || micros > u64::MAX as f64 {
		return Err(internal_error!("a reading of {} microseconds is not a Duration", micros));
	}
	Ok(Duration::from_micros_infallible(micros as u64))
}

fn reading_value(reading: &Reading, target: &ValueType) -> Result<Value, ValueError> {
	match target {
		ValueType::Uint2 => Ok(Value::Uint2(reading.as_f64() as u16)),
		ValueType::Uint4 => Ok(Value::Uint4(reading.as_f64() as u32)),
		ValueType::Uint8 => Ok(Value::Uint8(reading.as_f64() as u64)),
		ValueType::Duration => match reading {
			Reading::Duration(duration) => Ok(Value::Duration(*duration)),
			other => Ok(Value::Duration(micros_duration(other.as_f64())?)),
		},
		ValueType::Digest {
			..
		} => match reading {
			Reading::Digest(digest) => Ok(Value::Digest(Box::new(digest.as_ref().clone()))),
			other => Err(internal_error!(
				"a {} reading cannot fill the digest column {}",
				other.unit(),
				target
			)),
		},
		_ => Ok(Value::float8(reading.as_f64())),
	}
}

fn zero_value(target: &ValueType) -> Result<Value, ValueError> {
	Ok(match target {
		ValueType::Uint2 => Value::Uint2(0),
		ValueType::Uint4 => Value::Uint4(0),
		ValueType::Uint8 => Value::Uint8(0),
		ValueType::Duration => Value::Duration(Duration::zero()),
		ValueType::Utf8 => Value::Utf8(String::new()),
		ValueType::Digest {
			inner,
			accuracy,
		} => {
			let empty = Digest::new(inner.as_ref().clone(), *accuracy)
				.map_err(|cause| internal_error!("an empty {} has no zero: {}", target, cause))?;
			Value::Digest(Box::new(empty))
		}
		_ => Value::float8(0.0),
	})
}

fn delta_reading(total: &Reading, baseline: Option<f64>) -> Result<Reading, ValueError> {
	let delta = (total.as_f64() - baseline.unwrap_or(0.0)).max(0.0);
	Ok(match total {
		Reading::Heap(_) => Reading::Heap(ByteSize::from_bytes(delta as u64)),
		Reading::Bytes(_) => Reading::Bytes(ByteSize::from_bytes(delta as u64)),
		Reading::Count(_) => Reading::Count(Count::new(delta as u64)),
		Reading::Ratio(_) => Reading::Ratio(delta),
		Reading::Version(_) => Reading::Version(delta as u64),
		Reading::Duration(_) => Reading::Duration(micros_duration(delta)?),
		Reading::Digest(_) => return Err(internal_error!("a digest reading has no delta")),
	})
}

#[cfg(test)]
mod tests;
