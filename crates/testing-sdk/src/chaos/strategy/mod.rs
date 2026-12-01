// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Range, sync::Arc};

use rand::{RngExt, rngs::StdRng};
use reifydb_codec::row::shape::RowShape;
use reifydb_testing_chaos::operator::event::Row;
use reifydb_value::value::{Value, datetime::DateTime, duration::Duration, row_number::RowNumber};

use super::schema::ChaosSchema;
#[cfg(test)]
use super::schema::KeyStrategy;
use crate::builders::TestOperatorRowBuilder;

pub type ColumnSampler = Arc<dyn Fn(&mut StdRng) -> Value + Send + Sync>;

pub type RowConstraint = Arc<dyn Fn(&mut RowContent) + Send + Sync>;

#[derive(Debug, Clone, Default)]
pub struct RowContent {
	fields: HashMap<String, Value>,
}

impl RowContent {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn from_pairs<I>(pairs: I) -> Self
	where
		I: IntoIterator<Item = (String, Value)>,
	{
		Self {
			fields: pairs.into_iter().collect(),
		}
	}

	pub fn get(&self, name: &str) -> Option<&Value> {
		self.fields.get(name)
	}

	pub fn set(&mut self, name: impl Into<String>, value: Value) {
		self.fields.insert(name.into(), value);
	}

	pub fn contains(&self, name: &str) -> bool {
		self.fields.contains_key(name)
	}

	pub fn f64(&self, name: &str) -> Option<f64> {
		match self.fields.get(name)? {
			Value::Float8(of) => Some(of.value()),
			Value::Float4(of) => Some(of.value() as f64),
			_ => None,
		}
	}

	pub fn u64(&self, name: &str) -> Option<u64> {
		match self.fields.get(name)? {
			Value::Uint8(v) => Some(*v),
			Value::Uint4(v) => Some(*v as u64),
			Value::Uint2(v) => Some(*v as u64),
			Value::Uint1(v) => Some(*v as u64),
			_ => None,
		}
	}

	pub fn i64(&self, name: &str) -> Option<i64> {
		match self.fields.get(name)? {
			Value::Int8(v) => Some(*v),
			Value::Int4(v) => Some(*v as i64),
			Value::Int2(v) => Some(*v as i64),
			Value::Int1(v) => Some(*v as i64),
			_ => None,
		}
	}

	pub fn utf8(&self, name: &str) -> Option<&str> {
		match self.fields.get(name)? {
			Value::Utf8(s) => Some(s.as_str()),
			_ => None,
		}
	}

	pub fn boolean(&self, name: &str) -> Option<bool> {
		match self.fields.get(name)? {
			Value::Boolean(b) => Some(*b),
			_ => None,
		}
	}
}

#[derive(Default, Clone)]
pub struct ColumnRegistry {
	samplers: HashMap<String, ColumnSampler>,
	pub(super) constraint: Option<RowConstraint>,
}

impl ColumnRegistry {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn register(&mut self, name: impl Into<String>, sampler: ColumnSampler) {
		self.samplers.insert(name.into(), sampler);
	}

	pub fn set_constraint(&mut self, constraint: RowConstraint) {
		self.constraint = Some(constraint);
	}

	pub(crate) fn validate(&self, input_shape: &RowShape) -> Result<(), Vec<String>> {
		let missing: Vec<String> = input_shape
			.field_names()
			.filter(|name| !self.samplers.contains_key(*name))
			.map(|s| s.to_string())
			.collect();
		if missing.is_empty() {
			Ok(())
		} else {
			Err(missing)
		}
	}
}

pub fn sample_row(
	schema: &ChaosSchema,
	registry: &ColumnRegistry,
	rng: &mut StdRng,
	next_sequential: u64,
) -> (Row, RowContent) {
	let mut content = RowContent::new();

	for field in schema.input_shape.fields() {
		let value = match registry.samplers.get(&field.name) {
			Some(sampler) => sampler(rng),
			None => Value::none_of(field.constraint.get_type()),
		};
		content.set(field.name.clone(), value);
	}

	if let Some(constraint) = &registry.constraint {
		constraint(&mut content);
	}

	let row_number = schema.key_strategy.derive(&content, next_sequential);

	let row = encode_row(schema, &content, row_number);
	(row, content)
}

pub fn encode_row(schema: &ChaosSchema, content: &RowContent, row_number: RowNumber) -> Row {
	let values: Vec<Value> = schema
		.input_shape
		.fields()
		.iter()
		.map(|f| content.get(&f.name).cloned().unwrap_or_else(|| Value::none_of(f.constraint.get_type())))
		.collect();

	let mut builder = TestOperatorRowBuilder::new(row_number)
		.with_values(values)
		.with_fields(schema.input_shape.fields().to_vec());
	if let Some(column) = &schema.time_column {
		builder = builder.with_time(row_time(schema, content, column));
	}
	builder.build()
}

fn row_time(schema: &ChaosSchema, content: &RowContent, column: &str) -> DateTime {
	let field = schema
		.input_shape
		.find_field_index(column)
		.and_then(|i| schema.input_shape.get_field(i))
		.unwrap_or_else(|| panic!("time column `{column}` is absent from the scenario's input shape"));
	match content.get(&field.name) {
		Some(Value::Uint8(millis)) => DateTime::from_millis(
			i64::try_from(*millis).expect("sampled Uint8 time column fits in i64 milliseconds"),
		),
		Some(Value::DateTime(at)) => *at,
		other => panic!(
			"time column `{column}` must sample to Uint8 milliseconds or DateTime, but yielded {other:?}"
		),
	}
}

pub mod samplers {
	use super::*;

	pub fn select<V: Into<Value> + Clone + Send + Sync + 'static>(values: &[V]) -> ColumnSampler {
		let owned: Vec<Value> = values.iter().cloned().map(Into::into).collect();
		assert!(!owned.is_empty(), "select() requires at least one value");
		Arc::new(move |rng| {
			let idx = rng.random_range(0..owned.len());
			owned[idx].clone()
		})
	}

	pub fn u64_range(range: Range<u64>) -> ColumnSampler {
		Arc::new(move |rng| Value::uint8(rng.random_range(range.clone())))
	}

	pub fn i64_range(range: Range<i64>) -> ColumnSampler {
		Arc::new(move |rng| Value::int8(rng.random_range(range.clone())))
	}

	pub fn u32_range(range: Range<u32>) -> ColumnSampler {
		Arc::new(move |rng| Value::uint4(rng.random_range(range.clone())))
	}

	pub fn datetime_range(range: Range<DateTime>) -> ColumnSampler {
		assert!(range.start < range.end, "datetime_range start must be < end");
		let start_nanos = range.start.to_nanos();
		let end_nanos = range.end.to_nanos();
		Arc::new(move |rng| {
			let nanos = rng.random_range(start_nanos..end_nanos);
			Value::datetime(DateTime::from_nanos(nanos))
		})
	}

	pub fn duration_range(range: Range<Duration>) -> ColumnSampler {
		let start_nanos = range.start.nanoseconds().expect("duration_range start exceeds i64 nanoseconds");
		let end_nanos = range.end.nanoseconds().expect("duration_range end exceeds i64 nanoseconds");
		assert!(start_nanos < end_nanos, "duration_range start must be < end");
		Arc::new(move |rng| {
			let nanos = rng.random_range(start_nanos..end_nanos);
			Value::duration(Duration::from_nanoseconds(nanos).expect("duration_range bounds must be valid"))
		})
	}

	pub fn f64_range(range: Range<f64>) -> ColumnSampler {
		assert!(range.start.is_finite() && range.end.is_finite(), "f64_range bounds must be finite");
		assert!(range.start < range.end, "f64_range start must be < end");
		let start = range.start;
		let span = range.end - range.start;
		Arc::new(move |rng| {
			let r: f64 = rng.random_range(0.0..1.0);
			Value::float8(start + r * span)
		})
	}

	pub fn utf8_choices(choices: &[&str]) -> ColumnSampler {
		assert!(!choices.is_empty(), "utf8_choices requires at least one string");
		let owned: Vec<String> = choices.iter().map(|s| (*s).to_string()).collect();
		Arc::new(move |rng| {
			let idx = rng.random_range(0..owned.len());
			Value::utf8(owned[idx].clone())
		})
	}

	pub fn constant(value: Value) -> ColumnSampler {
		Arc::new(move |_rng| value.clone())
	}
}

#[cfg(test)]
mod tests;
