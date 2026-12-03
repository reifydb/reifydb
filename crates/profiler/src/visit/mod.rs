// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt;

use tracing::field::{Field, Visit};

use crate::{
	record::{dimensions::Dimensions, extras::Extras},
	spec::{DimSource, SpanSpec},
};

#[derive(Clone, Debug)]
pub struct SpecFields {
	spec: &'static SpanSpec,
	dims: [String; Dimensions::MAX.count()],
	extras: [u64; Extras::MAX.count()],
	duration_override: Option<u64>,
}

impl SpecFields {
	pub fn new(spec: &'static SpanSpec) -> Self {
		Self {
			spec,
			dims: Default::default(),
			extras: [0; Extras::MAX.count()],
			duration_override: None,
		}
	}

	pub fn dims(&self) -> &[String; Dimensions::MAX.count()] {
		&self.dims
	}

	pub fn extras(&self) -> &[u64; Extras::MAX.count()] {
		&self.extras
	}

	pub fn duration_override(&self) -> Option<u64> {
		self.duration_override
	}

	fn set_text_dim(&mut self, name: &str, value: &str) {
		for (slot, source) in self.spec.dims.iter().enumerate() {
			if matches!(source, DimSource::Text(field) if *field == name) {
				self.dims[slot].replace_range(.., value);
			}
		}
	}
}

impl Visit for SpecFields {
	fn record_u64(&mut self, field: &Field, value: u64) {
		let name = field.name();
		if self.spec.duration_override == Some(name) {
			self.duration_override = Some(value);
		}
		for (slot, source) in self.spec.dims.iter().enumerate() {
			if let DimSource::Number {
				field: dim_field,
				prefix,
			} = source && *dim_field == name
			{
				self.dims[slot].clear();
				self.dims[slot].push_str(prefix);
				self.dims[slot].push_str(&value.to_string());
			}
		}
		for (slot, extra) in self.spec.extras.iter().enumerate() {
			if *extra == name {
				self.extras[slot] = value;
			}
		}
	}

	fn record_i64(&mut self, field: &Field, value: i64) {
		if value >= 0 {
			self.record_u64(field, value as u64);
		}
	}

	fn record_str(&mut self, field: &Field, value: &str) {
		self.set_text_dim(field.name(), value);
	}

	fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
		let rendered = format!("{:?}", value);
		self.set_text_dim(field.name(), rendered.trim_matches('"'));
	}
}

#[cfg(test)]
mod tests;
