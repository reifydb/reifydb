// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod dimensions;
pub mod extras;

use reifydb_model::profiler::ProfilerCategoryId;
use reifydb_value::value::duration::Duration;
use serde::{Deserialize, Serialize};

use crate::{
	category::ProfilerCategory,
	percentile::{PercentileHistogram, ProfilerPercentiles},
	record::{dimensions::Dimensions, extras::Extras},
};

pub const DIM_UNSET: DimIdx = 0;

pub type DimIdx = u32;

#[repr(C)]
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct MinimalSpanRecord {
	pub category_id: u8,
	pub callsite_id: u64,
	pub duration_us: u32,
	pub self_us: u32,
	pub dim_indices: [DimIdx; Dimensions::MAX.count()],
	pub extras: [u64; Extras::MAX.count()],
}

impl MinimalSpanRecord {
	pub const fn new(category: ProfilerCategory, callsite_id: u64, duration_us: u32) -> Self {
		Self {
			category_id: category as u8,
			callsite_id,
			duration_us,
			self_us: duration_us,
			dim_indices: [DIM_UNSET; Dimensions::MAX.count()],
			extras: [0; Extras::MAX.count()],
		}
	}

	pub fn with_dimensions(mut self, dim_indices: [DimIdx; Dimensions::MAX.count()]) -> Self {
		self.dim_indices = dim_indices;
		self
	}

	pub fn with_extras(mut self, extras: [u64; Extras::MAX.count()]) -> Self {
		self.extras = extras;
		self
	}

	pub fn category(&self) -> ProfilerCategory {
		ProfilerCategory::from_id(ProfilerCategoryId(self.category_id))
			.expect("MinimalSpanRecord must hold a valid ProfilerCategory id")
	}
}

#[derive(Clone, Copy, Hash, PartialEq, Eq, Debug)]
pub struct SpanIdent {
	pub category: ProfilerCategory,
	pub callsite_id: u64,
	pub dim_indices: [DimIdx; Dimensions::MAX.count()],
}

impl SpanIdent {
	pub const fn new(
		category: ProfilerCategory,
		callsite_id: u64,
		dim_indices: [DimIdx; Dimensions::MAX.count()],
	) -> Self {
		Self {
			category,
			callsite_id,
			dim_indices,
		}
	}
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AggregateRecord {
	pub category: ProfilerCategory,
	pub span_name: String,
	pub dimensions: Vec<String>,
	pub calls: u64,
	pub total_us: u64,
	pub self_us: u64,
	pub histogram: PercentileHistogram,
	pub extras_sum: [u64; Extras::MAX.count()],
}

impl AggregateRecord {
	pub fn fold(&mut self, duration_us: u32, self_us: u32, extras: &[u64; Extras::MAX.count()]) {
		self.calls = self.calls.saturating_add(1);
		self.total_us = self.total_us.saturating_add(duration_us as u64);
		self.self_us = self.self_us.saturating_add(self_us as u64);
		self.histogram.observe(duration_us);
		for (sum, &extra) in self.extras_sum.iter_mut().zip(extras.iter()) {
			*sum = sum.saturating_add(extra);
		}
	}

	pub fn total(&self) -> Duration {
		Duration::from_micros_infallible(self.total_us)
	}

	pub fn percentiles(&self) -> ProfilerPercentiles {
		self.histogram.percentiles_duration()
	}

	pub fn extras(&self) -> &[u64; Extras::MAX.count()] {
		&self.extras_sum
	}
}

#[cfg(test)]
mod tests;
