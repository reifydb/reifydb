// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::value::duration::Duration;
use serde::{Deserialize, Serialize};

use crate::{
	category::{CATEGORY_COUNT, ProfilerCategory},
	intern::DimInterner,
	record::{MinimalSpanRecord, extras::Extras},
	scope::ScopeId,
};

#[derive(Clone, Copy, Default, Debug, Serialize, Deserialize)]
pub struct CategorySummary {
	pub calls: u64,
	pub total_us: u64,
	pub min_us: u32,
	pub max_us: u32,
	pub extras_sum: [u64; Extras::MAX.count()],
}

impl CategorySummary {
	pub fn fold(&mut self, duration_us: u32, extras: &[u64; Extras::MAX.count()]) {
		let was_empty = self.calls == 0;
		self.calls = self.calls.saturating_add(1);
		self.total_us = self.total_us.saturating_add(duration_us as u64);
		if was_empty || duration_us < self.min_us {
			self.min_us = duration_us;
		}
		if duration_us > self.max_us {
			self.max_us = duration_us;
		}
		for (sum, &extra) in self.extras_sum.iter_mut().zip(extras.iter()) {
			*sum = sum.saturating_add(extra);
		}
	}

	pub fn total(&self) -> Duration {
		Duration::from_micros_infallible(self.total_us)
	}

	pub fn min(&self) -> Duration {
		Duration::from_micros_infallible(self.min_us as u64)
	}

	pub fn max(&self) -> Duration {
		Duration::from_micros_infallible(self.max_us as u64)
	}

	pub fn extras(&self) -> &[u64; Extras::MAX.count()] {
		&self.extras_sum
	}
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProfilerSummary {
	pub scope_id: ScopeId,
	pub scope_name: &'static str,
	pub started_at_nanos: u128,
	pub total_duration: Duration,
	pub records: Vec<MinimalSpanRecord>,
	pub per_category: [CategorySummary; CATEGORY_COUNT],
	#[serde(skip)]
	pub interner: Option<Arc<DimInterner>>,
}

impl ProfilerSummary {
	pub fn category(&self, c: ProfilerCategory) -> CategorySummary {
		self.per_category[c as usize]
	}

	pub fn total_calls(&self) -> u64 {
		self.per_category.iter().map(|c| c.calls).sum()
	}

	pub fn from_records(
		scope_id: ScopeId,
		scope_name: &'static str,
		started_at_nanos: u128,
		total_duration: Duration,
		records: Vec<MinimalSpanRecord>,
		interner: Option<Arc<DimInterner>>,
	) -> Self {
		let mut per_category = [CategorySummary::default(); CATEGORY_COUNT];
		for rec in &records {
			let idx = rec.category_id as usize;
			if idx < per_category.len() {
				per_category[idx].fold(rec.duration_us, &rec.extras);
			}
		}
		Self {
			scope_id,
			scope_name,
			started_at_nanos,
			total_duration,
			records,
			per_category,
			interner,
		}
	}

	pub fn flow_category() -> ProfilerCategory {
		ProfilerCategory::Flow
	}
}

#[cfg(test)]
mod tests;
