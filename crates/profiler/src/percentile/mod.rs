// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::duration::Duration;
use serde::{Deserialize, Serialize};

const SUB_BUCKET_BITS: u32 = 3;
const SUB_BUCKETS: usize = 1 << SUB_BUCKET_BITS;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PercentileHistogram {
	counts: Vec<u64>,
	count: u64,
	max: u32,
}

fn bucket_index(value: u32) -> usize {
	if (value as usize) < SUB_BUCKETS {
		return value as usize;
	}
	let exp = 31 - value.leading_zeros();
	let shift = exp - SUB_BUCKET_BITS;
	let sub = ((value >> shift) as usize) & (SUB_BUCKETS - 1);
	SUB_BUCKETS + (shift as usize) * SUB_BUCKETS + sub
}

fn bucket_midpoint(index: usize) -> u64 {
	if index < SUB_BUCKETS {
		return index as u64;
	}
	let shift = ((index - SUB_BUCKETS) / SUB_BUCKETS) as u32;
	let sub = ((index - SUB_BUCKETS) % SUB_BUCKETS) as u64;
	let low = (SUB_BUCKETS as u64 + sub) << shift;
	low + (1u64 << shift) / 2
}

impl PercentileHistogram {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn observe(&mut self, value_us: u32) {
		let index = bucket_index(value_us);
		if self.counts.len() <= index {
			self.counts.resize(index + 1, 0);
		}
		self.counts[index] += 1;
		self.count += 1;
		self.max = self.max.max(value_us);
	}

	pub fn merge(&mut self, other: &Self) {
		if self.counts.len() < other.counts.len() {
			self.counts.resize(other.counts.len(), 0);
		}
		for (mine, theirs) in self.counts.iter_mut().zip(&other.counts) {
			*mine += theirs;
		}
		self.count += other.count;
		self.max = self.max.max(other.max);
	}

	pub fn total_count(&self) -> u64 {
		self.count
	}

	pub fn is_empty(&self) -> bool {
		self.count == 0
	}

	pub fn percentile(&self, p: f64) -> u32 {
		if self.count == 0 {
			return 0;
		}
		let p = p.clamp(0.0, 1.0);
		if p >= 1.0 {
			return self.max;
		}
		let rank = ((p * self.count as f64).ceil() as u64).max(1);
		let mut seen = 0u64;
		for (index, bucket) in self.counts.iter().enumerate() {
			seen += bucket;
			if seen >= rank {
				return bucket_midpoint(index).min(self.max as u64) as u32;
			}
		}
		self.max
	}

	pub fn percentiles(&self) -> Percentiles {
		Percentiles {
			p50: self.percentile(0.50),
			p75: self.percentile(0.75),
			p90: self.percentile(0.90),
			p95: self.percentile(0.95),
			p98: self.percentile(0.98),
			p100: self.percentile(1.00),
		}
	}

	pub fn percentiles_duration(&self) -> ProfilerPercentiles {
		let raw = self.percentiles();
		ProfilerPercentiles {
			p50: Duration::from_micros_infallible(raw.p50 as u64),
			p75: Duration::from_micros_infallible(raw.p75 as u64),
			p90: Duration::from_micros_infallible(raw.p90 as u64),
			p95: Duration::from_micros_infallible(raw.p95 as u64),
			p98: Duration::from_micros_infallible(raw.p98 as u64),
			p100: Duration::from_micros_infallible(raw.p100 as u64),
		}
	}
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct Percentiles {
	pub p50: u32,
	pub p75: u32,
	pub p90: u32,
	pub p95: u32,
	pub p98: u32,
	pub p100: u32,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct ProfilerPercentiles {
	pub p50: Duration,
	pub p75: Duration,
	pub p90: Duration,
	pub p95: Duration,
	pub p98: Duration,
	pub p100: Duration,
}

#[cfg(test)]
mod tests;
