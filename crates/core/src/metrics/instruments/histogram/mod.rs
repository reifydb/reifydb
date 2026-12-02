// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::{AtomicU64, Ordering};

use reifydb_value::reifydb_assertions;

use crate::metrics::{
	report::MetricsReporter,
	sample::{MetricsSample, ReadingKind},
};

const QUANTILES: &[f64] = &[
	0.05, 0.10, 0.15, 0.20, 0.25, 0.30, 0.35, 0.40, 0.45, 0.50, 0.55, 0.60, 0.65, 0.70, 0.75, 0.80, 0.85, 0.90,
	0.95, 0.96, 0.97, 0.98,
];

pub struct Histogram {
	pub name: &'static str,
	pub help: &'static str,
	pub kind: ReadingKind,
	pub boundaries: &'static [f64],
	buckets: Vec<AtomicU64>,
	window_buckets: Vec<AtomicU64>,
	sum: AtomicU64,
	count: AtomicU64,
	max: AtomicU64,
	window_max: AtomicU64,
}

#[derive(Debug, Clone, Default)]
pub struct Percentiles {
	pub p5: f64,
	pub p10: f64,
	pub p15: f64,
	pub p20: f64,
	pub p25: f64,
	pub p30: f64,
	pub p35: f64,
	pub p40: f64,
	pub p45: f64,
	pub p50: f64,
	pub p55: f64,
	pub p60: f64,
	pub p65: f64,
	pub p70: f64,
	pub p75: f64,
	pub p80: f64,
	pub p85: f64,
	pub p90: f64,
	pub p95: f64,
	pub p96: f64,
	pub p97: f64,
	pub p98: f64,
	pub p100: f64,
}

impl Histogram {
	pub fn new(name: &'static str, help: &'static str, kind: ReadingKind, boundaries: &'static [f64]) -> Self {
		let buckets = (0..boundaries.len() + 1).map(|_| AtomicU64::new(0)).collect();
		let window_buckets = (0..boundaries.len() + 1).map(|_| AtomicU64::new(0)).collect();
		Self {
			name,
			help,
			kind,
			boundaries,
			buckets,
			window_buckets,
			sum: AtomicU64::new(0),
			count: AtomicU64::new(0),
			max: AtomicU64::new(0),
			window_max: AtomicU64::new(0),
		}
	}

	#[inline]
	pub fn observe(&self, value: f64) {
		let idx = self.boundaries.partition_point(|&b| b < value);
		reifydb_assertions! {
			assert!(
				idx < self.buckets.len(),
				"histogram bucket index from partition_point exceeds the bucket array length, which means the histogram was constructed with a mismatched boundaries/buckets pair and any observation silently corrupts adjacent memory (idx={} buckets_len={} boundaries_len={})",
				idx,
				self.buckets.len(),
				self.boundaries.len()
			);
		}
		self.buckets[idx].fetch_add(1, Ordering::Relaxed);
		self.window_buckets[idx].fetch_add(1, Ordering::Relaxed);

		let mut current = self.sum.load(Ordering::Relaxed);
		loop {
			let new = f64::from_bits(current) + value;
			match self.sum.compare_exchange_weak(
				current,
				new.to_bits(),
				Ordering::Relaxed,
				Ordering::Relaxed,
			) {
				Ok(_) => break,
				Err(actual) => current = actual,
			}
		}

		self.count.fetch_add(1, Ordering::Relaxed);

		raise(&self.max, value);
		raise(&self.window_max, value);
	}

	#[must_use]
	pub fn count(&self) -> u64 {
		self.count.load(Ordering::Relaxed)
	}

	#[must_use]
	pub fn sum(&self) -> f64 {
		f64::from_bits(self.sum.load(Ordering::Relaxed))
	}

	#[must_use]
	pub fn percentiles(&self) -> Percentiles {
		let bucket_counts: Vec<u64> = self.buckets.iter().map(|b| b.load(Ordering::Relaxed)).collect();
		let max = f64::from_bits(self.max.load(Ordering::Relaxed));
		compute_percentiles(&bucket_counts, self.count(), self.boundaries, max)
	}

	pub fn take_window_percentiles(&self) -> Percentiles {
		let bucket_counts: Vec<u64> =
			self.window_buckets.iter().map(|b| b.swap(0, Ordering::Relaxed)).collect();
		let count = bucket_counts.iter().sum();
		let max = f64::from_bits(self.window_max.swap(0, Ordering::Relaxed));
		compute_percentiles(&bucket_counts, count, self.boundaries, max)
	}
}

impl MetricsReporter for Histogram {
	fn read(&self, out: &mut Vec<MetricsSample>) {
		self.push_samples(out, self.percentiles());
	}

	fn read_window(&self, out: &mut Vec<MetricsSample>) {
		self.push_samples(out, self.take_window_percentiles());
	}
}

impl Histogram {
	fn push_samples(&self, out: &mut Vec<MetricsSample>, percentiles: Percentiles) {
		out.push(MetricsSample::counter(self.name, "count", self.count()));
		out.push(MetricsSample::cumulative(self.name, "sum", self.kind.reading(self.sum())));
		out.push(MetricsSample::distribution(self.name, "p50", self.kind.reading(percentiles.p50)));
		out.push(MetricsSample::distribution(self.name, "p95", self.kind.reading(percentiles.p95)));
		out.push(MetricsSample::distribution(self.name, "p100", self.kind.reading(percentiles.p100)));
	}
}

fn raise(slot: &AtomicU64, value: f64) {
	let mut current = slot.load(Ordering::Relaxed);
	loop {
		if f64::from_bits(current) >= value {
			return;
		}
		match slot.compare_exchange_weak(current, value.to_bits(), Ordering::Relaxed, Ordering::Relaxed) {
			Ok(_) => return,
			Err(actual) => current = actual,
		}
	}
}

fn compute_percentiles(buckets: &[u64], count: u64, boundaries: &[f64], max: f64) -> Percentiles {
	if count == 0 {
		return Percentiles::default();
	}

	let targets: Vec<u64> = QUANTILES.iter().map(|&q| (count as f64 * q).ceil() as u64).collect();

	let mut result = [0.0f64; 22];
	let mut found = [false; 22];
	let mut cumulative = 0u64;

	for (i, &bucket_count) in buckets.iter().enumerate() {
		cumulative += bucket_count;

		let bound = if i < boundaries.len() {
			boundaries[i]
		} else {
			max
		};
		for (j, &target) in targets.iter().enumerate() {
			if !found[j] && cumulative >= target {
				result[j] = bound;
				found[j] = true;
			}
		}
	}

	Percentiles {
		p5: result[0],
		p10: result[1],
		p15: result[2],
		p20: result[3],
		p25: result[4],
		p30: result[5],
		p35: result[6],
		p40: result[7],
		p45: result[8],
		p50: result[9],
		p55: result[10],
		p60: result[11],
		p65: result[12],
		p70: result[13],
		p75: result[14],
		p80: result[15],
		p85: result[16],
		p90: result[17],
		p95: result[18],
		p96: result[19],
		p97: result[20],
		p98: result[21],
		p100: max,
	}
}

#[cfg(test)]
mod tests;
