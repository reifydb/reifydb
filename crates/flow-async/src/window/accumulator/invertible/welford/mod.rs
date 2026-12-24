// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_macro::operator_state;
use reifydb_model::metrics::heap::HeapSize;

#[operator_state]
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Welford {
	n: u64,
	mean: f64,
	m2: f64,
}

impl Welford {
	pub fn push(&mut self, x: f64) {
		self.n += 1;
		let delta = x - self.mean;
		self.mean += delta / self.n as f64;
		self.m2 += delta * (x - self.mean);
	}

	pub fn merge(&mut self, other: &Welford) {
		if other.n == 0 {
			return;
		}
		if self.n == 0 {
			*self = *other;
			return;
		}
		let n = self.n + other.n;
		let delta = other.mean - self.mean;
		self.mean += delta * other.n as f64 / n as f64;
		self.m2 += other.m2 + delta * delta * self.n as f64 * other.n as f64 / n as f64;
		self.n = n;
	}

	pub fn count(&self) -> u64 {
		self.n
	}

	pub fn mean(&self) -> Option<f64> {
		(self.n > 0).then_some(self.mean)
	}

	pub fn variance_sample(&self) -> Option<f64> {
		(self.n > 1).then(|| (self.m2 / (self.n - 1) as f64).max(0.0))
	}

	pub fn stddev_sample(&self) -> Option<f64> {
		self.variance_sample().map(f64::sqrt)
	}
}

impl HeapSize for Welford {
	fn heap_size(&self) -> usize {
		0
	}
}

#[cfg(test)]
mod tests;
