// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_macro::operator_state;
use reifydb_model::metrics::heap::HeapSize;
use reifydb_value::reifydb_assertions;

use crate::{
	operator::state::seal::coord::Coord,
	window::accumulator::{MergeAccumulator, TailShare, WindowAccumulator},
};

#[operator_state]
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Moments {
	n: u64,
	sum: f64,
	sum_sq: f64,
}

impl WindowAccumulator for Moments {
	type Contributions = Vec<f64>;
	type Output = Moments;

	fn add(&mut self, contributions: &[f64]) {
		for contribution in contributions {
			Moments::add(self, *contribution);
		}
	}

	fn remove(&mut self, contributions: &[f64]) {
		for contribution in contributions {
			Moments::remove(self, *contribution);
		}
	}

	fn finalize(&self) -> Option<Moments> {
		(self.n > 0).then_some(*self)
	}
}

impl<C: Coord> TailShare<C> for Moments {}

impl MergeAccumulator for Moments {
	fn merge(&mut self, other: &Moments) {
		Moments::merge(self, other);
	}
}

impl Moments {
	#[inline]
	pub fn add(&mut self, x: f64) {
		self.n += 1;
		self.sum += x;
		self.sum_sq += x * x;
	}

	#[inline]
	pub fn remove(&mut self, x: f64) {
		reifydb_assertions! {
			assert!(self.n > 0, "Moments::remove on empty accumulator");
		}
		self.n -= 1;
		if self.n == 0 {
			self.sum = 0.0;
			self.sum_sq = 0.0;
			return;
		}
		self.sum -= x;
		self.sum_sq -= x * x;
	}

	#[inline]
	pub fn merge(&mut self, other: &Moments) {
		self.n += other.n;
		self.sum += other.sum;
		self.sum_sq += other.sum_sq;
	}

	#[inline]
	pub fn count(&self) -> u64 {
		self.n
	}

	#[inline]
	pub fn sum(&self) -> f64 {
		self.sum
	}

	#[inline]
	pub fn is_empty(&self) -> bool {
		self.n == 0
	}
}

impl HeapSize for Moments {
	fn heap_size(&self) -> usize {
		0
	}
}

#[cfg(test)]
mod tests;
