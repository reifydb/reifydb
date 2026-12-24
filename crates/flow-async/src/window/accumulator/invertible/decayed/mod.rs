// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::f64::consts::LN_2;

use reifydb_macro::operator_state;
use reifydb_model::metrics::heap::HeapSize;
use reifydb_value::{
	reifydb_assertions,
	value::{datetime::DateTime, duration::Duration},
};

#[operator_state]
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct DecayedSum {
	halflife: Duration,
	reference: Option<DateTime>,
	sum: f64,
	count: u64,
}

impl DecayedSum {
	pub fn new(halflife: Duration) -> Self {
		Self {
			halflife,
			reference: None,
			sum: 0.0,
			count: 0,
		}
	}

	fn weight(&self, from: DateTime, to: DateTime) -> f64 {
		let halflife = self.halflife.as_nanos().expect("halflife in nanoseconds") as f64;
		let age = (to.to_nanos() - from.to_nanos()) as f64;
		(-age * LN_2 / halflife).exp()
	}

	pub fn push(&mut self, at: DateTime, value: f64) {
		match self.reference {
			Some(reference) if at < reference => self.sum += value * self.weight(at, reference),
			Some(reference) => {
				self.sum = self.sum * self.weight(reference, at) + value;
				self.reference = Some(at);
			}
			None => {
				self.sum = value;
				self.reference = Some(at);
			}
		}
		self.count += 1;
	}

	pub fn merge(&mut self, newer: &DecayedSum) {
		reifydb_assertions! {
			assert!(
				self.halflife == newer.halflife,
				"DecayedSum::merge across halflives {:?} and {:?}",
				self.halflife,
				newer.halflife
			);
		}
		let Some(theirs) = newer.reference else {
			return;
		};
		let Some(ours) = self.reference else {
			*self = *newer;
			return;
		};
		let reference = ours.max(theirs);
		self.sum = self.sum * self.weight(ours, reference) + newer.sum * self.weight(theirs, reference);
		self.reference = Some(reference);
		self.count += newer.count;
	}

	pub fn value_at(&self, at: DateTime) -> f64 {
		match self.reference {
			Some(reference) => self.sum * self.weight(reference, at),
			None => 0.0,
		}
	}

	pub fn count(&self) -> u64 {
		self.count
	}
}

impl HeapSize for DecayedSum {
	fn heap_size(&self) -> usize {
		0
	}
}

#[cfg(test)]
mod tests;
