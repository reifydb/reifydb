// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod pane;
mod runner;
mod tumbling;

use reifydb_flow_window::{
	accumulator::{TailShare, WindowAccumulator},
	coord::ByDateTime,
};
use reifydb_macro::operator_state;
use reifydb_model::metrics::heap::HeapSize;

#[operator_state]
#[derive(Clone, Debug, Default)]
pub(crate) struct SumAccumulator {
	pub sum: i64,
	pub count: u64,
}

impl HeapSize for SumAccumulator {
	fn heap_size(&self) -> usize {
		0
	}
}

impl WindowAccumulator for SumAccumulator {
	type Contributions = Vec<i64>;
	type Output = i64;

	fn add(&mut self, contributions: &[i64]) {
		for contribution in contributions {
			self.sum += *contribution;
			self.count += 1;
		}
	}
	fn remove(&mut self, contributions: &[i64]) {
		for contribution in contributions {
			self.sum -= *contribution;
			self.count = self.count.saturating_sub(1);
		}
	}
	fn finalize(&self) -> Option<i64> {
		if self.count == 0 {
			None
		} else {
			Some(self.sum)
		}
	}
}

impl TailShare<ByDateTime> for SumAccumulator {}
