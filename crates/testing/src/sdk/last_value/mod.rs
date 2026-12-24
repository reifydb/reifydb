// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use reifydb_codec::row::operator::state::{OperatorState, StateCodec};
use reifydb_flow_async::{
	operator::state::seal::coord::Coord,
	window::accumulator::{MergeAccumulator, TailShare, WindowAccumulator},
};
use reifydb_macro::operator_state;
use reifydb_model::metrics::heap::HeapSize;

#[operator_state]
#[derive(Debug, Clone, PartialEq)]
pub struct LastValue<V> {
	value: Option<V>,
}

impl<V> Default for LastValue<V> {
	fn default() -> Self {
		Self {
			value: None,
		}
	}
}

impl<V: Clone> LastValue<V> {
	pub fn set(&mut self, value: V) {
		self.value = Some(value);
	}

	pub fn clear(&mut self) {
		self.value = None;
	}

	pub fn get(&self) -> Option<&V> {
		self.value.as_ref()
	}

	pub fn is_empty(&self) -> bool {
		self.value.is_none()
	}
}

impl<V: Clone + Debug> WindowAccumulator for LastValue<V>
where
	V: PartialEq,
	LastValue<V>: OperatorState + StateCodec + HeapSize,
{
	type Contributions = Vec<V>;
	type Output = V;

	fn add(&mut self, contributions: &[V]) {
		if let Some(last) = contributions.last() {
			self.value = Some(last.clone());
		}
	}

	fn remove(&mut self, contributions: &[V]) {
		for contribution in contributions {
			if self.value.as_ref() == Some(contribution) {
				self.value = None;
			}
		}
	}

	fn finalize(&self) -> Option<V> {
		self.value.clone()
	}
}

impl<C: Coord, V> TailShare<C> for LastValue<V> {}

impl<V: Clone + Debug> MergeAccumulator for LastValue<V>
where
	V: PartialEq,
	LastValue<V>: OperatorState + StateCodec + HeapSize,
{
	fn merge(&mut self, other: &Self) {
		if let Some(value) = &other.value {
			self.value = Some(value.clone());
		}
	}
}

impl<V: HeapSize> HeapSize for LastValue<V> {
	fn heap_size(&self) -> usize {
		self.value.heap_size()
	}
}

#[cfg(test)]
mod tests;
