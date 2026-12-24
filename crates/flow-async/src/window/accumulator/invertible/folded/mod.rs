// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Debug, mem};

use reifydb_codec::row::operator::state::{OperatorState, StateCodec};
use reifydb_macro::operator_state;
use reifydb_model::metrics::heap::HeapSize;

use crate::{
	operator::state::seal::coord::Coord,
	window::accumulator::{MergeAccumulator, Slice, TailShare, WindowAccumulator},
};

pub trait Fold<T> {
	fn fold(&mut self, value: &T);

	fn append(&mut self, newer: &Self);

	fn is_empty(&self) -> bool;
}

#[operator_state]
#[derive(Debug, Clone, PartialEq)]
pub struct FoldedAccumulator<A, S> {
	open: A,
	immutable: S,
}

impl<A: Default, S> FoldedAccumulator<A, S> {
	pub fn new(immutable: S) -> Self {
		Self {
			open: A::default(),
			immutable,
		}
	}
}

impl<A: Default, S: Default> Default for FoldedAccumulator<A, S> {
	fn default() -> Self {
		Self::new(S::default())
	}
}

impl<A: WindowAccumulator, S: Fold<A::Output>> FoldedAccumulator<A, S> {
	fn fold_open(&mut self) {
		if let Some(value) = mem::take(&mut self.open).finalize() {
			self.immutable.fold(&value);
		}
	}
}

impl<A, S> WindowAccumulator for FoldedAccumulator<A, S>
where
	A: WindowAccumulator,
	S: Fold<A::Output> + Clone + Debug + PartialEq + Default,
	FoldedAccumulator<A, S>: OperatorState + StateCodec + HeapSize,
{
	type Contributions = A::Contributions;
	type Output = S;

	fn add(&mut self, contributions: Slice<'_, A>) {
		self.open.add(contributions);
	}

	fn remove(&mut self, contributions: Slice<'_, A>) {
		self.open.remove(contributions);
	}

	fn finalize(&self) -> Option<S> {
		let open = self.open.finalize();
		if open.is_none() && self.immutable.is_empty() {
			return None;
		}
		let mut summary = self.immutable.clone();
		if let Some(value) = open {
			summary.fold(&value);
		}
		Some(summary)
	}
}

impl<C: Coord, A, S> TailShare<C> for FoldedAccumulator<A, S> {}

impl<A, S> MergeAccumulator for FoldedAccumulator<A, S>
where
	A: WindowAccumulator,
	S: Fold<A::Output> + Clone + Debug + PartialEq + Default,
	FoldedAccumulator<A, S>: OperatorState + StateCodec + HeapSize,
{
	fn merge(&mut self, other: &Self) {
		self.fold_open();
		self.immutable.append(&other.immutable);
		if let Some(value) = other.open.finalize() {
			self.immutable.fold(&value);
		}
	}

	fn compact(&mut self) {
		self.fold_open();
	}
}

impl<A: HeapSize, S: HeapSize> HeapSize for FoldedAccumulator<A, S> {
	fn heap_size(&self) -> usize {
		self.open.heap_size() + self.immutable.heap_size()
	}
}

#[cfg(test)]
mod tests;
