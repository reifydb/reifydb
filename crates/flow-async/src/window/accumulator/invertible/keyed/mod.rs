// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, fmt::Debug};

use reifydb_codec::row::operator::state::{OperatorState, StateCodec};
use reifydb_macro::operator_state;
use reifydb_model::metrics::heap::HeapSize;

use crate::{
	operator::state::seal::coord::Coord,
	window::accumulator::{
		Contribution, Contributions, CountedAccumulator, MergeAccumulator, TailShare, WindowAccumulator, one,
	},
};

#[operator_state]
#[derive(Debug, Clone, PartialEq)]
pub struct KeyedInvertibleAccumulator<K: Ord, A> {
	subs: BTreeMap<K, CountedAccumulator<A>>,
}

impl<K: Ord, A> Default for KeyedInvertibleAccumulator<K, A> {
	fn default() -> Self {
		Self {
			subs: BTreeMap::new(),
		}
	}
}

impl<K, A> WindowAccumulator for KeyedInvertibleAccumulator<K, A>
where
	K: Ord + Clone + Debug,
	A: WindowAccumulator,
	CountedAccumulator<A>: WindowAccumulator<Contributions = A::Contributions, Output = A::Output>,
	KeyedInvertibleAccumulator<K, A>: OperatorState + StateCodec + HeapSize,
{
	type Contributions = Vec<(K, Contribution<A>)>;
	type Output = BTreeMap<K, A::Output>;

	fn add(&mut self, contributions: &[(K, Contribution<A>)]) {
		for (key, contribution) in contributions {
			let single = one::<A::Contributions>(contribution.clone());
			self.subs.entry(key.clone()).or_default().add(single.slice());
		}
	}

	fn remove(&mut self, contributions: &[(K, Contribution<A>)]) {
		for (key, contribution) in contributions {
			if let Some(sub) = self.subs.get_mut(key) {
				let single = one::<A::Contributions>(contribution.clone());
				sub.remove(single.slice());
				if sub.is_empty() {
					self.subs.remove(key);
				}
			}
		}
	}

	fn finalize(&self) -> Option<BTreeMap<K, A::Output>> {
		if self.subs.is_empty() {
			return None;
		}
		let out: BTreeMap<K, A::Output> =
			self.subs.iter().filter_map(|(k, s)| s.finalize().map(|v| (k.clone(), v))).collect();
		(!out.is_empty()).then_some(out)
	}
}

impl<C: Coord, K: Ord, A> TailShare<C> for KeyedInvertibleAccumulator<K, A> {}

impl<K, A> MergeAccumulator for KeyedInvertibleAccumulator<K, A>
where
	K: Ord + Clone + Debug,
	A: MergeAccumulator,
	CountedAccumulator<A>: MergeAccumulator<Contributions = A::Contributions, Output = A::Output>,
	KeyedInvertibleAccumulator<K, A>: OperatorState + StateCodec + HeapSize,
{
	fn merge(&mut self, other: &Self) {
		for (key, sub) in &other.subs {
			self.subs.entry(key.clone()).or_default().merge(sub);
		}
	}

	fn compacts(&self) -> bool {
		A::default().compacts()
	}
}

impl<K: Ord + HeapSize, A: HeapSize> HeapSize for KeyedInvertibleAccumulator<K, A> {
	fn heap_size(&self) -> usize {
		self.subs.heap_size()
	}
}

#[cfg(test)]
mod tests;
