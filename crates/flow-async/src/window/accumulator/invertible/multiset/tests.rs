// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::operator::state::{OperatorState, decode};

use super::*;
use crate::window::accumulator::{
	WindowAccumulator,
	invertible::ordf64::OrdF64,
	tests::{assert_add_remove_is_inverse, assert_order_independent, of64},
};

#[operator_state]
#[derive(Clone, Debug, Default)]
struct MinAccumulator {
	values: Multiset<OrdF64>,
}

impl HeapSize for MinAccumulator {
	fn heap_size(&self) -> usize {
		0
	}
}

impl WindowAccumulator for MinAccumulator {
	type Contributions = Vec<OrdF64>;
	type Output = OrdF64;

	fn add(&mut self, contributions: &[OrdF64]) {
		for contribution in contributions {
			self.values.add(*contribution);
		}
	}

	fn remove(&mut self, contributions: &[OrdF64]) {
		for contribution in contributions {
			self.values.remove(contribution);
		}
	}

	fn finalize(&self) -> Option<OrdF64> {
		self.values.min().copied()
	}
}

#[test]
fn minimum_add_remove_is_inverse_even_when_probe_is_new_minimum() {
	assert_add_remove_is_inverse::<MinAccumulator>(&[of64(5.0), of64(8.0), of64(6.0)], of64(1.0));
}

#[test]
fn minimum_add_remove_is_inverse_for_duplicate_value() {
	assert_add_remove_is_inverse::<MinAccumulator>(&[of64(5.0), of64(5.0), of64(8.0)], of64(5.0));
}

#[test]
fn minimum_is_order_independent() {
	assert_order_independent::<MinAccumulator>(&[of64(3.0), of64(1.0), of64(4.0), of64(1.0), of64(5.0)]);
}

#[test]
fn multiset_min_max_distinct_total() {
	let mut ms: Multiset<u64> = Multiset::default();
	for v in [5u64, 1, 5, 9, 1] {
		ms.add(v);
	}
	assert_eq!(ms.min(), Some(&1));
	assert_eq!(ms.max(), Some(&9));
	assert_eq!(ms.distinct(), 3);
	assert_eq!(ms.total(), 5);

	ms.remove(&1);
	assert_eq!(ms.min(), Some(&1), "one occurrence of 1 remains");
	assert_eq!(ms.distinct(), 3);
	ms.remove(&1);
	assert_eq!(ms.min(), Some(&5), "last occurrence of 1 removed, min rises");
	assert_eq!(ms.distinct(), 2);
}

#[test]
fn multiset_merge_then_unmerge_restores_the_original() {
	let mut base: Multiset<u64> = Multiset::default();
	for v in [1u64, 2, 2, 5] {
		base.add(v);
	}
	let before = base.clone();
	let mut other: Multiset<u64> = Multiset::default();
	for v in [2u64, 7] {
		other.add(v);
	}

	base.merge(&other);
	assert_eq!(base.total(), 6);
	assert_eq!(base.max(), Some(&7));

	base.unmerge(&other);
	assert_eq!(base, before, "unmerge must undo merge exactly");
}

#[test]
fn multiset_unmerge_of_more_than_was_merged_clamps_without_desyncing_the_total() {
	let mut base: Multiset<u64> = Multiset::default();
	base.add(1);
	base.add(1);
	let mut other: Multiset<u64> = Multiset::default();
	for _ in 0..3 {
		other.add(1);
	}

	base.unmerge(&other);
	assert_eq!(base.total(), 0);
	assert_eq!(base.distinct(), 0, "total and counts must never disagree");
	assert!(base.is_empty());
}

#[test]
fn multiset_roundtrip() {
	let mut ms: Multiset<OrdF64> = Multiset::default();
	ms.add(of64(1.0));
	ms.add(of64(1.0));
	ms.add(of64(2.0));
	let bytes = ms.encode_state().expect("encode");
	let restored: Multiset<OrdF64> = decode(&bytes).expect("decode");
	assert_eq!(restored, ms);
	assert_eq!(restored.min(), Some(&of64(1.0)));
	assert_eq!(restored.total(), 3);
}
