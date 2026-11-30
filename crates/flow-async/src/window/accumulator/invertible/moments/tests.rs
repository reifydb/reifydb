// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::operator::state::{OperatorState, decode};
use reifydb_macro::operator_state;

use super::*;
use crate::window::accumulator::testkit::{assert_add_remove_is_inverse, assert_order_independent};

#[operator_state]
#[derive(Clone, Debug, Default)]
struct SumAccumulator {
	moments: Moments,
}

impl HeapSize for SumAccumulator {
	fn heap_size(&self) -> usize {
		0
	}
}

impl WindowAccumulator for SumAccumulator {
	type Contributions = Vec<f64>;
	type Output = f64;

	fn add(&mut self, contributions: &[f64]) {
		for contribution in contributions {
			self.moments.add(*contribution);
		}
	}

	fn remove(&mut self, contributions: &[f64]) {
		for contribution in contributions {
			self.moments.remove(*contribution);
		}
	}

	fn finalize(&self) -> Option<f64> {
		(!self.moments.is_empty()).then(|| self.moments.sum())
	}
}

#[test]
fn sum_add_remove_is_inverse() {
	assert_add_remove_is_inverse::<SumAccumulator>(&[1.0, 2.0, 3.0], 7.0);
}

#[test]
fn sum_is_order_independent() {
	assert_order_independent::<SumAccumulator>(&[1.0, 2.0, 4.0, 8.0]);
}

#[test]
fn moments_drains_to_exact_zero() {
	let mut m = Moments::default();
	m.add(0.1);
	m.add(0.2);
	m.remove(0.1);
	m.remove(0.2);
	assert_eq!(m.count(), 0);
	assert_eq!(m.sum(), 0.0, "fully drained accumulator resets sum to exact zero");
	assert!(m.is_empty());
}

#[test]
fn moments_count_and_sum() {
	let mut m = Moments::default();
	for x in [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0] {
		m.add(x);
	}
	assert_eq!(m.count(), 8);
	assert_eq!(m.sum(), 40.0);
}

#[test]
fn moments_lone_survivor_of_large_values_keeps_its_exact_sum() {
	let mut m = Moments::default();
	m.add(1.0e8);
	m.add(1.0e8 + 1.0);
	m.add(1.0e8 + 2.0);
	m.remove(1.0e8 + 1.0);
	m.remove(1.0e8 + 2.0);

	assert_eq!(m.count(), 1);
	assert_eq!(m.sum(), 1.0e8);
}

#[test]
fn merge_equals_adding_every_contribution() {
	let mut first = Moments::default();
	let mut second = Moments::default();
	let mut whole = Moments::default();
	for x in [1.5, 2.5, 4.0] {
		first.add(x);
		whole.add(x);
	}
	for x in [10.0, 0.25] {
		second.add(x);
		whole.add(x);
	}

	first.merge(&second);

	assert_eq!(first, whole);
	assert_eq!(first.count(), 5);
	assert_eq!(second.count(), 2, "the merged-in accumulator must be left untouched");
}

#[test]
fn merge_with_an_empty_side_is_the_identity() {
	let mut filled = Moments::default();
	filled.add(3.0);
	filled.add(4.0);
	let before = filled;

	filled.merge(&Moments::default());
	assert_eq!(filled, before, "merging an empty pane must not change the fold");

	let mut empty = Moments::default();
	empty.merge(&before);
	assert_eq!(empty, before, "merging into an empty fold must copy the pane");
}

#[test]
fn merged_moments_can_still_be_retracted() {
	let mut folded = Moments::default();
	folded.add(2.0);
	let mut pane = Moments::default();
	pane.add(3.0);
	pane.add(5.0);
	folded.merge(&pane);

	folded.remove(3.0);
	folded.remove(5.0);

	assert_eq!(folded.count(), 1);
	assert_eq!(folded.sum(), 2.0);
}

#[test]
fn moments_roundtrip() {
	let mut m = Moments::default();
	m.add(1.5);
	m.add(2.5);
	let bytes = m.encode_state().expect("encode");
	let restored: Moments = decode(&bytes).expect("decode");
	assert_eq!(restored, m);
}
