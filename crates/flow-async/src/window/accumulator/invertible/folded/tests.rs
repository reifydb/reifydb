// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_codec::row::operator::state::decode;

use super::*;
use crate::window::accumulator::CountedAccumulator;

#[operator_state]
#[derive(Debug, Clone, Default, PartialEq)]
struct PaneSum {
	n: u64,
	total: i64,
}

impl PaneSum {
	fn is_empty(&self) -> bool {
		self.n == 0
	}
}

impl HeapSize for PaneSum {
	fn heap_size(&self) -> usize {
		0
	}
}

impl WindowAccumulator for PaneSum {
	type Contributions = Vec<i64>;
	type Output = (u64, i64);

	fn add(&mut self, contributions: &[i64]) {
		for contribution in contributions {
			self.n += 1;
			self.total += contribution;
		}
	}

	fn remove(&mut self, contributions: &[i64]) {
		for contribution in contributions {
			self.n -= 1;
			self.total -= contribution;
		}
	}

	fn finalize(&self) -> Option<(u64, i64)> {
		(self.n > 0).then_some((self.n, self.total))
	}
}

#[operator_state]
#[derive(Debug, Clone, Default, PartialEq)]
struct Trace {
	panes: Vec<(u64, i64)>,
}

impl Fold<(u64, i64)> for Trace {
	fn fold(&mut self, value: &(u64, i64)) {
		self.panes.push(*value);
	}

	fn append(&mut self, newer: &Self) {
		self.panes.extend_from_slice(&newer.panes);
	}

	fn is_empty(&self) -> bool {
		self.panes.is_empty()
	}
}

impl HeapSize for Trace {
	fn heap_size(&self) -> usize {
		0
	}
}

type Acc = FoldedAccumulator<PaneSum, Trace>;

fn pane_of(values: &[i64], compact: bool) -> Acc {
	let mut pane = Acc::default();
	for value in values {
		pane.add(from_ref(value));
	}
	if compact {
		pane.compact();
	}
	pane
}

fn counted_pane_of(values: &[i64], compact: bool) -> CountedAccumulator<Acc> {
	let mut pane = CountedAccumulator::new(Acc::default());
	for value in values {
		pane.add(from_ref(value));
	}
	if compact {
		pane.compact();
	}
	pane
}

#[test]
fn every_pane_split_and_compaction_folds_each_pane_once_in_order() {
	let panes: [&[i64]; 5] = [&[3, 4], &[10], &[1, 1, 1], &[7], &[-2, 5]];
	let expected: Vec<(u64, i64)> = panes.iter().map(|p| (p.len() as u64, p.iter().sum())).collect();
	for compacted in 0..(1u32 << panes.len()) {
		for first in 0..panes.len() {
			let mut merged = pane_of(panes[first], compacted & (1 << first) != 0);
			let mut prefix = Acc::default();
			for (p, values) in panes.iter().enumerate().take(first) {
				prefix.merge(&pane_of(values, compacted & (1 << p) != 0));
			}
			for (p, values) in panes.iter().enumerate().skip(first + 1) {
				merged.merge(&pane_of(values, compacted & (1 << p) != 0));
			}
			prefix.merge(&merged);
			assert_eq!(
				prefix.finalize().map(|t| t.panes),
				Some(expected.clone()),
				"compacted={compacted:b} first={first}"
			);
		}
	}
}

#[test]
fn a_compacted_pane_is_not_empty_and_holds_no_open_part() {
	let pane = counted_pane_of(&[1, 2], true);
	assert!(!pane.is_empty());
	assert!(pane.inner().open.is_empty());
	assert_eq!(pane.finalize().map(|t| t.panes), Some(vec![(2, 3)]));
}

#[test]
fn a_retraction_in_the_open_pane_is_undone_before_it_folds() {
	let mut pane = pane_of(&[5, 6], false);
	pane.remove(&[6]);
	assert_eq!(pane.finalize().map(|t| t.panes), Some(vec![(1, 5)]));
	pane.remove(&[5]);
	assert_eq!(pane.finalize(), None);
}

#[test]
fn merging_an_empty_accumulator_folds_nothing() {
	let mut merged = pane_of(&[4], false);
	merged.merge(&Acc::default());
	assert_eq!(merged.finalize().map(|t| t.panes), Some(vec![(1, 4)]));
	let mut empty = CountedAccumulator::new(Acc::default());
	empty.compact();
	assert!(empty.is_empty());
}

#[test]
fn a_compacted_accumulator_roundtrips() {
	let mut accumulator = pane_of(&[1, 2], true);
	accumulator.add(&[9]);
	let bytes = accumulator.encode_state().expect("encode");
	let restored: Acc = decode(&bytes).expect("decode");
	assert_eq!(restored, accumulator);
}
