// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_codec::row::operator::state::decode;

use super::*;
use crate::window::accumulator::CountedAccumulator;

#[operator_state]
#[derive(Debug, Clone, Default, PartialEq)]
struct Trace {
	pushed: Vec<(u64, i64)>,
}

impl Summary<u64, i64> for Trace {
	fn push(&mut self, key: &u64, value: &i64) {
		self.pushed.push((*key, *value));
	}

	fn append(&mut self, newer: &Self) {
		self.pushed.extend_from_slice(&newer.pushed);
	}

	fn is_empty(&self) -> bool {
		self.pushed.is_empty()
	}
}

impl HeapSize for Trace {
	fn heap_size(&self) -> usize {
		0
	}
}

type Acc = ImmutableAccumulator<u64, i64, Trace>;

fn bars(n: u64) -> Vec<(u64, i64)> {
	(0..n).map(|k| (k, k as i64 * 7 - 3)).collect()
}

fn pane_of(bars: &[(u64, i64)], compact: bool) -> Acc {
	let mut pane = Acc::default();
	for bar in bars {
		pane.add(from_ref(bar));
	}
	if compact {
		pane.compact();
	}
	pane
}

fn counted_pane_of(bars: &[(u64, i64)], compact: bool) -> CountedAccumulator<Acc> {
	let mut pane = CountedAccumulator::new(Acc::default());
	for bar in bars {
		pane.add(from_ref(bar));
	}
	if compact {
		pane.compact();
	}
	pane
}

#[test]
fn every_pane_split_and_compaction_pushes_each_bar_once_in_key_order() {
	for n in 0..=6u64 {
		let all = bars(n);
		let cuts = n.saturating_sub(1);
		for split in 0..(1u32 << cuts) {
			let mut panes: Vec<Vec<(u64, i64)>> = vec![Vec::new()];
			for (i, bar) in all.iter().enumerate() {
				if i > 0 && split & (1 << (i - 1)) != 0 {
					panes.push(Vec::new());
				}
				panes.last_mut().unwrap().push(*bar);
			}
			for compacted in 0..(1u32 << panes.len()) {
				let mut merged: Option<Acc> = None;
				for (p, pane) in panes.iter().enumerate() {
					let pane = pane_of(pane, compacted & (1 << p) != 0);
					merged = Some(match merged {
						Some(mut older) => {
							older.merge(&pane);
							older
						}
						None => pane,
					});
				}
				let expected = (n > 0).then(|| Trace {
					pushed: all.clone(),
				});
				assert_eq!(
					merged.and_then(|m| m.finalize()),
					expected,
					"n={n} split={split:b} compacted={compacted:b}"
				);
			}
		}
	}
}

#[test]
fn a_compacted_pane_is_not_empty() {
	let pane = counted_pane_of(&bars(3), true);
	assert!(!pane.is_empty());
	assert_eq!(pane.finalize().map(|t| t.pushed.len()), Some(3));
}

#[test]
fn a_compacted_pane_holds_no_raw_bars() {
	let pane = pane_of(&bars(4), true);
	assert!(pane.open.is_empty(), "compact left {} raw bars", pane.open.len());
}

#[test]
fn an_empty_accumulator_finalizes_to_none() {
	let mut accumulator = CountedAccumulator::new(Acc::default());
	assert!(accumulator.is_empty());
	assert_eq!(accumulator.finalize(), None);
	accumulator.compact();
	assert!(accumulator.is_empty());
}

#[test]
fn an_open_bar_written_twice_keeps_the_last_value() {
	let mut accumulator = Acc::default();
	accumulator.add(&[(1, 10)]);
	accumulator.add(&[(1, 99)]);
	assert_eq!(accumulator.finalize().map(|t| t.pushed), Some(vec![(1, 99)]));
}

#[test]
fn removing_a_superseded_value_keeps_the_current_one() {
	let mut accumulator = Acc::default();
	accumulator.add(&[(1, 10)]);
	accumulator.add(&[(1, 99)]);
	accumulator.remove(&[(1, 10)]);
	assert_eq!(accumulator.finalize().map(|t| t.pushed), Some(vec![(1, 99)]));
	accumulator.remove(&[(1, 99)]);
	assert_eq!(accumulator.finalize(), None);
}

#[test]
fn a_compacted_accumulator_roundtrips() {
	let mut accumulator = pane_of(&bars(2), true);
	accumulator.add(&[(5, 50)]);
	let bytes = accumulator.encode_state().expect("encode");
	let restored: Acc = decode(&bytes).expect("decode");
	assert_eq!(restored, accumulator);
}
