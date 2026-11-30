// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_core::metrics::heap::HeapSize;
use reifydb_macro::operator_state;
use reifydb_value::error::ValueError;

use super::{DabaPanes, DabaQueue, Merge};
use crate::window::accumulator::{MergeAccumulator, WindowAccumulator};

#[operator_state]
#[derive(Clone, Debug, Default, PartialEq)]
struct Trail {
	panes: Vec<u64>,
	max: Option<i64>,
	min: Option<i64>,
	first: Option<i64>,
	last: Option<i64>,
	sum: i64,
	raw: Vec<i64>,
}

impl HeapSize for Trail {
	fn heap_size(&self) -> usize {
		self.panes.capacity() * 8
	}
}

impl Trail {
	fn of(pane: u64, value: i64) -> Self {
		Self {
			panes: vec![pane],
			max: Some(value),
			min: Some(value),
			first: Some(value),
			last: Some(value),
			sum: value,
			raw: vec![value],
		}
	}

	fn is_empty(&self) -> bool {
		self.panes.is_empty()
	}
}

impl WindowAccumulator for Trail {
	type Contributions = Vec<(u64, i64)>;
	type Output = Trail;

	fn add(&mut self, contributions: &[(u64, i64)]) {
		for contribution in contributions {
			self.merge(&Trail::of(contribution.0, contribution.1));
		}
	}

	fn remove(&mut self, contributions: &[(u64, i64)]) {
		for _contribution in contributions {
			unreachable!("the queue never retracts")
		}
	}

	fn finalize(&self) -> Option<Trail> {
		(!self.is_empty()).then(|| self.clone())
	}
}

impl MergeAccumulator for Trail {
	fn merge(&mut self, other: &Self) {
		if other.is_empty() {
			return;
		}
		if self.is_empty() {
			*self = other.clone();
			return;
		}
		self.panes.extend_from_slice(&other.panes);
		self.max = self.max.max(other.max);
		self.min = self.min.min(other.min);
		self.last = other.last;
		self.sum += other.sum;
		self.raw.extend_from_slice(&other.raw);
	}

	fn compact(&mut self) {
		self.raw.clear();
	}
}

#[derive(Default)]
struct Panes {
	rows: BTreeMap<u64, (Trail, Option<Trail>)>,
	lookups: usize,
	reads: usize,
}

impl DabaPanes<Trail> for Panes {
	fn value(&mut self, merge: Merge<Trail>, pane: u64) -> Result<Trail, ValueError> {
		self.reads += 1;
		let mut value = self.rows.get(&pane).expect("value of a missing pane").0.clone();
		(merge.compact)(&mut value);
		Ok(value)
	}

	fn partial(&mut self, pane: u64) -> Result<Trail, ValueError> {
		self.reads += 1;
		Ok(self.rows.get(&pane).and_then(|row| row.1.clone()).expect("partial of a pane never converted"))
	}

	fn set_partial(&mut self, merge: Merge<Trail>, pane: u64, partial: Trail) -> Result<(), ValueError> {
		let row = self.rows.get_mut(&pane).expect("partial set on a missing pane");
		(merge.compact)(&mut row.0);
		row.1 = Some(partial);
		Ok(())
	}

	fn last_below(&mut self, from: u64, below: u64) -> Result<Option<u64>, ValueError> {
		self.lookups += 1;
		Ok(self.rows.range(from..below).next_back().map(|(pane, _)| *pane))
	}
}

struct Lcg(u64);

impl Lcg {
	fn below(&mut self, bound: u64) -> u64 {
		self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
		(self.0 >> 33) % bound
	}
}

fn compacted(mut trail: Trail) -> Trail {
	trail.compact();
	trail
}

fn oracle(window: &BTreeMap<u64, i64>) -> Option<Trail> {
	let mut total: Option<Trail> = None;
	for (pane, value) in window {
		let one = Trail::of(*pane, *value);
		total = Some(match total {
			Some(mut t) => {
				t.merge(&one);
				t
			}
			None => one,
		});
	}
	total.map(compacted)
}

fn run(seed: u64, operations: usize, push_percent: u64) {
	let mut rng = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
	let mut queue: DabaQueue<Trail> = DabaQueue::default();
	let mut panes = Panes::default();
	let mut window: BTreeMap<u64, i64> = BTreeMap::new();
	let mut next = 0u64;
	for op in 0..operations {
		let before = (panes.lookups, panes.reads);
		if window.is_empty() || rng.below(100) < push_percent {
			next += 1 + rng.below(3);
			let value = rng.below(100) as i64 - 50;
			let one = Trail::of(next, value);
			panes.rows.insert(next, (one.clone(), None));
			window.insert(next, value);
			queue.push(Merge::of(), &mut panes, next, &compacted(one)).unwrap();
		} else {
			let (front, _) = window.pop_first().unwrap();
			panes.rows.remove(&front);
			queue.pop(Merge::of(), &mut panes).unwrap();
		}

		assert!(
			panes.lookups - before.0 <= 2 && panes.reads - before.1 <= 4,
			"seed {seed} op {op}: one operation did {} lookups and {} reads",
			panes.lookups - before.0,
			panes.reads - before.1
		);
		assert_eq!(queue.len(), window.len() as u64, "seed {seed} op {op}: queue length drifted");
		for (pane, (value, partial)) in &panes.rows {
			if let Some(partial) = partial {
				assert!(
					value.raw.is_empty() && partial.raw.is_empty(),
					"seed {seed} op {op}: pane {pane} holds a partial next to raw samples"
				);
			}
		}
		let front = window.keys().next().copied();
		assert_eq!(
			queue.query(Merge::of(), &mut panes, front).unwrap(),
			oracle(&window),
			"seed {seed} op {op}: queue aggregate differs from folding the window oldest first"
		);
	}
}

#[test]
fn the_queue_matches_a_brute_force_fold_under_mixed_pushes_and_pops() {
	for seed in 0..200 {
		run(seed, 400, 55);
	}
}

#[test]
fn the_queue_matches_a_brute_force_fold_when_pops_dominate() {
	for seed in 0..200 {
		run(1_000 + seed, 400, 35);
	}
}

#[test]
fn a_growing_queue_keeps_bounded_work_per_push() {
	run(7, 5_000, 100);
}

#[test]
fn an_emptied_queue_answers_none_and_accepts_new_pushes() {
	let mut queue: DabaQueue<Trail> = DabaQueue::default();
	let mut panes = Panes::default();
	for pane in [1u64, 2, 3] {
		let one = Trail::of(pane, pane as i64);
		panes.rows.insert(pane, (one.clone(), None));
		queue.push(Merge::of(), &mut panes, pane, &compacted(one)).unwrap();
	}
	for pane in [1u64, 2, 3] {
		panes.rows.remove(&pane);
		queue.pop(Merge::of(), &mut panes).unwrap();
	}
	assert!(queue.is_empty());
	assert_eq!(queue.query(Merge::of(), &mut panes, None).unwrap(), None);
	let one = Trail::of(9, 4);
	panes.rows.insert(9, (one.clone(), None));
	queue.push(Merge::of(), &mut panes, 9, &compacted(one)).unwrap();
	assert_eq!(queue.query(Merge::of(), &mut panes, Some(9)).unwrap(), Some(compacted(Trail::of(9, 4))));
}
