// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, slice::Iter};

use reifydb_model::{
	key::typed::{DenseKey, Edge, Key},
	metrics::heap::HeapSize,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Interval<K> {
	pub start: Edge<K>,
	pub end: Edge<K>,
}

impl<K: Key> Interval<K> {
	pub fn new(start: Edge<K>, end: Edge<K>) -> Self {
		Self {
			start,
			end,
		}
	}

	pub fn contains(&self, key: &K) -> bool {
		self.start.admits(key) && self.end.covers(key)
	}

	pub fn is_empty(&self) -> bool {
		self.start >= self.end
	}
}

pub struct Intervals<'set, K> {
	intervals: Iter<'set, (Edge<K>, Edge<K>)>,
}

impl<K: DenseKey> CoverageSet<K> {
	pub fn shrink_key(&mut self, key: &K) {
		self.shrink_range(&Edge::Key(key.clone()), &Edge::just_past(key));
	}
}

impl<K: Key> CoverageSet<K> {
	pub fn shrink_range(&mut self, start: &Edge<K>, end: &Edge<K>) {
		if start >= end {
			return;
		}
		let (lo, hi) = self.span_touching(start, end);
		let removed: Vec<(Edge<K>, Edge<K>)> = self.intervals.drain(lo..hi).collect();
		let mut kept = Vec::new();
		for (old_start, old_end) in removed {
			if old_start < *start {
				kept.push((old_start, start.clone()));
			}
			if *end < old_end {
				kept.push((end.clone(), old_end));
			}
		}
		self.intervals.splice(lo..lo, kept);
		self.recount();
	}
}

#[derive(Clone, Debug)]
pub struct CoverageSet<K> {
	intervals: Vec<(Edge<K>, Edge<K>)>,
	last_used: u64,
	bytes: u64,
}

impl<K: Key> Default for CoverageSet<K> {
	fn default() -> Self {
		Self {
			intervals: Vec::new(),
			last_used: 0,
			bytes: 0,
		}
	}
}

impl<K: Key> CoverageSet<K> {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn touch(&mut self, clock: u64) {
		self.last_used = clock;
	}

	pub fn last_used(&self) -> u64 {
		self.last_used
	}

	fn entry_bytes(start: &Edge<K>, end: &Edge<K>) -> u64 {
		let per_entry = 2 * mem::size_of::<Edge<K>>();
		(per_entry + start.heap_size() + end.heap_size()) as u64
	}

	fn recount(&mut self) {
		self.bytes = self.intervals.iter().map(|(start, end)| Self::entry_bytes(start, end)).sum();
	}

	fn upper_bound(&self, key: &K) -> usize {
		self.intervals.partition_point(|(start, _)| start.admits(key))
	}

	fn upper_bound_edge(&self, edge: &Edge<K>) -> usize {
		self.intervals.partition_point(|(start, _)| start <= edge)
	}

	fn span_touching(&self, start: &Edge<K>, end: &Edge<K>) -> (usize, usize) {
		let at = self.upper_bound_edge(start);
		let mut lo = at;
		if at > 0 && self.intervals[at - 1].1 > *start {
			lo = at - 1;
		}
		let mut hi = at;
		while hi < self.intervals.len() && *end > self.intervals[hi].0 {
			hi += 1;
		}
		(lo, hi)
	}

	pub fn extend(&mut self, start: Edge<K>, end: Edge<K>) {
		if start >= end {
			return;
		}

		let mut merged_start = start.clone();
		let mut merged_end = end;
		let at = self.upper_bound_edge(&start);
		let mut lo = at;

		if at > 0 {
			let (left_start, left_end) = &self.intervals[at - 1];
			if *left_end >= start {
				merged_start = left_start.clone();
				merged_end = merged_end.max(left_end.clone());
				lo = at - 1;
			}
		}

		let mut hi = at;
		while hi < self.intervals.len() {
			let (next_start, next_end) = &self.intervals[hi];
			if merged_end < *next_start {
				break;
			}
			merged_end = merged_end.max(next_end.clone());
			hi += 1;
		}

		self.intervals.splice(lo..hi, [(merged_start, merged_end)]);
		self.recount();
	}

	pub fn drop_overlapping(&mut self, start: &Edge<K>, end: &Edge<K>) {
		if start >= end {
			return;
		}
		let (lo, hi) = self.span_touching(start, end);
		self.intervals.drain(lo..hi);
		self.recount();
	}

	pub fn contains(&self, key: &K) -> bool {
		self.covering(key).is_some()
	}

	pub fn contains_edge(&self, edge: &Edge<K>) -> bool {
		self.covering_edge(edge).is_some()
	}

	pub fn covering_edge(&self, edge: &Edge<K>) -> Option<Interval<K>> {
		let at = self.upper_bound_edge(edge);
		if at == 0 {
			return None;
		}
		let (start, end) = &self.intervals[at - 1];
		if *end > *edge {
			Some(Interval::new(start.clone(), end.clone()))
		} else {
			None
		}
	}

	pub fn covering(&self, key: &K) -> Option<Interval<K>> {
		let at = self.upper_bound(key);
		if at == 0 {
			return None;
		}
		let (start, end) = &self.intervals[at - 1];
		if end.covers(key) {
			Some(Interval::new(start.clone(), end.clone()))
		} else {
			None
		}
	}

	pub fn overlapping(&self, lo: &Edge<K>, hi: &Edge<K>) -> Vec<Interval<K>> {
		let mut clipped = Vec::new();
		if lo >= hi {
			return clipped;
		}

		let at = self.upper_bound_edge(lo);
		if at > 0 {
			let (_, end) = &self.intervals[at - 1];
			if *end > *lo {
				clipped.push(Interval::new(lo.clone(), end.clone().min(hi.clone())));
			}
		}

		for (start, end) in &self.intervals[at..] {
			if *hi <= *start {
				break;
			}
			clipped.push(Interval::new(start.clone(), end.clone().min(hi.clone())));
		}

		clipped
	}

	pub fn count_overlapping(&self, lo: &Edge<K>, hi: &Edge<K>) -> usize {
		if lo >= hi {
			return 0;
		}
		let at = self.upper_bound_edge(lo);
		let straddling = usize::from(at > 0 && self.intervals[at - 1].1 > *lo);
		straddling + self.intervals.partition_point(|(start, _)| start < hi) - at
	}

	pub fn gaps(&self, lo: &Edge<K>, hi: &Edge<K>) -> Vec<Interval<K>> {
		let mut holes = Vec::new();
		if lo >= hi {
			return holes;
		}

		let mut cursor = lo.clone();
		for covered in self.overlapping(lo, hi) {
			if cursor < covered.start {
				holes.push(Interval::new(cursor, covered.start.clone()));
			}
			cursor = covered.end.clone();
		}

		if cursor < *hi {
			holes.push(Interval::new(cursor, hi.clone()));
		}

		holes
	}

	pub fn iter(&self) -> Intervals<'_, K> {
		Intervals {
			intervals: self.intervals.iter(),
		}
	}

	pub fn bytes(&self) -> u64 {
		self.bytes
	}

	pub fn len(&self) -> usize {
		self.intervals.len()
	}

	pub fn is_empty(&self) -> bool {
		self.intervals.is_empty()
	}

	pub fn clear(&mut self) {
		self.intervals.clear();
		self.bytes = 0;
	}
}

impl<K> Iterator for Intervals<'_, K>
where
	K: Key,
{
	type Item = Interval<K>;

	fn next(&mut self) -> Option<Interval<K>> {
		self.intervals.next().map(|(start, end)| Interval::new(start.clone(), end.clone()))
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.intervals.size_hint()
	}
}

#[cfg(test)]
mod tests;
