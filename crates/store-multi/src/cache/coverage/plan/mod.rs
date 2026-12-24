// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod gap_guard;

use gap_guard::GapGuard;
use reifydb_model::key::typed::{Edge, Key};

use crate::cache::coverage::interval::{CoverageSet, Interval};

const HISTOGRAM_SLOTS: usize = 8;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Segment<K> {
	Resident(Interval<K>),
	Gap {
		interval: Interval<K>,
		exempt: bool,
	},
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanPlan<K> {
	pub segments: Vec<Segment<K>>,
	pub gaps: usize,
	pub exempted: usize,
	pub degraded: bool,
}

impl<K: Key> ScanPlan<K> {
	pub fn full(interval: Interval<K>) -> Self {
		Self {
			segments: vec![Segment::Gap {
				interval,
				exempt: false,
			}],
			gaps: 1,
			exempted: 0,
			degraded: true,
		}
	}

	fn empty() -> Self {
		Self {
			segments: Vec::new(),
			gaps: 0,
			exempted: 0,
			degraded: false,
		}
	}
}

pub fn plan<K, F>(coverage: &CoverageSet<K>, lo: Edge<K>, hi: Edge<K>, guard: GapGuard, exempt: F) -> ScanPlan<K>
where
	K: Key,
	F: Fn(&Interval<K>) -> bool,
{
	if lo >= hi {
		return ScanPlan::empty();
	}

	let resident = coverage.overlapping(&lo, &hi);
	let holes = coverage.gaps(&lo, &hi);

	let mut segments = Vec::with_capacity(resident.len() + holes.len());
	let mut gaps = 0;
	let mut exempt_gaps = 0;

	let mut resident = resident.into_iter().peekable();
	let mut holes = holes.into_iter().peekable();

	loop {
		let resident_first = match (resident.peek(), holes.peek()) {
			(Some(left), Some(right)) => left.start <= right.start,
			(Some(_), None) => true,
			(None, Some(_)) => false,
			(None, None) => break,
		};

		if resident_first {
			match resident.next() {
				Some(interval) => segments.push(Segment::Resident(interval)),
				None => break,
			}
		} else {
			match holes.next() {
				Some(interval) => {
					let exempt = exempt(&interval);
					gaps += 1;
					if exempt {
						exempt_gaps += 1;
					}
					segments.push(Segment::Gap {
						interval,
						exempt,
					});
				}
				None => break,
			}
		}
	}

	if gaps - exempt_gaps > guard.gaps() {
		return ScanPlan::full(Interval::new(lo, hi));
	}

	ScanPlan {
		segments,
		gaps,
		exempted: exempt_gaps,
		degraded: false,
	}
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GapHistogram {
	slots: [u64; HISTOGRAM_SLOTS],
	scans: u64,
	degraded: u64,
}

impl GapHistogram {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn record<K: Key>(&mut self, plan: &ScanPlan<K>) {
		let count = plan.gaps - plan.exempted;
		let bounds = Self::bounds();
		let slot = bounds.iter().rposition(|bound| count >= *bound).unwrap_or(0);

		self.slots[slot] += 1;
		self.scans += 1;
		if plan.degraded {
			self.degraded += 1;
		}
	}

	pub fn merge(&mut self, other: &GapHistogram) {
		for (slot, count) in self.slots.iter_mut().zip(other.slots.iter()) {
			*slot += *count;
		}
		self.scans += other.scans;
		self.degraded += other.degraded;
	}

	pub fn bounds() -> [usize; HISTOGRAM_SLOTS] {
		[0, 1, 2, 3, 4, 5, 9, 17]
	}

	pub fn slots(&self) -> [u64; HISTOGRAM_SLOTS] {
		self.slots
	}

	pub fn scans(&self) -> u64 {
		self.scans
	}

	pub fn degraded(&self) -> u64 {
		self.degraded
	}

	pub fn median(&self) -> Option<usize> {
		if self.scans == 0 {
			return None;
		}

		let half = self.scans.div_ceil(2);
		let bounds = Self::bounds();
		let mut seen = 0;

		for (slot, count) in self.slots.iter().enumerate() {
			seen += *count;
			if seen >= half {
				return Some(bounds[slot]);
			}
		}

		None
	}
}

#[cfg(test)]
mod tests;
