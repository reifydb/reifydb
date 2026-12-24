// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_model::key::typed::{Edge, range::KeyRange};

use crate::cache::{
	coverage::{
		interval::{CoverageSet, Interval},
		plan::{Segment, plan},
	},
	range::{RangeDomain, RangeScan, RangeTier, head::advance_to_head},
};

mod materialize;
mod serve;

const EMPTY_RUN_LIMIT: usize = 16;

enum PartitionAction {
	Claim(usize, usize),
	Materialize,
}

impl<D: RangeDomain> RangeScan<D> {
	pub fn segments(&self) -> &[Segment<D::Key>] {
		&self.segments
	}

	pub fn gaps(&self) -> usize {
		self.gaps
	}

	pub fn degraded(&self) -> bool {
		self.degraded
	}

	pub fn dimension(&self) -> D::Dimension {
		self.dimension
	}

	pub fn advanced(&self) -> bool {
		self.advanced
	}
}

impl<D: RangeDomain> RangeTier<D> {
	pub fn plan_scan(&self, dimension: D::Dimension, range: &KeyRange<D::Key>) -> Option<RangeScan<D>> {
		self.plan_scan_within(dimension, None, range)
	}

	pub fn plan_scan_in(
		&self,
		dimension: D::Dimension,
		partition: D::Partition,
		range: &KeyRange<D::Key>,
	) -> Option<RangeScan<D>> {
		self.plan_scan_within(dimension, Some(partition), range)
	}

	fn plan_scan_within(
		&self,
		dimension: D::Dimension,
		confined: Option<D::Partition>,
		range: &KeyRange<D::Key>,
	) -> Option<RangeScan<D>> {
		let lo = match range.start.as_ref() {
			Bound::Included(key) => Edge::Key(key.clone()),
			Bound::Excluded(key) => D::just_past(key),
			Bound::Unbounded => return None,
		};
		let hi = match range.end.as_ref() {
			Bound::Included(key) => D::just_past(key),
			Bound::Excluded(key) => Edge::Key(key.clone()),
			Bound::Unbounded => Edge::Top,
		};

		let (lo, head, planned, held, retractions, advanced) = {
			let coverage = self.coverage().read();
			let anchor = lo.clone();
			let lo = advance_to_head::<D>(&coverage, dimension, lo, &hi);
			let advanced = lo != anchor;
			let head = match confined {
				Some(partition) => partition,
				None => D::partition(dimension, &lo.anchor()?),
			};
			let (_, head_end) = D::span(&head);
			if hi <= head_end && !D::caches_ranges(&head) {
				return None;
			}
			let vacant = CoverageSet::new();
			let claims = coverage.set(dimension).unwrap_or(&vacant);
			let planned = plan(claims, lo.clone(), hi.clone(), self.gap_guard(), |gap| {
				exempt_gap::<D>(dimension, confined, gap)
			});
			let held = claims.contains_edge(&lo);
			(lo, head, planned, held, self.retractions(), advanced)
		};

		let mut pieces = Vec::with_capacity(planned.segments.len().max(1));
		if planned.segments.is_empty() {
			let interval = Interval::new(lo, hi);
			pieces.push((
				if held {
					Segment::Resident(interval)
				} else {
					Segment::Gap {
						interval,
						exempt: !D::caches_ranges(&head),
					}
				},
				Some(head),
			));
		}
		for segment in &planned.segments {
			split_at_partitions::<D>(dimension, confined, segment, &mut pieces);
		}
		let pieces = coalesce_gaps::<D>(pieces);
		if pieces.is_empty() {
			return Some(RangeScan {
				dimension,
				confined,
				advanced,
				segments: Vec::new(),
				gaps: planned.gaps - planned.exempted,
				degraded: planned.degraded,
				retractions,
			});
		}

		let head_shard = self.shard_index(&head);
		let mut orphaned = 0;
		let mut work = Vec::with_capacity(pieces.len());
		for (at, (segment, partition)) in pieces.iter().enumerate() {
			let tally = match segment {
				Segment::Resident(_) => Tally::Hit,
				Segment::Gap {
					exempt: true,
					..
				} => Tally::Untallied,
				Segment::Gap {
					exempt: false,
					..
				} => Tally::Miss,
			};
			match partition {
				Some(partition) => {
					work.push((self.shard_index(partition), Some(*partition), tally, at))
				}
				None => {
					if matches!(tally, Tally::Miss) {
						orphaned += 1;
					}
				}
			}
		}
		work.sort_by_key(|(index, _, _, _)| *index);
		if orphaned > 0 {
			work.push((head_shard, None, Tally::Untallied, pieces.len()));
		}

		let mut barren: Option<Vec<bool>> = None;
		let mut at = 0;
		let mut recorded = false;
		while at < work.len() {
			let index = work[at].0;
			let mut shard = self.shard(index).lock();
			if index == head_shard && !recorded {
				recorded = true;
				shard.gaps.record(&planned);
				shard.metrics.misses += orphaned;
			}
			while at < work.len() && work[at].0 == index {
				let (_, partition, tally, piece) = work[at];
				at += 1;
				let Some(partition) = partition else {
					continue;
				};
				let bucket = D::metric_bucket(&partition);
				match tally {
					Tally::Hit => {
						shard.metrics.hits += 1;
						shard.bucket_metrics[bucket].hits += 1;
					}
					Tally::Miss => {
						shard.metrics.misses += 1;
						shard.bucket_metrics[bucket].misses += 1;
					}
					Tally::Untallied => {
						shard.metrics.exempt += 1;
						shard.bucket_metrics[bucket].exempt += 1;
					}
				}
				if D::caches_ranges(&partition) {
					match shard.partitions.get_mut(&partition) {
						Some(resident) => {
							if matches!(tally, Tally::Hit) {
								resident.covered = true;
							}
						}
						None => {
							if matches!(tally, Tally::Hit) {
								barren.get_or_insert_with(|| {
									vec![false; pieces.len()]
								})[piece] = true;
							}
						}
					}
				}
			}
		}

		let pieces = match barren {
			Some(barren) if self.retractions_unchanged(retractions) => pieces
				.into_iter()
				.zip(barren)
				.filter(|(_, drop)| !drop)
				.map(|(piece, _)| piece)
				.collect(),
			_ => pieces,
		};

		Some(RangeScan {
			dimension,
			confined,
			advanced,
			segments: pieces.into_iter().map(|(segment, _)| segment).collect(),
			gaps: planned.gaps - planned.exempted,
			degraded: planned.degraded,
			retractions,
		})
	}
}

#[derive(Clone, Copy)]
enum Tally {
	Hit,
	Miss,
	Untallied,
}

fn exempt_gap<D: RangeDomain>(dimension: D::Dimension, confined: Option<D::Partition>, gap: &Interval<D::Key>) -> bool {
	let Some(at) = gap.start.anchor() else {
		return false;
	};
	let partition = confined.unwrap_or_else(|| D::partition(dimension, &at));
	if D::caches_ranges(&partition) {
		return false;
	}
	let (_, end) = D::span(&partition);
	gap.end <= end
}

type Piece<D> = (Segment<<D as RangeDomain>::Key>, Option<<D as RangeDomain>::Partition>);

fn coalesce_gaps<D: RangeDomain>(pieces: Vec<Piece<D>>) -> Vec<Piece<D>> {
	let mut out: Vec<Piece<D>> = Vec::with_capacity(pieces.len());
	for (segment, partition) in pieces {
		let Segment::Gap {
			interval,
			exempt,
		} = &segment
		else {
			out.push((segment, partition));
			continue;
		};
		let merged = match (out.last_mut(), partition) {
			(
				Some((
					Segment::Gap {
						interval: prev,
						exempt: prev_exempt,
					},
					Some(_),
				)),
				Some(_),
			) if *prev_exempt == *exempt && prev.end == interval.start => {
				prev.end = interval.end.clone();
				true
			}
			_ => false,
		};
		if !merged {
			out.push((segment, partition));
		}
	}
	out
}

fn split_at_partitions<D: RangeDomain>(
	dimension: D::Dimension,
	confined: Option<D::Partition>,
	segment: &Segment<D::Key>,
	out: &mut Vec<Piece<D>>,
) {
	let (whole, ram) = match segment {
		Segment::Resident(interval) => (interval, true),
		Segment::Gap {
			interval,
			..
		} => (interval, false),
	};

	let mut start = whole.start.clone();
	loop {
		if whole.end <= start {
			return;
		}
		let Some(at) = start.anchor() else {
			return;
		};
		let partition = confined.unwrap_or_else(|| D::partition(dimension, &at));

		let bound = if ram {
			D::span(&partition).1
		} else {
			Edge::Top
		};
		let end = bound.min(whole.end.clone());
		let piece = Interval::new(start, end.clone());
		out.push((
			if ram {
				Segment::Resident(piece)
			} else {
				Segment::Gap {
					interval: piece,
					exempt: !D::caches_ranges(&partition),
				}
			},
			Some(partition),
		));

		if end == whole.end {
			return;
		}
		start = end;
	}
}

#[cfg(test)]
mod tests;
