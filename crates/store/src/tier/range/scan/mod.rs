// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::BTreeMap,
	ops::Bound::{Excluded, Included, Unbounded},
};

use reifydb_core::key::typed::{Edge, range::KeyRange};
use reifydb_value::byte_size::ByteSize;

use crate::{
	coverage::{
		cursor::{Cursor, ServedChunk},
		entry::{Entry, PinnedCount},
		interval::{CoverageSet, Interval},
		plan::{Segment, plan},
	},
	tier::range::{
		Materialize, Partition, RangeDomain, RangeRows, RangeScan, RangeTier, Shard, entry_footprint,
		head::advance_to_head, partition_overhead,
	},
};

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

const EMPTY_RUN_LIMIT: usize = 16;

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
			Included(key) => Edge::Key(key.clone()),
			Excluded(key) => D::just_past(key),
			Unbounded => return None,
		};
		let hi = match range.end.as_ref() {
			Included(key) => D::just_past(key),
			Excluded(key) => Edge::Key(key.clone()),
			Unbounded => Edge::Top,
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

	pub fn serve(
		&self,
		scan: &RangeScan<D>,
		segment: &Interval<D::Key>,
		cursor: &mut Cursor<(), D::Key>,
		limit: usize,
	) -> ServedChunk<RangeRows<D>> {
		let start = match cursor.last_key() {
			Some(last) if segment.start.admits(last) => D::just_past(last),
			_ => segment.start.clone(),
		};
		let (Some(lower), true) = (start.lower_bound(), start < segment.end) else {
			cursor.finish();
			return ServedChunk::Served(Vec::new());
		};

		let Some(at) = segment.start.anchor() else {
			cursor.finish();
			return ServedChunk::Served(Vec::new());
		};
		let partition = scan.confined.unwrap_or_else(|| D::partition(scan.dimension, &at));
		if !D::caches_ranges(&partition) {
			return ServedChunk::Gap;
		}

		let observed = {
			let coverage = self.coverage().read();
			let Some(claims) = coverage.set(scan.dimension) else {
				return ServedChunk::Gap;
			};
			match claims.covering_edge(&start) {
				Some(claim) if claim.end >= segment.end => self.retractions(),
				_ => return ServedChunk::Gap,
			}
		};

		#[cfg(test)]
		self.fire_serve_interlock();

		let limit = limit.max(1);
		let mut rows: RangeRows<D> = Vec::new();
		let mut exhausted = true;
		{
			let mut shard = self.shard_for(&partition).lock();
			let tick = shard.next_tick;
			{
				let Shard {
					partitions,
					..
				} = &mut *shard;
				if let Some(resident) = partitions.get_mut(&partition) {
					resident.tick = tick;
					let Some(upper) = segment.end.upper_bound() else {
						cursor.finish();
						return ServedChunk::Served(Vec::new());
					};
					let span = (lower, upper);
					for (key, entry) in resident.entries.range(span) {
						let Some(row) = entry.value() else {
							continue;
						};
						if rows.len() == limit {
							exhausted = false;
							break;
						}
						rows.push((key.clone(), row.clone()));
					}
				}
			}
			shard.next_tick = tick + 1;
		}

		if !self.retractions_unchanged(observed) {
			return ServedChunk::Gap;
		}

		assert!(
			exhausted || !rows.is_empty(),
			"a chunk that does not exhaust its segment must carry a row, or the scan loop never advances"
		);

		if let Some((key, _)) = rows.last() {
			cursor.advance(key.clone());
		}
		if exhausted {
			cursor.finish();
		}
		ServedChunk::Served(rows)
	}

	pub fn materialize(
		&self,
		scan: &RangeScan<D>,
		span: &Interval<D::Key>,
		rows: &[(D::Key, D::Row)],
	) -> Materialize {
		let mut start = span.start.clone();
		let mut materialized = false;
		let mut claim: Option<Interval<D::Key>> = None;
		let mut claimed: Vec<(usize, usize)> = Vec::new();
		let mut run = 0usize;
		if !span.is_empty() {
			loop {
				let Some(at) = start.anchor() else {
					break;
				};
				let partition = scan.confined.unwrap_or_else(|| D::partition(scan.dimension, &at));
				let (_, bound) = D::span(&partition);
				let end = bound.min(span.end.clone());
				let piece = Interval::new(start.clone(), end.clone());
				if rows.iter().any(|(key, _)| piece.contains(key)) {
					run = 0;
				} else {
					if run == 0 {
						let Some(length) = Self::empty_run(scan, &start, &span.end, rows)
						else {
							if !self.flush_claims(scan, &mut claim, &mut claimed) {
								return Materialize::Refused;
							}
							let rest = Interval::new(start.clone(), span.end.clone());
							let Some((next, _)) =
								rows.iter().find(|(key, _)| rest.contains(key))
							else {
								break;
							};
							let (resume, _) = D::span(&D::partition(scan.dimension, next));
							if resume <= start {
								break;
							}
							start = resume;
							continue;
						};
						run = length;
					}
					run -= 1;
				}
				if !D::caches_ranges(&partition) || piece.is_empty() {
					if !self.flush_claims(scan, &mut claim, &mut claimed) {
						return Materialize::Refused;
					}
				} else {
					match self.classify(&piece, partition, rows) {
						PartitionAction::Claim(index, bucket) => {
							match &mut claim {
								Some(run) => run.end = piece.end.clone(),
								None => claim = Some(piece.clone()),
							}
							claimed.push((index, bucket));
							materialized = true;
						}
						PartitionAction::Materialize => {
							if !self.flush_claims(scan, &mut claim, &mut claimed) {
								return Materialize::Refused;
							}
							if !self.materialize_partition(scan, &piece, rows) {
								return Materialize::Refused;
							}
							materialized = true;
						}
					}
				}
				if end == span.end {
					break;
				}
				start = end;
			}
		}
		if !self.flush_claims(scan, &mut claim, &mut claimed) {
			return Materialize::Refused;
		}
		if materialized {
			Materialize::Materialized
		} else {
			Materialize::NothingCacheable
		}
	}

	fn empty_run(
		scan: &RangeScan<D>,
		start: &Edge<D::Key>,
		span_end: &Edge<D::Key>,
		rows: &[(D::Key, D::Row)],
	) -> Option<usize> {
		let mut edge = start.clone();
		for length in 0..=EMPTY_RUN_LIMIT {
			let Some(at) = edge.anchor() else {
				return Some(length);
			};
			let partition = scan.confined.unwrap_or_else(|| D::partition(scan.dimension, &at));
			let end = D::span(&partition).1.min(span_end.clone());
			let piece = Interval::new(edge, end.clone());
			if rows.iter().any(|(key, _)| piece.contains(key)) {
				return Some(length);
			}
			if length == EMPTY_RUN_LIMIT {
				return None;
			}
			if end == *span_end {
				return Some(length + 1);
			}
			edge = end;
		}
		None
	}

	fn classify(
		&self,
		piece: &Interval<D::Key>,
		partition: D::Partition,
		rows: &[(D::Key, D::Row)],
	) -> PartitionAction {
		if rows.iter().any(|(key, _)| piece.contains(key)) {
			return PartitionAction::Materialize;
		}
		let index = self.shard_index(&partition);
		let bucket = D::metric_bucket(&partition);
		let mut shard = self.shard(index).lock();
		if shard.partitions.contains_key(&partition) {
			return PartitionAction::Materialize;
		}
		shard.metrics.materializes += 1;
		shard.bucket_metrics[bucket].materializes += 1;
		PartitionAction::Claim(index, bucket)
	}

	fn flush_claims(
		&self,
		scan: &RangeScan<D>,
		claim: &mut Option<Interval<D::Key>>,
		claimed: &mut Vec<(usize, usize)>,
	) -> bool {
		let Some(span) = claim.take() else {
			return true;
		};
		let mut coverage = self.coverage().write();
		if !self.retractions_unchanged(scan.retractions) {
			drop(coverage);
			self.undo_claims(claimed);
			return false;
		}
		coverage.extend(scan.dimension, span.start, span.end);
		self.enforce_coverage_limits(&mut coverage, scan.dimension);
		drop(coverage);
		claimed.clear();
		true
	}

	fn undo_claims(&self, claimed: &mut Vec<(usize, usize)>) {
		claimed.sort_unstable();
		let mut cursor = 0;
		while cursor < claimed.len() {
			let index = claimed[cursor].0;
			let mut shard = self.shard(index).lock();
			while cursor < claimed.len() && claimed[cursor].0 == index {
				let bucket = claimed[cursor].1;
				shard.metrics.materializes -= 1;
				shard.metrics.materializes_raced += 1;
				shard.bucket_metrics[bucket].materializes -= 1;
				shard.bucket_metrics[bucket].materializes_raced += 1;
				cursor += 1;
			}
		}
		claimed.clear();
	}

	fn materialize_partition(
		&self,
		scan: &RangeScan<D>,
		span: &Interval<D::Key>,
		rows: &[(D::Key, D::Row)],
	) -> bool {
		let Some(at) = span.start.anchor() else {
			return false;
		};
		let partition = scan.confined.unwrap_or_else(|| D::partition(scan.dimension, &at));
		if !D::caches_ranges(&partition) {
			return false;
		}
		let (_, bound) = D::span(&partition);
		if span.end > bound {
			return false;
		}

		let index = self.shard_index(&partition);
		let bucket = D::metric_bucket(&partition);
		let lands = rows.iter().any(|(key, _)| span.contains(key));
		let (fresh, inserted, writes) = {
			let mut inserted = Vec::new();
			let mut shard = self.shard(index).lock();
			if !lands && !shard.partitions.contains_key(&partition) {
				drop(shard);
				return self.claim_only(scan, span, index, bucket);
			}
			let tick = shard.next_tick;
			let Shard {
				partitions,
				budget,
				metrics,
				bucket_metrics,
				..
			} = &mut *shard;

			let fresh = !partitions.contains_key(&partition);
			let resident = partitions.entry(partition).or_insert_with(|| Partition {
				entries: BTreeMap::new(),
				pinned: PinnedCount::new(),
				bytes: partition_overhead::<D>(),
				tick,
				created: tick,
				materializes: 0,
				last_write: 0,
				covered: false,
				unswept: 0,
			});

			let mut added = 0;
			for (key, row) in rows {
				if !span.contains(key) || resident.entries.contains_key(key) {
					continue;
				}
				let entry = Entry::row(row.clone());
				added += entry_footprint(key, &entry);
				resident.pinned.insert(&entry);
				resident.entries.insert(key.clone(), entry);
				inserted.push(key.clone());
			}

			let charge = added + if fresh {
				partition_overhead::<D>()
			} else {
				0
			};
			if !budget.try_charge(ByteSize::from_bytes(charge as u64)) {
				for key in &inserted {
					if let Some(entry) = resident.entries.remove(key) {
						resident.pinned.remove(&entry);
					}
				}
				if fresh {
					partitions.remove(&partition);
				}
				metrics.materializes_refused += 1;
				bucket_metrics[bucket].materializes_refused += 1;
				return false;
			}

			resident.bytes += added;
			resident.materializes += 1;
			resident.tick = tick;
			resident.covered = true;
			shard.next_tick = tick + 1;
			(fresh, inserted, shard.writes)
		};

		#[cfg(test)]
		if let Some(interlock) = self.inner.interlock.as_ref() {
			interlock(self, partition);
		}

		{
			let mut coverage = self.coverage().write();
			if !self.retractions_unchanged(scan.retractions) {
				drop(coverage);
				self.roll_back_materialize(index, partition, fresh, &inserted, writes);
				let mut shard = self.shard(index).lock();
				shard.metrics.materializes_raced += 1;
				shard.bucket_metrics[bucket].materializes_raced += 1;
				return false;
			}
			coverage.extend(scan.dimension, span.start.clone(), span.end.clone());
			self.enforce_coverage_limits(&mut coverage, scan.dimension);
		}

		let mut shard = self.shard(index).lock();
		shard.metrics.materializes += 1;
		shard.bucket_metrics[bucket].materializes += 1;
		true
	}

	fn claim_only(&self, scan: &RangeScan<D>, span: &Interval<D::Key>, index: usize, bucket: usize) -> bool {
		{
			let mut coverage = self.coverage().write();
			if !self.retractions_unchanged(scan.retractions) {
				drop(coverage);
				let mut shard = self.shard(index).lock();
				shard.metrics.materializes_raced += 1;
				shard.bucket_metrics[bucket].materializes_raced += 1;
				return false;
			}
			coverage.extend(scan.dimension, span.start.clone(), span.end.clone());
			self.enforce_coverage_limits(&mut coverage, scan.dimension);
		}

		let mut shard = self.shard(index).lock();
		shard.metrics.materializes += 1;
		shard.bucket_metrics[bucket].materializes += 1;
		true
	}

	fn roll_back_materialize(
		&self,
		index: usize,
		partition: D::Partition,
		fresh: bool,
		inserted: &[D::Key],
		writes: u64,
	) {
		let dimension = D::dimension(&partition);
		for key in inserted {
			self.withdraw(dimension, key);
		}
		self.drop_placed(index, partition, fresh, inserted, writes);
		for key in inserted {
			self.withdraw(dimension, key);
		}
	}

	fn drop_placed(&self, index: usize, partition: D::Partition, fresh: bool, inserted: &[D::Key], writes: u64) {
		let mut shard = self.shard(index).lock();
		if shard.writes != writes {
			return;
		}
		let Shard {
			partitions,
			budget,
			..
		} = &mut *shard;
		let Some(resident) = partitions.get_mut(&partition) else {
			return;
		};

		let mut released = 0;
		for key in inserted {
			let Some(entry) = resident.entries.remove(key) else {
				continue;
			};
			if !matches!(entry, Entry::Row(_)) {
				resident.entries.insert(key.clone(), entry);
				continue;
			}
			released += entry_footprint(key, &entry);
			resident.pinned.remove(&entry);
		}
		resident.bytes -= released;

		if fresh && resident.entries.is_empty() {
			released += resident.bytes;
			partitions.remove(&partition);
		}
		budget.release(ByteSize::from_bytes(released as u64));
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
