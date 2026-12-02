// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_core::key::typed::Edge;
use reifydb_value::byte_size::ByteSize;

use crate::{
	coverage::{
		entry::{Entry, PinnedCount},
		interval::Interval,
	},
	tier::range::{
		Materialize, Partition, RangeDomain, RangeScan, RangeTier, Shard, entry_footprint, partition_overhead,
		scan::{EMPTY_RUN_LIMIT, PartitionAction},
	},
};

impl<D: RangeDomain> RangeTier<D> {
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
