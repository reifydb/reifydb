// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::store::cursor::Cursor;

use crate::cache::{
	coverage::{cursor::ServedChunk, interval::Interval},
	range::{RangeDomain, RangeRows, RangeScan, RangeTier, Shard},
};

impl<D: RangeDomain> RangeTier<D> {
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
}
