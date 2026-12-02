// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::pod::EncodedPodRow,
};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			state::{OperatorStateKey, group::GroupId, mask::KeyspaceMask, range::keyspace_inner_range},
			traits::Keyspace,
		},
		typed::Edge,
	},
	metrics::scan::record_memory_rows_read,
	state::typed::SuffixBytes,
};
use reifydb_store::{
	coverage::{
		cursor::{Cursor, ServedChunk},
		interval::Interval,
		plan::Segment,
	},
	tier::range::{Materialize, RangeDomain, RangeScan, proven_span},
};

use crate::{
	error::StoreOperatorError,
	persistent::{Page as PersistentPage, Persistent, PersistentTier},
	range::typed::{StandardRangeTier, TypedDomain},
	store::pager::{Page, PageSource, decoded},
	types::OperatorBatch,
};

pub(crate) struct TierPager<'a, K: Keyspace> {
	operator: OperatorId,
	group: GroupId,
	tier: &'a StandardRangeTier<K>,
	persistent: &'a PersistentTier,
	scan: RangeScan<TypedDomain<K>>,
	segment_index: usize,
	cursor: Cursor<(), K::Suffix>,
	pending: Option<(Interval<K::Suffix>, bool, usize)>,
	claim_start: Option<Edge<K::Suffix>>,
	materializing: bool,
	exhausted: bool,
}

impl<'a, K: Keyspace> TierPager<'a, K> {
	pub(crate) fn new(
		operator: OperatorId,
		group: GroupId,
		tier: &'a StandardRangeTier<K>,
		persistent: &'a PersistentTier,
		scan: RangeScan<TypedDomain<K>>,
	) -> Self {
		Self {
			operator,
			group,
			tier,
			persistent,
			scan,
			segment_index: 0,
			cursor: Cursor::new(),
			pending: None,
			claim_start: None,
			materializing: true,
			exhausted: false,
		}
	}

	fn encode(&self, suffix: &K::Suffix) -> EncodedKey {
		OperatorStateKey::inner_encoded(self.group, K::ID, suffix.to_suffix_bytes()).into_encoded()
	}

	fn read_range(&self, interval: &Interval<K::Suffix>) -> EncodedKeyRange {
		let whole = keyspace_inner_range(self.group, K::ID);
		let start = match self.cursor.last_key() {
			Some(last) => Bound::Excluded(self.encode(last)),
			None => match interval.start.lower_bound() {
				Some(Bound::Included(key)) => Bound::Included(self.encode(&key)),
				Some(Bound::Excluded(key)) => Bound::Excluded(self.encode(&key)),
				Some(Bound::Unbounded) => whole.start.clone(),
				None => return EncodedKeyRange::new(whole.start.clone(), whole.start),
			},
		};
		let end = match interval.end.upper_bound() {
			Some(Bound::Included(key)) => Bound::Included(self.encode(&key)),
			Some(Bound::Excluded(key)) => Bound::Excluded(self.encode(&key)),
			Some(Bound::Unbounded) => whole.end,
			None => return EncodedKeyRange::new(whole.start.clone(), whole.start),
		};
		EncodedKeyRange::new(start, end)
	}

	fn decode_rows(&self, rows: &Page) -> Vec<(K::Suffix, EncodedPodRow)> {
		rows.iter()
			.map(|(key, row)| {
				let (_, _, suffix) = OperatorStateKey::decode_inner(key.as_slice())
					.expect("a row read from the keyspace must carry a decodable inner key");
				let suffix = <K::Suffix as SuffixBytes>::from_suffix_bytes(suffix)
					.expect("a stored suffix must match the width its keyspace declares");
				(suffix, row.clone())
			})
			.collect()
	}
}

impl<K: Keyspace> PageSource for TierPager<'_, K> {
	fn next_page(&mut self, limit: u64) -> Result<Page, StoreOperatorError> {
		loop {
			if let Some((interval, materializable, consumed)) = self.pending.take() {
				if self.persistent.is_absent() {
					self.exhausted = true;
					return Ok(Vec::new());
				}
				let batch: OperatorBatch = self.persistent.range_batch(
					self.operator,
					self.read_range(&interval),
					limit,
					KeyspaceMask::all(),
				)?;
				let complete = !batch.has_more || batch.items.is_empty();
				let items = decoded(batch);
				let typed = self.decode_rows(&items);

				if materializable && self.materializing {
					let start = self.claim_start.clone().unwrap_or_else(|| interval.start.clone());
					let span = Interval::new(start, interval.end.clone());
					let last = typed.last().map(|(key, _)| key);
					if let Some(proven) = proven_span::<TypedDomain<K>>(&span, last, complete) {
						match self.tier.materialize(&self.scan, &proven, &typed) {
							Materialize::Materialized | Materialize::NothingCacheable => {
								self.claim_start = typed.last().map(|(key, _)| {
									TypedDomain::<K>::just_past(key)
								});
							}
							Materialize::Refused => self.materializing = false,
						}
					}
				}

				if let Some((key, _)) = typed.last() {
					self.cursor.advance(key.clone());
				}
				if complete {
					self.segment_index += consumed;
					self.cursor.reset();
					self.claim_start = None;
					self.exhausted = self.segment_index >= self.scan.segments().len();
				} else {
					self.pending = Some((interval, materializable, consumed));
				}

				if items.is_empty() {
					continue;
				}
				return Ok(items);
			}

			let Some(segment) = self.scan.segments().get(self.segment_index) else {
				self.exhausted = true;
				return Ok(Vec::new());
			};
			match segment {
				Segment::Resident(interval) => {
					let interval = interval.clone();
					match self.tier.serve(&self.scan, &interval, &mut self.cursor, limit as usize) {
						ServedChunk::Served(rows) => {
							record_memory_rows_read(rows.len() as u64);
							let done = self.cursor.is_exhausted();
							assert!(
								done || !rows.is_empty(),
								"a served chunk that reports more work must carry a row, or the cursor never advances"
							);
							if done {
								self.segment_index += 1;
								self.cursor.reset();
								self.exhausted = self.segment_index
									>= self.scan.segments().len();
							}
							if rows.is_empty() {
								continue;
							}
							return Ok(rows
								.into_iter()
								.map(|(suffix, row)| (self.encode(&suffix), row))
								.collect());
						}
						ServedChunk::Gap => {
							self.pending = Some((interval, false, 1));
						}
					}
				}
				Segment::Gap {
					interval,
					..
				} => {
					let mut span = interval.clone();
					let mut consumed = 1usize;
					while let Some(Segment::Gap {
						interval: next,
						..
					}) = self.scan.segments().get(self.segment_index + consumed)
					{
						if span.end != next.start {
							break;
						}
						span.end = next.end.clone();
						consumed += 1;
					}
					self.pending = Some((span, true, consumed));
				}
			}
		}
	}

	fn is_exhausted(&self) -> bool {
		self.exhausted
	}
}
