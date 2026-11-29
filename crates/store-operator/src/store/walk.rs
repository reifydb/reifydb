// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, ops::Bound, vec::IntoIter};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::pod::EncodedPodRow,
};
use reifydb_core::{
	interface::{
		catalog::flow::OperatorId,
		store::{RowLimit, WalkStep},
	},
	key::{
		bound::TaggedKeyBoundRange,
		operator::state::{GroupStateKey, inner_range},
	},
	metrics::scan::{record_dead_entries, record_memory_rows_read, record_page_request},
};
use tracing::instrument;

use crate::{
	error::StoreOperatorError,
	store::{OperatorStore, StandardOperatorStore, state::buffered_rows},
	types::OperatorBatch,
};

const WALK_START: usize = 2;

const PAGE_FETCH: usize = 1024;

const NOT_OPERATOR_STATE: &str = "an operator store range must address operator state";

struct Fetch {
	size: usize,
	cap: usize,
}

impl Fetch {
	fn fixed(size: usize) -> Self {
		Self {
			size,
			cap: size,
		}
	}

	fn growing(cap: usize) -> Self {
		Self {
			size: WALK_START.min(cap),
			cap,
		}
	}

	fn grow(&mut self) {
		self.size = self.size.saturating_mul(2).min(self.cap);
	}
}

struct Merged {
	items: Vec<(GroupStateKey, EncodedPodRow)>,
	last: Option<EncodedKey>,
	drained: bool,
}

pub struct Walk {
	store: StandardOperatorStore,
	operator: OperatorId,
	range: EncodedKeyRange,
	fetch: Fetch,
	buffered: IntoIter<(GroupStateKey, EncodedPodRow)>,
	exhausted: bool,
}

impl Iterator for Walk {
	type Item = Result<(GroupStateKey, EncodedPodRow), StoreOperatorError>;

	fn next(&mut self) -> Option<Self::Item> {
		loop {
			if let Some(item) = self.buffered.next() {
				return Some(Ok(item));
			}
			if self.exhausted {
				return None;
			}
			let rows = self.fetch.size;
			let merged = match self.store.merge(self.operator, &self.range, rows, &mut self.fetch) {
				Ok(merged) => merged,
				Err(error) => {
					self.exhausted = true;
					return Some(Err(error));
				}
			};
			self.fetch.grow();
			self.exhausted = merged.drained;
			if let Some(last) = merged.last {
				self.range.start = Bound::Excluded(last);
			}
			self.buffered = merged.items.into_iter();
		}
	}
}

impl StandardOperatorStore {
	pub fn walk(&self, range: TaggedKeyBoundRange, step: WalkStep) -> Walk {
		let (operator, range) = inner_range(&range).expect(NOT_OPERATOR_STATE);
		Walk {
			store: self.clone(),
			operator,
			range,
			fetch: Fetch::growing(usize::try_from(step.entries()).unwrap_or(usize::MAX)),
			buffered: Vec::new().into_iter(),
			exhausted: false,
		}
	}

	#[instrument(name = "store::operator::pages", level = "trace", skip(self, range), fields(rows = rows.rows()))]
	pub fn pages(&self, range: TaggedKeyBoundRange, rows: RowLimit) -> Result<OperatorBatch, StoreOperatorError> {
		let (operator, range) = inner_range(&range).expect(NOT_OPERATOR_STATE);
		let limit = usize::try_from(rows.rows()).unwrap_or(usize::MAX);
		let wanted = limit.saturating_add(1);
		let mut fetch = Fetch::fixed(wanted.min(PAGE_FETCH));
		let mut items = self.merge(operator, &range, wanted, &mut fetch)?.items;
		let has_more = items.len() > limit;
		items.truncate(limit);
		Ok(OperatorBatch {
			items,
			has_more,
		})
	}

	#[instrument(name = "store::operator::merge", level = "trace", skip(self, range, fetch), fields(operator = operator.0, rows = rows))]
	fn merge(
		&self,
		operator: OperatorId,
		range: &EncodedKeyRange,
		rows: usize,
		fetch: &mut Fetch,
	) -> Result<Merged, StoreOperatorError> {
		let mut buffer_lower = range.start.clone();
		record_page_request();
		let snapshot = self.resident.state_page_shadowed(
			operator,
			buffer_lower.as_ref(),
			range.end.as_ref(),
			fetch.size,
		);
		let mut buffered = snapshot.items;
		record_memory_rows_read(buffered_rows(&buffered) as u64);
		let mut buffer_exhausted = buffered_rows(&buffered) < fetch.size;
		if let Some((key, _)) = buffered.last() {
			buffer_lower = Bound::Excluded(key.as_encoded().clone());
		}
		let mut source = self.page_source(operator, range, snapshot.dropped)?;
		let mut items: Vec<(GroupStateKey, EncodedPodRow)> = Vec::new();
		let mut buffer_index = 0usize;
		let mut stored: Vec<(EncodedKey, EncodedPodRow)> = Vec::new();
		let mut page_index = 0usize;
		let mut skipped = 0u64;
		let mut dead: Option<EncodedKey> = None;
		let mut drained = false;

		while items.len() < rows {
			if buffer_index == buffered.len() && !buffer_exhausted {
				record_page_request();
				let next = self.resident.state_page_shadowed(
					operator,
					buffer_lower.as_ref(),
					range.end.as_ref(),
					fetch.size,
				);
				record_memory_rows_read(buffered_rows(&next.items) as u64);
				buffer_exhausted = buffered_rows(&next.items) < fetch.size;
				if let Some((key, _)) = next.items.last() {
					buffer_lower = Bound::Excluded(key.as_encoded().clone());
				}
				buffered = next.items;
				buffer_index = 0;
				continue;
			}
			if page_index == stored.len() && !source.is_exhausted() {
				record_page_request();
				stored = source.next_page(fetch.size as u64)?;
				fetch.grow();
				page_index = 0;
				continue;
			}

			let (take_buffer, take_page) = match (buffered.get(buffer_index), stored.get(page_index)) {
				(None, None) => {
					drained = true;
					break;
				}
				(Some(_), None) => (true, false),
				(None, Some(_)) => (false, true),
				(Some((buffer_key, _)), Some((page_key, _))) => {
					match buffer_key.as_encoded().cmp(page_key) {
						Ordering::Less => (true, false),
						Ordering::Greater => (false, true),
						Ordering::Equal => (true, true),
					}
				}
			};
			if take_buffer {
				let (key, entry) = &buffered[buffer_index];
				match entry {
					Some(row) => items.push((key.clone(), row.clone())),
					None => {
						skipped += 1;
						dead = Some(key.as_encoded().clone());
					}
				}
				buffer_index += 1;
			} else {
				let (key, row) = &stored[page_index];
				items.push((GroupStateKey::bound_unchecked(key.clone()), row.clone()));
			}
			if take_page {
				page_index += 1;
			}
		}

		record_dead_entries(skipped);
		let live = items.last().map(|(key, _)| key.as_encoded().clone());
		let last = match (dead, live) {
			(Some(dead), Some(live)) => Some(dead.max(live)),
			(dead, live) => dead.or(live),
		};
		Ok(Merged {
			items,
			last,
			drained,
		})
	}
}

impl OperatorStore {
	pub fn walk(&self, range: TaggedKeyBoundRange, step: WalkStep) -> Walk {
		match self {
			Self::Standard(store) => store.walk(range, step),
		}
	}

	pub fn pages(&self, range: TaggedKeyBoundRange, rows: RowLimit) -> Result<OperatorBatch, StoreOperatorError> {
		match self {
			Self::Standard(store) => store.pages(range, rows),
		}
	}
}
