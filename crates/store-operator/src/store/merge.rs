// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, ops::Bound, vec::IntoIter};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::pod::EncodedPodRow,
};
use reifydb_core::interface::store::{RowLimit, WalkStep};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::{
		bound::TaggedKeyBoundRange,
		operator::state::{
			GroupStateKey,
			group::GroupId,
			mask::KeyspaceMask,
			range::{inner_range, ranges_of},
		},
	},
	metrics::scan::{record_dead_entries, record_memory_rows_read, record_page_request},
};
use tracing::instrument;

use crate::{
	error::StoreOperatorError,
	persistent::Page,
	store::{OperatorStore, state::STATE_LAST_PAGE},
	types::{OperatorBatch, Scan},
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

pub struct Merge {
	store: OperatorStore,
	operator: OperatorId,
	ranges: Vec<EncodedKeyRange>,
	scan: Scan,
	fetch: Fetch,
	after: Option<EncodedKey>,
	ready: IntoIter<(GroupStateKey, EncodedPodRow)>,
	done: bool,
}

impl Merge {
	pub(crate) fn walk(store: OperatorStore, range: TaggedKeyBoundRange, step: WalkStep) -> Self {
		let (operator, range) = inner_range(&range).expect(NOT_OPERATOR_STATE);
		let cap = usize::try_from(step.entries()).unwrap_or(usize::MAX);
		Self::new(store, operator, vec![range], Scan::Forward, Fetch::growing(cap))
	}

	#[instrument(name = "store::operator::state_last_iter", level = "trace", skip_all)]
	pub(crate) fn last(store: OperatorStore, range: TaggedKeyBoundRange) -> Self {
		let (operator, range) = inner_range(&range).expect(NOT_OPERATOR_STATE);
		Self::new(store, operator, vec![range], Scan::Backward, Fetch::fixed(STATE_LAST_PAGE))
	}

	#[instrument(name = "store::operator::pages", level = "trace", skip(store, range), fields(rows = rows.rows()))]
	pub(crate) fn page(
		store: OperatorStore,
		range: TaggedKeyBoundRange,
		rows: RowLimit,
	) -> Result<OperatorBatch, StoreOperatorError> {
		let (operator, range) = inner_range(&range).expect(NOT_OPERATOR_STATE);
		let wanted = usize::try_from(rows.rows()).unwrap_or(usize::MAX).saturating_add(1);
		Self::new(store, operator, vec![range], Scan::Forward, Fetch::fixed(wanted.min(PAGE_FETCH))).first(rows)
	}

	#[instrument(name = "store::operator::group_pages", level = "trace", skip(store, groups), fields(operator = operator.0, group_count = groups.len(), rows = rows.rows()))]
	pub(crate) fn group_page(
		store: OperatorStore,
		operator: OperatorId,
		groups: &[GroupId],
		rows: RowLimit,
		keyspaces: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError> {
		let wanted = usize::try_from(rows.rows()).unwrap_or(usize::MAX).saturating_add(1);
		Self::new(store, operator, ranges_of(groups, keyspaces), Scan::Forward, Fetch::fixed(wanted))
			.first(rows)
	}

	fn new(
		store: OperatorStore,
		operator: OperatorId,
		mut ranges: Vec<EncodedKeyRange>,
		scan: Scan,
		fetch: Fetch,
	) -> Self {
		ranges.sort_by(|left, right| lower_rank(&left.start).cmp(&lower_rank(&right.start)));
		if scan == Scan::Backward {
			ranges.reverse();
		}
		Self {
			store,
			operator,
			ranges,
			scan,
			fetch,
			after: None,
			ready: Vec::new().into_iter(),
			done: false,
		}
	}

	fn first(self, rows: RowLimit) -> Result<OperatorBatch, StoreOperatorError> {
		let limit = usize::try_from(rows.rows()).unwrap_or(usize::MAX);
		let mut items = self.take(limit.saturating_add(1)).collect::<Result<Vec<_>, _>>()?;
		let has_more = items.len() > limit;
		items.truncate(limit);
		Ok(OperatorBatch {
			items,
			has_more,
		})
	}

	#[instrument(name = "store::operator::merge", level = "trace", skip(self), fields(operator = self.operator.0, rows = self.fetch.size))]
	fn refill(&mut self) -> Result<(), StoreOperatorError> {
		let layers = self.store.layers();
		let _settle = layers.read_guard();
		let size = self.fetch.size;
		record_page_request();
		let buffered = layers.page(self.operator, &self.ranges, self.after.as_ref(), size, self.scan);
		record_memory_rows_read(buffered.items.iter().filter(|(_, entry)| entry.is_some()).count() as u64);
		let buffered_last = buffered
			.items
			.last()
			.filter(|_| buffered.items.len() >= size)
			.map(|(key, _)| key.as_encoded().clone());
		let (stored, stored_last) = match layers.disk.filter(|_| !buffered.dropped) {
			Some(disk) => {
				record_page_request();
				let batch = disk.persistent.ranges_batch(
					self.operator,
					&self.ranges,
					self.after.as_ref(),
					size as u64,
					self.scan,
				)?;
				let last = batch
					.items
					.last()
					.filter(|_| batch.has_more)
					.map(|(key, _)| key.as_encoded().clone());
				(batch.items, last)
			}
			None => (Vec::new(), None),
		};
		let until = frontier(buffered_last.as_ref(), stored_last.as_ref(), self.scan);
		let (items, dead) = merged(buffered.items, stored, until.as_ref(), self.scan);
		record_dead_entries(dead);
		self.done = until.is_none();
		self.after = until;
		self.ready = items.into_iter();
		self.fetch.grow();
		Ok(())
	}
}

impl Iterator for Merge {
	type Item = Result<(GroupStateKey, EncodedPodRow), StoreOperatorError>;

	fn next(&mut self) -> Option<Self::Item> {
		loop {
			if let Some(item) = self.ready.next() {
				return Some(Ok(item));
			}
			if self.done {
				return None;
			}
			if let Err(error) = self.refill() {
				self.done = true;
				return Some(Err(error));
			}
		}
	}
}

fn lower_rank(bound: &Bound<EncodedKey>) -> (Option<&[u8]>, bool) {
	match bound {
		Bound::Unbounded => (None, false),
		Bound::Included(key) => (Some(key.as_slice()), false),
		Bound::Excluded(key) => (Some(key.as_slice()), true),
	}
}

fn ordered(left: &EncodedKey, right: &EncodedKey, scan: Scan) -> Ordering {
	match scan {
		Scan::Forward => left.cmp(right),
		Scan::Backward => right.cmp(left),
	}
}

fn frontier(buffered: Option<&EncodedKey>, stored: Option<&EncodedKey>, scan: Scan) -> Option<EncodedKey> {
	match (buffered, stored) {
		(None, None) => None,
		(Some(key), None) | (None, Some(key)) => Some(key.clone()),
		(Some(left), Some(right)) => match ordered(left, right, scan) {
			Ordering::Greater => Some(right.clone()),
			_ => Some(left.clone()),
		},
	}
}

fn merged(
	buffered: Vec<(GroupStateKey, Option<EncodedPodRow>)>,
	stored: Vec<(GroupStateKey, EncodedPodRow)>,
	until: Option<&EncodedKey>,
	scan: Scan,
) -> (Vec<(GroupStateKey, EncodedPodRow)>, u64) {
	let within = |key: &GroupStateKey| {
		until.is_none_or(|until| ordered(key.as_encoded(), until, scan) != Ordering::Greater)
	};
	let mut buffered = buffered.into_iter().peekable();
	let mut stored = stored.into_iter().peekable();
	let mut items = Vec::new();
	let mut dead = 0u64;
	loop {
		let take = match (
			buffered.peek().filter(|(key, _)| within(key)),
			stored.peek().filter(|(key, _)| within(key)),
		) {
			(None, None) => break,
			(Some(_), None) => Ordering::Less,
			(None, Some(_)) => Ordering::Greater,
			(Some((left, _)), Some((right, _))) => ordered(left.as_encoded(), right.as_encoded(), scan),
		};
		if take == Ordering::Greater {
			items.extend(stored.next());
			continue;
		}
		if take == Ordering::Equal {
			stored.next();
		}
		match buffered.next() {
			Some((key, Some(row))) => items.push((key, row)),
			Some((_, None)) => dead += 1,
			None => {}
		}
	}
	(items, dead)
}
