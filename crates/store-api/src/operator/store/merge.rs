// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, sync::Arc, vec::IntoIter};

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
};
use tracing::instrument;

use crate::operator::{
	error::StoreOperatorError,
	types::{OperatorBatch, Scan},
};

pub const STATE_LAST_PAGE: usize = 64;

const WALK_START: usize = 2;

const PAGE_FETCH: usize = 1024;

const NOT_OPERATOR_STATE: &str = "an operator store range must address operator state";

pub struct MergePage {
	pub items: Vec<(GroupStateKey, EncodedPodRow)>,
	pub until: Option<EncodedKey>,
}

pub trait MergeSource: Send + Sync {
	fn merge_page(
		&self,
		operator: OperatorId,
		ranges: &[EncodedKeyRange],
		after: Option<&EncodedKey>,
		size: usize,
		scan: Scan,
	) -> Result<MergePage, StoreOperatorError>;
}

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
	store: Arc<dyn MergeSource>,
	operator: OperatorId,
	ranges: Vec<EncodedKeyRange>,
	scan: Scan,
	fetch: Fetch,
	after: Option<EncodedKey>,
	ready: IntoIter<(GroupStateKey, EncodedPodRow)>,
	done: bool,
}

impl Merge {
	pub fn walk(store: Arc<dyn MergeSource>, range: TaggedKeyBoundRange, step: WalkStep) -> Self {
		let (operator, range) = inner_range(&range).expect(NOT_OPERATOR_STATE);
		let cap = usize::try_from(step.entries()).unwrap_or(usize::MAX);
		Self::new(store, operator, vec![range], Scan::Forward, Fetch::growing(cap))
	}

	#[instrument(name = "store::operator::state_last_iter", level = "trace", skip_all)]
	pub fn last(store: Arc<dyn MergeSource>, range: TaggedKeyBoundRange) -> Self {
		let (operator, range) = inner_range(&range).expect(NOT_OPERATOR_STATE);
		Self::new(store, operator, vec![range], Scan::Backward, Fetch::fixed(STATE_LAST_PAGE))
	}

	#[instrument(name = "store::operator::pages", level = "trace", skip(store, range), fields(rows = rows.rows()))]
	pub fn page(
		store: Arc<dyn MergeSource>,
		range: TaggedKeyBoundRange,
		rows: RowLimit,
	) -> Result<OperatorBatch, StoreOperatorError> {
		let (operator, range) = inner_range(&range).expect(NOT_OPERATOR_STATE);
		let wanted = usize::try_from(rows.rows()).unwrap_or(usize::MAX).saturating_add(1);
		Self::new(store, operator, vec![range], Scan::Forward, Fetch::fixed(wanted.min(PAGE_FETCH))).first(rows)
	}

	#[instrument(name = "store::operator::group_pages", level = "trace", skip(store, groups), fields(operator = operator.0, group_count = groups.len(), rows = rows.rows()))]
	pub fn group_page(
		store: Arc<dyn MergeSource>,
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
		store: Arc<dyn MergeSource>,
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
		let page = self.store.merge_page(
			self.operator,
			&self.ranges,
			self.after.as_ref(),
			self.fetch.size,
			self.scan,
		)?;
		self.done = page.until.is_none();
		self.after = page.until;
		self.ready = page.items.into_iter();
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
