// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyRange};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{group::GroupId, mask::KeyspaceMask, range::ranges_of},
};

use crate::{
	error::StoreOperatorError,
	persistent::{Page as PersistentPage, PersistentTier},
	store::pager::{Page, PageSource, decoded},
	types::Scan,
};

pub(crate) struct GroupCursorPager<'a> {
	operator: OperatorId,
	persistent: Option<&'a PersistentTier>,
	ranges: Vec<EncodedKeyRange>,
	exhausted: bool,
	cursor: Option<EncodedKey>,
}

impl<'a> GroupCursorPager<'a> {
	pub(crate) fn new(
		operator: OperatorId,
		persistent: Option<&'a PersistentTier>,
		groups: &[GroupId],
		mask: KeyspaceMask,
		dropped: bool,
	) -> Self {
		let ranges = ranges_of(groups, mask);
		Self {
			operator,
			persistent,
			exhausted: dropped || persistent.is_none() || ranges.is_empty(),
			ranges,
			cursor: None,
		}
	}
}

impl PageSource for GroupCursorPager<'_> {
	fn next_page(&mut self, limit: u64) -> Result<Page, StoreOperatorError> {
		let Some(persistent) = self.persistent.filter(|_| !self.exhausted) else {
			return Ok(Vec::new());
		};
		let batch = persistent.ranges_batch(
			self.operator,
			&self.ranges,
			self.cursor.as_ref(),
			limit.max(1),
			Scan::Forward,
		)?;
		self.exhausted = !batch.has_more || batch.items.is_empty();
		if let Some((key, _)) = batch.items.last() {
			self.cursor = Some(key.as_encoded().clone());
		}
		Ok(decoded(batch))
	}

	fn is_exhausted(&self) -> bool {
		self.exhausted
	}
}
