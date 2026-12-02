// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{group::GroupId, mask::KeyspaceMask},
};

use crate::{
	error::StoreOperatorError,
	persistent::{Page as PersistentPage, Persistent, PersistentTier},
	store::pager::{Page, PageSource, decoded},
};

pub(crate) struct GroupCursorPager<'a> {
	operator: OperatorId,
	persistent: &'a PersistentTier,
	groups: &'a [GroupId],
	mask: KeyspaceMask,
	exhausted: bool,
	cursor: Option<EncodedKey>,
}

impl<'a> GroupCursorPager<'a> {
	pub(crate) fn new(
		operator: OperatorId,
		persistent: &'a PersistentTier,
		groups: &'a [GroupId],
		mask: KeyspaceMask,
		dropped: bool,
	) -> Self {
		Self {
			operator,
			persistent,
			groups,
			mask,
			exhausted: dropped || persistent.is_absent() || groups.is_empty(),
			cursor: None,
		}
	}
}

impl PageSource for GroupCursorPager<'_> {
	fn next_page(&mut self, limit: u64) -> Result<Page, StoreOperatorError> {
		if self.exhausted {
			return Ok(Vec::new());
		}
		let batch = self.persistent.group_page_after(
			self.operator,
			self.groups,
			self.cursor.as_ref(),
			limit.max(1),
			self.mask,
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
