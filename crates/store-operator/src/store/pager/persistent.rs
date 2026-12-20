// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, slice};

use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyRange};
use reifydb_core::interface::catalog::flow::OperatorId;

use crate::{
	error::StoreOperatorError,
	persistent::{Page as PersistentPage, Persistent, PersistentTier},
	store::pager::{Page, PageSource, decoded},
	types::Scan,
};

pub(crate) struct PersistentPager<'a> {
	operator: OperatorId,
	persistent: &'a PersistentTier,
	lower: Bound<EncodedKey>,
	end: Bound<EncodedKey>,
	exhausted: bool,
}

impl<'a> PersistentPager<'a> {
	pub(crate) fn new(operator: OperatorId, persistent: &'a PersistentTier, range: &EncodedKeyRange) -> Self {
		Self {
			operator,
			persistent,
			lower: range.start.clone(),
			end: range.end.clone(),
			exhausted: persistent.is_absent(),
		}
	}
}

impl PageSource for PersistentPager<'_> {
	fn next_page(&mut self, limit: u64) -> Result<Page, StoreOperatorError> {
		if self.persistent.is_absent() {
			self.exhausted = true;
			return Ok(Vec::new());
		}
		let batch = self.persistent.ranges_batch(
			self.operator,
			slice::from_ref(&EncodedKeyRange::new(self.lower.clone(), self.end.clone())),
			None,
			limit,
			Scan::Forward,
		)?;
		self.exhausted = !batch.has_more || batch.items.is_empty();
		if let Some((key, _)) = batch.items.last() {
			self.lower = Bound::Excluded(key.as_encoded().clone());
		}
		Ok(decoded(batch))
	}

	fn is_exhausted(&self) -> bool {
		self.exhausted
	}
}
