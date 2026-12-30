// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_flow::txn::{Batch, Get, Range};
use reifydb_model::{
	delta::SetPre,
	key::{any::TaggedKey, bound::TaggedKeyBoundRange},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

pub(crate) struct DmlTransaction<'a> {
	pub(crate) tx: Transaction<'a>,
}

impl<'a> DmlTransaction<'a> {
	pub(crate) fn over(tx: Transaction<'a>) -> Self {
		Self {
			tx,
		}
	}
}

impl Get for DmlTransaction<'_> {
	fn get_tagged(&mut self, keys: &[TaggedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		Ok(self.tx.get(keys)?.into_iter().map(|row| row.map(|row| row.bytes)).collect())
	}
}

impl Batch for DmlTransaction<'_> {
	fn set_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes, SetPre)>) -> Result<(), ValueError> {
		self.tx.set_with_pre(entries)
	}

	fn remove_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError> {
		self.tx.remove(entries.into_iter().map(|(key, pre)| (key, Some(pre))).collect())
	}

	fn remove_tagged(&mut self, keys: Vec<TaggedKey>) -> Result<(), ValueError> {
		self.tx.remove(keys.into_iter().map(|key| (key, None)).collect())
	}
}

impl Range for DmlTransaction<'_> {
	fn range(
		&mut self,
		range: TaggedKeyBoundRange,
		batch_size: usize,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_>, ValueError> {
		self.tx.range(range, RangeScope::All, batch_size)
	}

	fn range_rev(
		&mut self,
		range: TaggedKeyBoundRange,
		batch_size: usize,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_>, ValueError> {
		self.tx.range_rev(range, RangeScope::All, batch_size)
	}

	fn range_rev_untracked(
		&mut self,
		range: TaggedKeyBoundRange,
		batch_size: usize,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_>, ValueError> {
		self.tx.range_rev_untracked(range, RangeScope::All, batch_size)
	}

	fn mark_range(&mut self, range: TaggedKeyBoundRange) -> Result<(), ValueError> {
		self.tx.mark_range(range)
	}
}

#[cfg(test)]
mod tests;
