// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::row::{bytes::EncodedBytes, layout::RowLayout, view::Row};
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::{
	common::CommitVersion,
	delta::SetPre,
	interface::{
		catalog::{object::ObjectId, storage::StorageId},
		change::Change,
	},
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		row::{StorageRowKey, partitioned::StoragePartitionedRowKey},
	},
	testing::{CapturedEvent, CapturedInvocation},
};
use reifydb_value::error::ValueError;

use crate::{
	change::RowChange,
	multi::{RangeScope, transaction::write::merge::Merge},
	transaction::{Transaction, write::Write},
};

impl<'a> Transaction<'a> {
	pub fn get_committed(
		&mut self,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<MultiVersionRow<TaggedKey>>>, ValueError> {
		match self {
			Transaction::Command(txn) => txn.get_committed(keys),
			Transaction::Admin(txn) => txn.get_committed(keys),
			Transaction::Query(txn) => txn.get(keys),
			Transaction::Test(t) => t.inner.get_committed(keys),
		}
	}

	pub fn get_committed_or(
		&mut self,
		keys: &[TaggedKey],
		shown: &[EncodedBytes],
	) -> Result<Vec<EncodedBytes>, ValueError> {
		match self {
			Transaction::Command(txn) => txn.get_committed_or(keys, shown),
			Transaction::Admin(txn) => txn.get_committed_or(keys, shown),
			Transaction::Query(_) => Ok(shown.to_vec()),
			Transaction::Test(t) => t.inner.get_committed_or(keys, shown),
		}
	}

	pub fn get(&mut self, keys: &[TaggedKey]) -> Result<Vec<Option<MultiVersionRow<TaggedKey>>>, ValueError> {
		match self {
			Transaction::Command(txn) => txn.get(keys),
			Transaction::Admin(txn) => txn.get(keys),
			Transaction::Query(txn) => txn.get(keys),
			Transaction::Test(t) => t.inner.get(keys),
		}
	}

	pub fn get_untracked(
		&mut self,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<MultiVersionRow<TaggedKey>>>, ValueError> {
		match self {
			Transaction::Command(txn) => txn.get_untracked(keys),
			Transaction::Admin(txn) => txn.get_untracked(keys),
			Transaction::Query(txn) => txn.get(keys),
			Transaction::Test(t) => t.inner.get_untracked(keys),
		}
	}

	pub fn contains(&mut self, keys: &[TaggedKey]) -> Result<Vec<bool>, ValueError> {
		match self {
			Transaction::Command(txn) => txn.contains(keys),
			Transaction::Admin(txn) => txn.contains(keys),
			Transaction::Query(txn) => txn.contains(keys),
			Transaction::Test(t) => t.inner.contains(keys),
		}
	}

	pub fn read_as_of_version_exclusive(&mut self, version: CommitVersion) -> Result<(), ValueError> {
		match self {
			Transaction::Command(txn) => txn.read_as_of_version_exclusive(version),
			Transaction::Admin(txn) => txn.read_as_of_version_exclusive(version),
			Transaction::Query(txn) => txn.read_as_of_version_exclusive(version),
			Transaction::Test(t) => t.inner.read_as_of_version_exclusive(version),
		}
	}

	pub fn range(
		&mut self,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_>, ValueError> {
		match self {
			Transaction::Command(txn) => txn.range(range, scope, batch_size),
			Transaction::Admin(txn) => txn.range(range, scope, batch_size),
			Transaction::Query(txn) => Ok(txn.range(range, scope, batch_size)),
			Transaction::Test(t) => t.inner.range(range, scope, batch_size),
		}
	}

	pub fn range_row(
		&mut self,
		storage: StorageId,
		start: Bound<StorageRowKey>,
		end: Bound<StorageRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<StorageRowKey>, ValueError>> + Send + '_>, ValueError>
	{
		match self {
			Transaction::Command(txn) => txn.range_row(storage, start, end, scope, batch_size),
			Transaction::Admin(txn) => txn.range_row(storage, start, end, scope, batch_size),
			Transaction::Query(txn) => Ok(txn.range_row(storage, start, end, scope, batch_size)),
			Transaction::Test(t) => t.inner.range_row(storage, start, end, scope, batch_size),
		}
	}

	#[inline]
	pub fn range_partitioned_row(
		&mut self,
		storage: StorageId,
		start: Bound<StoragePartitionedRowKey>,
		end: Bound<StoragePartitionedRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> Result<
		Box<dyn Iterator<Item = Result<MultiVersionRow<StoragePartitionedRowKey>, ValueError>> + Send + '_>,
		ValueError,
	> {
		match self {
			Transaction::Command(txn) => txn.range_partitioned_row(storage, start, end, scope, batch_size),
			Transaction::Admin(txn) => txn.range_partitioned_row(storage, start, end, scope, batch_size),
			Transaction::Query(txn) => {
				Ok(txn.range_partitioned_row(storage, start, end, scope, batch_size))
			}
			Transaction::Test(t) => t.inner.range_partitioned_row(storage, start, end, scope, batch_size),
		}
	}

	pub fn range_rev(
		&mut self,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_>, ValueError> {
		match self {
			Transaction::Command(txn) => txn.range_rev(range, scope, batch_size),
			Transaction::Admin(txn) => txn.range_rev(range, scope, batch_size),
			Transaction::Query(txn) => Ok(txn.range_rev(range, scope, batch_size)),
			Transaction::Test(t) => t.inner.range_rev(range, scope, batch_size),
		}
	}

	pub fn range_rev_untracked(
		&mut self,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_>, ValueError> {
		match self {
			Transaction::Command(txn) => txn.range_rev_untracked(range, scope, batch_size),
			Transaction::Admin(txn) => txn.range_rev_untracked(range, scope, batch_size),
			Transaction::Query(txn) => Ok(txn.range_rev(range, scope, batch_size)),
			Transaction::Test(t) => t.inner.range_rev_untracked(range, scope, batch_size),
		}
	}

	pub fn mark_read(&mut self, key: &TaggedKey) -> Result<(), ValueError> {
		match self {
			Transaction::Command(txn) => txn.mark_read(key),
			Transaction::Admin(txn) => txn.mark_read(key),
			Transaction::Query(_) => Ok(()),
			Transaction::Test(t) => t.inner.mark_read(key),
		}
	}

	pub fn mark_range(&mut self, range: TaggedKeyBoundRange) -> Result<(), ValueError> {
		match self {
			Transaction::Command(txn) => txn.mark_range(range),
			Transaction::Admin(txn) => txn.mark_range(range),
			Transaction::Query(_) => Ok(()),
			Transaction::Test(t) => t.inner.mark_range(range),
		}
	}
}

impl<'a> Transaction<'a> {
	fn write_ops(&mut self) -> &mut dyn Write {
		match self {
			Transaction::Command(txn) => &mut **txn,
			Transaction::Admin(txn) => &mut **txn,
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
			Transaction::Test(t) => &mut *t.inner,
		}
	}

	pub fn set(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError> {
		Write::set(self.write_ops(), entries)
	}

	pub fn merge(&mut self, entries: Vec<(TaggedKey, Merge)>) -> Result<(), ValueError> {
		Write::merge(self.write_ops(), entries)
	}

	pub fn set_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes, SetPre)>) -> Result<(), ValueError> {
		Write::set_with_pre(self.write_ops(), entries)
	}

	pub fn remove(&mut self, entries: Vec<(TaggedKey, Option<EncodedBytes>)>) -> Result<(), ValueError> {
		Write::remove(self.write_ops(), entries)
	}

	pub fn track_row_change(&mut self, changes: &[RowChange]) {
		Write::track_row_change(self.write_ops(), changes)
	}

	pub fn track_flow_change(&mut self, change: Change) {
		Write::track_flow_change(self.write_ops(), change)
	}

	pub fn wants_flow_diff(&self, object: ObjectId) -> bool {
		match self {
			Transaction::Command(txn) => txn.wants_flow_diff(object),
			Transaction::Admin(txn) => txn.wants_flow_diff(object),
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
			Transaction::Test(t) => t.inner.wants_flow_diff(object),
		}
	}

	pub fn touch_flow_object(&mut self, object: ObjectId) {
		Write::touch_flow_object(self.write_ops(), object)
	}

	pub fn record_test_event(
		&mut self,
		namespace: String,
		event: String,
		variant: String,
		depth: u8,
		layout: RowLayout,
		row: Row,
	) {
		if let Transaction::Test(t) = self {
			*t.event_seq += 1;
			t.events.push(CapturedEvent {
				sequence: *t.event_seq,
				namespace,
				event,
				variant,
				depth,
				layout,
				row,
			});
		}
	}

	pub fn record_test_handler(&mut self, mut invocation: CapturedInvocation) {
		if let Transaction::Test(t) = self {
			*t.handler_seq += 1;
			invocation.sequence = *t.handler_seq;
			t.invocations.push(invocation);
		}
	}
}
