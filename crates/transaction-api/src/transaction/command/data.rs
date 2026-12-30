// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{
	event::EventBus,
	interface::{WithEventBus, store::MultiVersionRow},
};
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
};
use reifydb_value::error::ValueError;

use crate::{
	change::RowChange,
	counting::Counters,
	multi::{RangeScope, transaction::write::merge::Merge},
	transaction::{command::CommandTransaction, read::Read, write::Write},
};

impl CommandTransaction {
	#[inline]
	pub fn get_committed(
		&mut self,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<MultiVersionRow<TaggedKey>>>, ValueError> {
		self.check_active()?;
		Ok(self.cmd
			.as_mut()
			.unwrap()
			.get_committed(&self.context, keys)?
			.into_iter()
			.map(|v| v.map(|v| v.into_multi_version_row()))
			.collect())
	}

	#[inline]
	pub fn get_committed_or(
		&mut self,
		keys: &[TaggedKey],
		shown: &[EncodedBytes],
	) -> Result<Vec<EncodedBytes>, ValueError> {
		self.check_active()?;
		self.cmd.as_mut().unwrap().get_committed_or(&self.context, keys, shown)
	}

	#[inline]
	pub fn get(&mut self, keys: &[TaggedKey]) -> Result<Vec<Option<MultiVersionRow<TaggedKey>>>, ValueError> {
		self.check_active()?;
		Ok(self.cmd
			.as_mut()
			.unwrap()
			.get(&self.context, keys)?
			.into_iter()
			.map(|v| v.map(|v| v.into_multi_version_row()))
			.collect())
	}

	#[inline]
	pub fn get_untracked(
		&mut self,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<MultiVersionRow<TaggedKey>>>, ValueError> {
		self.check_active()?;
		Ok(self.cmd
			.as_mut()
			.unwrap()
			.get_untracked(&self.context, keys)?
			.into_iter()
			.map(|v| v.map(|v| v.into_multi_version_row()))
			.collect())
	}

	#[inline]
	pub fn contains(&mut self, keys: &[TaggedKey]) -> Result<Vec<bool>, ValueError> {
		self.check_active()?;
		self.cmd.as_mut().unwrap().contains(&self.context, keys)
	}

	#[inline]
	pub fn read_as_of_version_exclusive(&mut self, version: CommitVersion) -> Result<(), ValueError> {
		self.check_active()?;
		self.cmd.as_mut().unwrap().read_as_of_version_exclusive(version);
		Ok(())
	}

	#[inline]
	pub fn set(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError> {
		self.check_active()?;
		self.cmd.as_mut().unwrap().set(entries)
	}

	#[inline]
	pub fn merge(&mut self, entries: Vec<(TaggedKey, Merge)>) -> Result<(), ValueError> {
		self.check_active()?;
		self.cmd.as_mut().unwrap().merge(&self.context, entries)
	}

	#[inline]
	pub fn set_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes, SetPre)>) -> Result<(), ValueError> {
		self.check_active()?;
		self.cmd.as_mut().unwrap().set_with_pre(entries)
	}

	pub fn attach_counters(&mut self, counters: Counters) {
		if let Some(cmd) = self.cmd.as_mut() {
			cmd.attach_counters(counters.clone());
		}
		self.single.attach_counters(counters);
	}

	pub fn detach_counters(&mut self) {
		if let Some(cmd) = self.cmd.as_mut() {
			cmd.detach_counters();
		}
		self.single.detach_counters();
	}

	#[inline]
	pub fn reserve_writes(&mut self, additional: usize) -> Result<(), ValueError> {
		self.check_active()?;
		self.cmd.as_mut().unwrap().reserve_writes(additional);
		Ok(())
	}

	#[inline]
	pub fn remove_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError> {
		self.check_active()?;
		self.cmd.as_mut().unwrap().remove_with_pre(entries)
	}

	#[inline]
	pub fn remove(&mut self, entries: Vec<(TaggedKey, Option<EncodedBytes>)>) -> Result<(), ValueError> {
		self.check_active()?;
		self.cmd.as_mut().unwrap().remove(&self.context, entries)
	}

	#[inline]
	pub fn remove_unobserved<K: Into<TaggedKey> + Clone>(&mut self, key: &K) -> Result<(), ValueError> {
		self.check_active()?;
		self.cmd.as_mut().unwrap().remove_unobserved(&self.context, key)
	}

	#[inline]
	pub fn remove_unobserved_with_pre(
		&mut self,
		entries: Vec<(TaggedKey, EncodedBytes)>,
	) -> Result<(), ValueError> {
		self.check_active()?;
		self.cmd.as_mut().unwrap().remove_unobserved_with_pre(entries)
	}

	#[inline]
	pub fn remove_silent(&mut self, keys: Vec<TaggedKey>) -> Result<(), ValueError> {
		self.check_active()?;
		self.cmd.as_mut().unwrap().remove_silent(keys)
	}

	#[inline]
	pub fn range(
		&mut self,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_>, ValueError> {
		self.check_active()?;
		Ok(self.cmd.as_mut().unwrap().range(&self.context, range, scope, batch_size))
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
		self.check_active()?;
		Ok(self.cmd.as_mut().unwrap().range_row(&self.context, storage, start, end, scope, batch_size))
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
		self.check_active()?;
		Ok(self.cmd.as_mut().unwrap().range_partitioned_row(
			&self.context,
			storage,
			start,
			end,
			scope,
			batch_size,
		))
	}

	#[inline]
	pub fn range_persistence(
		&mut self,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_>, ValueError> {
		self.check_active()?;
		Ok(self.cmd.as_mut().unwrap().range_persistence(&self.context, range, scope, batch_size))
	}

	#[inline]
	pub fn range_rev(
		&mut self,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_>, ValueError> {
		self.check_active()?;
		Ok(self.cmd.as_mut().unwrap().range_rev(&self.context, range, scope, batch_size))
	}

	#[inline]
	pub fn range_rev_untracked(
		&mut self,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_>, ValueError> {
		self.check_active()?;
		Ok(self.cmd.as_mut().unwrap().range_rev_untracked(&self.context, range, scope, batch_size))
	}

	#[inline]
	pub fn mark_read(&mut self, key: &TaggedKey) -> Result<(), ValueError> {
		self.check_active()?;
		self.cmd.as_mut().unwrap().mark_read(key);
		Ok(())
	}

	#[inline]
	pub fn mark_range(&mut self, range: TaggedKeyBoundRange) -> Result<(), ValueError> {
		self.check_active()?;
		self.cmd.as_mut().unwrap().mark_range(range);
		Ok(())
	}

	#[inline]
	pub fn range_rev_persistence(
		&mut self,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_>, ValueError> {
		self.check_active()?;
		Ok(self.cmd.as_mut().unwrap().range_rev_persistence(&self.context, range, scope, batch_size))
	}
}

impl WithEventBus for CommandTransaction {
	fn event_bus(&self) -> &EventBus {
		&self.event_bus
	}
}

impl Read for CommandTransaction {
	#[inline]
	fn get(&mut self, keys: &[TaggedKey]) -> Result<Vec<Option<MultiVersionRow<TaggedKey>>>, ValueError> {
		CommandTransaction::get(self, keys)
	}
	#[inline]
	fn get_committed_or(
		&mut self,
		keys: &[TaggedKey],
		shown: &[EncodedBytes],
	) -> Result<Vec<EncodedBytes>, ValueError> {
		CommandTransaction::get_committed_or(self, keys, shown)
	}
}

impl Write for CommandTransaction {
	#[inline]
	fn set(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError> {
		CommandTransaction::set(self, entries)
	}
	#[inline]
	fn merge(&mut self, entries: Vec<(TaggedKey, Merge)>) -> Result<(), ValueError> {
		CommandTransaction::merge(self, entries)
	}
	#[inline]
	fn set_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes, SetPre)>) -> Result<(), ValueError> {
		CommandTransaction::set_with_pre(self, entries)
	}
	#[inline]
	fn remove(&mut self, entries: Vec<(TaggedKey, Option<EncodedBytes>)>) -> Result<(), ValueError> {
		CommandTransaction::remove(self, entries)
	}
	#[inline]
	fn track_row_change(&mut self, changes: &[RowChange]) {
		CommandTransaction::track_row_change(self, changes)
	}
	#[inline]
	fn track_flow_change(&mut self, change: Change) {
		CommandTransaction::track_flow_change(self, change)
	}
	#[inline]
	fn wants_flow_diff(&self, object: ObjectId) -> bool {
		CommandTransaction::wants_flow_diff(self, object)
	}
	#[inline]
	fn touch_flow_object(&mut self, object: ObjectId) {
		CommandTransaction::touch_flow_object(self, object)
	}
}
