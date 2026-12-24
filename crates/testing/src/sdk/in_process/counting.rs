// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Bound};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow, shape::RowShape},
};
use reifydb_flow::txn::{Intern, Resolve};
use reifydb_flow_async::{
	operator::host::{HostContext, TxnHostContext},
	transaction::{FlowTransaction, LookupAt, join_forget::JoinDueEntry},
};
use reifydb_flow_window::state::{forget_pass::IdentityForgetPass, forget_pass_outcome::ForgetPassOutcome};
use reifydb_model::{
	common::{CommitVersion, SourceVersion},
	interface::{
		catalog::{
			config::ConfigKey, dictionary::Dictionary, flow::OperatorId, id::object::ViewId,
			storage::StorageId,
		},
		change::BatchPlace,
	},
	key::operator::{
		keyspace::join::JoinRowMappingKey,
		state::{GroupStateKey, KeyspaceId, group::GroupId, group_key::GroupStateRange, mask::KeyspaceMask},
	},
	state::{
		batch::StateBatch,
		operator_queue::{OperatorQueueAccess, OperatorQueueEntry},
		timer::{GroupSweep, ScannedCell, StateStore, TimerKind, TimerMove, TimerStore},
	},
};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		dictionary::{DictionaryEntryId, DictionaryId},
		partition::Partition,
		row_number::RowNumber,
		value_type::ValueType,
	},
};

pub type Call = (&'static str, usize);

pub(crate) fn drop_host_only_calls(calls: &mut Vec<Call>) {
	calls.retain(|(name, _)| *name != "dictionary_id_type");
}

pub struct CountingHost<'a, T: FlowTransaction> {
	inner: TxnHostContext<'a, T>,
	calls: &'a mut Vec<Call>,
}

impl<'a, T: FlowTransaction> CountingHost<'a, T> {
	pub fn new(inner: TxnHostContext<'a, T>, calls: &'a mut Vec<Call>) -> Self {
		Self {
			inner,
			calls,
		}
	}

	fn record(&mut self, name: &'static str, size: usize) {
		self.calls.push((name, size));
	}
}

impl<T: FlowTransaction> TimerStore for CountingHost<'_, T> {
	fn rearm_timers(&mut self, kind: TimerKind, moves: &[TimerMove]) -> Result<(), ValueError> {
		self.record("rearm_timers", moves.len());
		self.inner.rearm_timers(kind, moves)
	}

	fn arm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		self.record("arm_timer", 1);
		self.inner.arm_timer(due, kind, key)
	}

	fn disarm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		self.record("disarm_timer", 1);
		self.inner.disarm_timer(due, kind, key)
	}

	fn flow_watermark(&mut self) -> Result<Option<DateTime>, ValueError> {
		self.record("flow_watermark", 1);
		self.inner.flow_watermark()
	}
}

impl<T: FlowTransaction> OperatorQueueAccess for CountingHost<'_, T> {
	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), ValueError> {
		self.record("operator_queue_push", rows.len());
		self.inner.operator_queue_push(queue, rows)
	}

	fn operator_queue_pop(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		let popped = self.inner.operator_queue_pop(queue, from, through, limit)?;
		self.record("operator_queue_pop", popped.len());
		Ok(popped)
	}

	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, ValueError> {
		self.record("operator_queue_first", 1);
		self.inner.operator_queue_first(queue, from)
	}

	fn operator_queue_peek(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		let peeked = self.inner.operator_queue_peek(queue, from, limit)?;
		self.record("operator_queue_peek", peeked.len());
		Ok(peeked)
	}

	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		self.record("operator_queue_remove", keys.len());
		self.inner.operator_queue_remove(queue, keys)
	}
}

impl<T: FlowTransaction> StateStore for CountingHost<'_, T> {
	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
		self.record("state_get", keys.len());
		self.inner.state_get(keys)
	}

	fn state_classify(&mut self, key: &GroupStateKey, exists: bool) {
		self.inner.state_classify(key, exists)
	}

	fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), ValueError> {
		self.record("state_remove", keys.len());
		self.inner.state_remove(keys)
	}

	fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, ValueError> {
		self.record("state_batch", keys.len());
		self.inner.state_batch(keys)
	}

	fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), ValueError> {
		self.record("state_write_batch", batch.len());
		self.inner.state_write_batch(batch)
	}

	fn state_set(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), ValueError> {
		self.record("state_set", rows.len());
		self.inner.state_set(rows)
	}

	fn state_page(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.record("state_page", 1);
		self.inner.state_page(range, limit)
	}

	fn state_page_inner(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.record("state_page_inner", 1);
		self.inner.state_page_inner(range, limit)
	}

	fn group_sweep(
		&mut self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<GroupSweep, ValueError> {
		self.record("group_sweep", groups.len());
		self.record("group_sweep_limit", limit);
		self.inner.group_sweep(groups, limit, keyspaces)
	}

	fn remove_root_siblings(&mut self, swept: &[(GroupStateKey, EncodedPodRow)]) -> Result<(), ValueError> {
		self.record("remove_root_siblings", swept.len());
		self.inner.remove_root_siblings(swept)
	}

	fn take_scanned_cells(&mut self) -> Result<Vec<ScannedCell>, ValueError> {
		let cells = self.inner.take_scanned_cells()?;
		self.record("take_scanned_cells", cells.len());
		Ok(cells)
	}

	fn state_last(&mut self, range: GroupStateRange) -> Result<Option<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.record("state_last", 1);
		self.inner.state_last(range)
	}

	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		self.record("get_or_create_row_numbers", keys.len());
		self.inner.get_or_create_row_numbers(group, keys)
	}

	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		self.record("get_or_create_row_numbers_for_groups", groups.len());
		self.inner.get_or_create_row_numbers_for_groups(groups)
	}

	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, ValueError> {
		self.record("mint_row_numbers", count);
		self.inner.mint_row_numbers(count)
	}

	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		self.record("get_row_numbers_for_groups", groups.len());
		self.inner.get_row_numbers_for_groups(groups)
	}

	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), ValueError> {
		self.record("set_row_numbers_for_groups", rows.len());
		self.inner.set_row_numbers_for_groups(rows)
	}

	fn get_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<RowNumber>>, ValueError> {
		self.record("get_row_numbers", keys.len());
		self.inner.get_row_numbers(group, keys)
	}

	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		self.record("remove_row_number", keys.len());
		self.inner.remove_row_number(group, keys)
	}

	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		self.record("remove_row_number_for_group", groups.len());
		self.inner.remove_row_number_for_group(groups)
	}

	fn batch_time(&self) -> DateTime {
		self.inner.batch_time()
	}

	fn batch_place(&self) -> BatchPlace {
		self.inner.batch_place()
	}
}

impl<T: FlowTransaction> IdentityForgetPass for CountingHost<'_, T> {
	fn forget_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, ValueError> {
		self.record("forget_identities", groups.len());
		self.inner.forget_identities(groups, limit)
	}

	fn forget_at_flush(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		self.record("forget_at_flush", groups.len());
		self.inner.forget_at_flush(groups)
	}
}

impl<T: FlowTransaction> Resolve for CountingHost<'_, T> {
	fn dictionary(&mut self, id: DictionaryId) -> Result<Option<Dictionary>, ValueError> {
		self.record("dictionary", 1);
		self.inner.dictionary(id)
	}

	fn resolve(
		&mut self,
		dictionary: &Dictionary,
		ids: &[DictionaryEntryId],
	) -> Result<Vec<Option<Value>>, ValueError> {
		self.record("resolve", ids.len());
		self.inner.resolve(dictionary, ids)
	}
}

impl<T: FlowTransaction + Intern> HostContext for CountingHost<'_, T> {
	fn version(&self) -> CommitVersion {
		self.inner.version()
	}

	fn state_target(&mut self, operator: OperatorId) -> Result<(), ValueError> {
		self.inner.state_target(operator)
	}

	fn now(&self) -> DateTime {
		self.inner.now()
	}

	fn disarm_timer_by_key(&mut self, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		self.record("disarm_timer_by_key", 1);
		self.inner.disarm_timer_by_key(kind, key)
	}

	fn join_forget_arm(&mut self, side: u8, rows: &[(GroupId, RowNumber, DateTime)]) -> Result<(), ValueError> {
		self.record("join_forget_arm", rows.len());
		self.inner.join_forget_arm(side, rows)
	}

	fn join_forget_clear(
		&mut self,
		side: u8,
		rows: &[(GroupId, RowNumber)],
	) -> Result<Vec<Option<DateTime>>, ValueError> {
		self.record("join_forget_clear", rows.len());
		self.inner.join_forget_clear(side, rows)
	}

	fn join_forget_free(&mut self, entries: &[JoinDueEntry]) -> Result<(), ValueError> {
		self.record("join_forget_free", entries.len());
		self.inner.join_forget_free(entries)
	}

	fn join_forget_min(&mut self) -> Result<Option<DateTime>, ValueError> {
		self.record("join_forget_min", 1);
		self.inner.join_forget_min()
	}

	fn join_due_pop(&mut self, at: DateTime, budget: usize) -> Result<Vec<JoinDueEntry>, ValueError> {
		self.record("join_due_pop", 1);
		self.inner.join_due_pop(at, budget)
	}

	fn config_uint64(&self, key: ConfigKey) -> u64 {
		self.inner.config_uint64(key)
	}

	fn row_shape_cache(&mut self) -> &mut HashMap<EncodedKey, RowShape> {
		self.inner.row_shape_cache()
	}

	fn state_range(&mut self, range: GroupStateRange) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.record("state_range", 1);
		self.inner.state_range(range)
	}

	fn state_range_limited(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.record("state_range_limited", 1);
		self.inner.state_range_limited(range, limit)
	}

	fn state_range_limited_visit(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
		visit: &mut dyn FnMut(GroupStateKey, EncodedPodRow) -> Result<(), ValueError>,
	) -> Result<(), ValueError> {
		self.record("state_range_limited_visit", 1);
		self.inner.state_range_limited_visit(range, limit, visit)
	}

	fn forget_group_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, ValueError> {
		self.record("forget_group_identities", groups.len());
		self.inner.forget_group_identities(groups, limit)
	}

	fn get_join_row_numbers(&mut self, keys: &[JoinRowMappingKey]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		self.record("get_join_row_numbers", keys.len());
		self.inner.get_join_row_numbers(keys)
	}

	fn get_or_create_join_row_numbers(
		&mut self,
		keys: &[JoinRowMappingKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		self.record("get_or_create_join_row_numbers", keys.len());
		self.inner.get_or_create_join_row_numbers(keys)
	}

	fn remove_join_row_numbers(&mut self, keys: &[JoinRowMappingKey]) -> Result<(), ValueError> {
		self.record("remove_join_row_numbers", keys.len());
		self.inner.remove_join_row_numbers(keys)
	}

	fn remove_join_row_numbers_for_left(&mut self, tag: u8, left: u64) -> Result<(), ValueError> {
		self.record("remove_join_row_numbers_for_left", 1);
		self.inner.remove_join_row_numbers_for_left(tag, left)
	}

	fn dictionary_id_type(&mut self, dictionary: DictionaryId) -> Option<ValueType> {
		self.record("dictionary_id_type", 1);
		self.inner.dictionary_id_type(dictionary)
	}

	fn dictionary_find(
		&mut self,
		dictionary: DictionaryId,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
		self.record("dictionary_find", values.len());
		self.inner.dictionary_find(dictionary, values)
	}

	fn dictionary_get(
		&mut self,
		dictionary: DictionaryId,
		ids: &[DictionaryEntryId],
	) -> Result<Vec<Option<Value>>, ValueError> {
		self.record("dictionary_get", ids.len());
		self.inner.dictionary_get(dictionary, ids)
	}

	fn dictionary_intern(
		&mut self,
		dictionary: &Dictionary,
		values: &[Value],
	) -> Result<Vec<DictionaryEntryId>, ValueError> {
		self.record("dictionary_intern", values.len());
		self.inner.dictionary_intern(dictionary, values)
	}

	fn lookup_read(
		&mut self,
		storage: StorageId,
		version: CommitVersion,
		partitions: &[Partition],
	) -> Result<Vec<Option<(RowNumber, EncodedBytes)>>, ValueError> {
		self.record("lookup_read", partitions.len());
		self.inner.lookup_read(storage, version, partitions)
	}

	fn lookup_view_read(&self, view: ViewId, source: SourceVersion) -> LookupAt {
		self.inner.lookup_view_read(view, source)
	}

	fn lookup_read_at(
		&mut self,
		storage: StorageId,
		at: LookupAt,
		partitions: &[Partition],
	) -> Result<Vec<Option<(RowNumber, EncodedBytes)>>, ValueError> {
		self.record("lookup_read", partitions.len());
		self.inner.lookup_read_at(storage, at, partitions)
	}

	fn lookup_floor(&self) -> Option<CommitVersion> {
		self.inner.lookup_floor()
	}
}
