// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{borrow::Cow, collections::BTreeSet, ops::Bound};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_flow_window::{
	state::{forget_pass::IdentityForgetPass, forget_pass_outcome::ForgetPassOutcome},
	timer::Timer,
};
use reifydb_model::{
	actors::pending::PendingWrite,
	interface::{catalog::flow::OperatorId, change::BatchPlace},
	key::{
		any::TaggedKey,
		operator::state::{
			GroupStateKey, KeyspaceId, group::GroupId, group_key::GroupStateRange, mask::KeyspaceMask,
		},
	},
	state::{
		batch::StateBatch,
		operator_queue::{OperatorQueueAccess, OperatorQueueEntry},
		timer::{GroupSweep, ScannedCell, StateStore, TimerKind, TimerMove, TimerStore},
	},
};
use reifydb_store_operator::api::StateRead;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::{
	engine::cell_scans::read_queued_cells,
	error::FlowAsyncError,
	operator::host::{TxnHostContext, managed_group},
	timer::extension::TimerExtension,
	transaction::{
		FlowTransaction,
		forget_pass::ForgetPassExtension,
		operator_queue::OperatorQueueExtension,
		row_number::RowNumberExtension,
		state::{StateExtension, StateRange},
	},
};

impl<T: FlowTransaction> TimerStore for TxnHostContext<'_, T> {
	fn arm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		let operator = self.timer_operator()?;
		self.txn.arm_timer(
			operator,
			&Timer {
				due,
				kind,
				key: key.clone(),
			},
		)
	}

	fn disarm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		let operator = self.timer_operator()?;
		self.txn.disarm_timer(
			operator,
			&Timer {
				due,
				kind,
				key: key.clone(),
			},
		)
	}

	fn flow_watermark(&mut self) -> Result<Option<DateTime>, ValueError> {
		Ok(self.txn.flow_watermark())
	}

	fn rearm_timers(&mut self, kind: TimerKind, moves: &[TimerMove]) -> Result<(), ValueError> {
		self.txn.rearm_timers(self.timer_operator()?, kind, moves)
	}
}

impl<T: FlowTransaction> OperatorQueueAccess for TxnHostContext<'_, T> {
	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), ValueError> {
		self.txn.operator_queue_push(self.target, queue, rows);
		Ok(())
	}

	fn operator_queue_pop(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		Ok(self.txn.operator_queue_pop(self.target, queue, from, through, limit))
	}

	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, ValueError> {
		Ok(self.txn.operator_queue_first(self.target, queue, from))
	}

	fn operator_queue_peek(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		Ok(self.txn.operator_queue_peek(self.target, queue, from, limit))
	}

	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		self.txn.operator_queue_remove(self.target, queue, keys);
		Ok(())
	}
}

impl<T: FlowTransaction> StateStore for TxnHostContext<'_, T> {
	fn state_forgets_groups(&self) -> bool {
		self.txn.operator_store().forgets_groups()
	}

	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
		self.txn.state_get(self.target, keys)
	}

	fn state_classify(&mut self, key: &GroupStateKey, exists: bool) {
		self.txn.state_classify(self.target, key, exists);
	}

	fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), ValueError> {
		self.txn.state_remove(self.target, keys)
	}

	fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, ValueError> {
		self.txn.state_batch(self.target, keys)
	}

	fn state_set(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), ValueError> {
		let groups: BTreeSet<GroupId> = rows.iter().filter_map(|(key, _)| managed_group(key)).collect();
		self.txn.state_set(self.target, rows)?;
		self.arm_forget_passes(&groups)
	}

	fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), ValueError> {
		let groups: BTreeSet<GroupId> = (0..batch.len())
			.filter(|&slot| matches!(batch.op(slot), Some(PendingWrite::Set(_))))
			.filter_map(|slot| managed_group(batch.key(slot)))
			.collect();
		self.txn.state_write_batch(self.target, batch)?;
		self.arm_forget_passes(&groups)
	}

	fn state_page_inner(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		let batch = self.txn.state_range(
			self.target,
			StateRange {
				range,
				limit,
				site: "operator::host_page",
			},
		)?;
		let mut out = Vec::with_capacity(batch.items.len());
		for r in batch.items {
			out.push((framed_state_key(self.target, &r.key)?, EncodedPodRow::from(r.bytes)));
		}
		Ok(out)
	}

	fn group_sweep(
		&mut self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<GroupSweep, ValueError> {
		let batch = self.txn.state_group_range(self.target, groups, limit, keyspaces)?;
		let mut rows = Vec::with_capacity(batch.items.len());
		for r in batch.items {
			rows.push((framed_state_key(self.target, &r.key)?, EncodedPodRow::from(r.bytes)));
		}
		Ok(GroupSweep {
			rows,
			complete: !batch.has_more,
		})
	}

	fn take_scanned_cells(&mut self) -> Result<Vec<ScannedCell>, ValueError> {
		match self.cell_scans.as_deref_mut() {
			Some(scans) => scans.take(self.txn, self.operator),
			None => read_queued_cells(self.txn, self.operator),
		}
	}

	fn state_last(&mut self, range: GroupStateRange) -> Result<Option<(GroupStateKey, EncodedPodRow)>, ValueError> {
		let Some(r) = self.txn.state_last(self.target, range)? else {
			return Ok(None);
		};
		Ok(Some((framed_state_key(self.target, &r.key)?, EncodedPodRow::from(r.bytes))))
	}

	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		self.txn.get_or_create_row_numbers(self.target, group, keys)
	}

	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		self.txn.get_or_create_row_numbers_for_groups(self.target, groups)
	}

	fn get_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<RowNumber>>, ValueError> {
		self.txn.get_row_numbers(self.target, group, keys)
	}

	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		self.txn.remove_row_number(self.target, group, keys)
	}

	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		self.txn.remove_row_number_for_group(self.target, groups)
	}

	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, ValueError> {
		self.txn.mint_row_numbers(self.target, count)
	}

	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		self.txn.get_row_numbers_for_groups(self.target, groups)
	}

	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), ValueError> {
		self.txn.set_row_numbers_for_groups(self.target, rows)
	}

	fn batch_time(&self) -> DateTime {
		self.batch_time
	}

	fn batch_place(&self) -> BatchPlace {
		self.batch_place
	}
}

impl<T: FlowTransaction> IdentityForgetPass for TxnHostContext<'_, T> {
	fn forget_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, ValueError> {
		self.txn.forget_group_identities(self.target, groups, limit)
	}

	fn forget_at_flush(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		self.txn.pending_mut().forget_at_flush(self.target, groups);
		Ok(())
	}

	fn group_sweep_identity(&mut self, groups: &[GroupId], limit: usize) -> Result<Option<GroupSweep>, ValueError> {
		let whole =
			KeyspaceMask::of((KeyspaceId::HIGHEST_DATA + 1..=KeyspaceId::NODE_COUNTER.0).map(KeyspaceId));
		StateStore::group_sweep(self, groups, limit, whole).map(Some)
	}
}

pub(crate) fn framed_state_key(operator: OperatorId, key: &TaggedKey) -> Result<GroupStateKey, ValueError> {
	if let TaggedKey::OperatorState(decoded) = key
		&& let Some(inner) = GroupStateKey::from_framed(decoded.inner())
	{
		return Ok(inner);
	}
	Err(FlowAsyncError::StateKeyUnframed {
		operator,
		key: key.encode(),
	}
	.into())
}

pub(crate) fn range_site(range: &GroupStateRange) -> &'static str {
	match range {
		GroupStateRange::Keyspace {
			keyspace,
			..
		} => match keyspace.name() {
			Cow::Borrowed(name) => name,
			Cow::Owned(_) => "operator::host_range",
		},
		GroupStateRange::Group(_) | GroupStateRange::GroupData(_) | GroupStateRange::GroupIdentity(_) => {
			"operator::host_sweep"
		}
	}
}
