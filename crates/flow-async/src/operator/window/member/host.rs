// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_flow_window::{
	driver::store::WindowStore,
	state::{forget_pass::IdentityForgetPass, forget_pass_outcome::ForgetPassOutcome},
};
use reifydb_model::{
	interface::{catalog::flow::OperatorId, change::BatchPlace},
	key::operator::state::{
		GroupStateKey, KeyspaceId, group::GroupId, group_key::GroupStateRange, mask::KeyspaceMask,
	},
	state::{
		batch::StateBatch,
		operator_queue::{OperatorQueueAccess, OperatorQueueEntry},
		timer::{GroupSweep, ScannedCell, StateStore, TimerKind, TimerMove, TimerStore, member_timer_key},
	},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::operator::host::HostContext;

pub(crate) struct MemberHost<'a> {
	host: &'a mut dyn HostContext,
	node: OperatorId,
	state: OperatorId,
	index: u8,
}

pub(crate) fn on_member<T>(
	host: &mut dyn HostContext,
	node: OperatorId,
	state: OperatorId,
	index: u8,
	work: impl FnOnce(&mut dyn WindowStore) -> Result<T, ValueError>,
) -> Result<T, ValueError> {
	host.state_target(state)?;
	let result = work(&mut MemberHost {
		host: &mut *host,
		node,
		state,
		index,
	});
	let restored = host.state_target(node);
	let value = result?;
	restored?;
	Ok(value)
}

impl MemberHost<'_> {
	fn on_node<T>(
		&mut self,
		call: impl FnOnce(&mut dyn HostContext) -> Result<T, ValueError>,
	) -> Result<T, ValueError> {
		self.host.state_target(self.node)?;
		let result = call(&mut *self.host);
		let restored = self.host.state_target(self.state);
		let value = result?;
		restored?;
		Ok(value)
	}
}

impl TimerStore for MemberHost<'_> {
	fn arm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		let key = member_timer_key(self.index, key);
		self.on_node(|host| host.arm_timer(due, kind, &key))
	}

	fn disarm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		let key = member_timer_key(self.index, key);
		self.on_node(|host| host.disarm_timer(due, kind, &key))
	}

	fn flow_watermark(&mut self) -> Result<Option<DateTime>, ValueError> {
		self.host.flow_watermark()
	}

	fn forget_pass_kind(&self) -> TimerKind {
		self.host.forget_pass_kind()
	}

	fn rearm_timers(&mut self, kind: TimerKind, moves: &[TimerMove]) -> Result<(), ValueError> {
		let moves: Vec<TimerMove> = moves
			.iter()
			.map(|timer| TimerMove {
				key: member_timer_key(self.index, &timer.key),
				before: timer.before,
				after: timer.after,
			})
			.collect();
		self.on_node(|host| host.rearm_timers(kind, &moves))
	}
}

impl IdentityForgetPass for MemberHost<'_> {
	fn forget_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, ValueError> {
		self.host.forget_identities(groups, limit)
	}

	fn forget_at_flush(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		self.host.forget_at_flush(groups)
	}
}

impl OperatorQueueAccess for MemberHost<'_> {
	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), ValueError> {
		self.host.operator_queue_push(queue, rows)
	}

	fn operator_queue_pop(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		self.host.operator_queue_pop(queue, from, through, limit)
	}

	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, ValueError> {
		self.host.operator_queue_first(queue, from)
	}

	fn operator_queue_peek(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		self.host.operator_queue_peek(queue, from, limit)
	}

	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		self.host.operator_queue_remove(queue, keys)
	}
}

impl StateStore for MemberHost<'_> {
	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
		self.host.state_get(keys)
	}

	fn state_classify(&mut self, key: &GroupStateKey, exists: bool) {
		self.host.state_classify(key, exists);
	}

	fn state_forgets_groups(&self) -> bool {
		self.host.state_forgets_groups()
	}

	fn state_set(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), ValueError> {
		self.host.state_set(rows)
	}

	fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), ValueError> {
		self.host.state_remove(keys)
	}

	fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, ValueError> {
		self.host.state_batch(keys)
	}

	fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), ValueError> {
		self.host.state_write_batch(batch)
	}

	fn state_page_inner(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.host.state_page_inner(range, limit)
	}

	fn group_sweep(
		&mut self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<GroupSweep, ValueError> {
		self.host.group_sweep(groups, limit, keyspaces)
	}

	fn take_scanned_cells(&mut self) -> Result<Vec<ScannedCell>, ValueError> {
		self.host.take_scanned_cells()
	}

	fn state_last(&mut self, range: GroupStateRange) -> Result<Option<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.host.state_last(range)
	}

	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		self.host.get_or_create_row_numbers(group, keys)
	}

	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		self.host.get_or_create_row_numbers_for_groups(groups)
	}

	fn get_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<RowNumber>>, ValueError> {
		self.host.get_row_numbers(group, keys)
	}

	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		self.host.remove_row_number(group, keys)
	}

	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		self.host.remove_row_number_for_group(groups)
	}

	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, ValueError> {
		self.host.mint_row_numbers(count)
	}

	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		self.host.get_row_numbers_for_groups(groups)
	}

	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), ValueError> {
		self.host.set_row_numbers_for_groups(rows)
	}

	fn batch_time(&self) -> DateTime {
		self.host.batch_time()
	}

	fn batch_place(&self) -> BatchPlace {
		self.host.batch_place()
	}
}
