// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_flow_window::state::{forget_pass::IdentityForgetPass, forget_pass_outcome::ForgetPassOutcome};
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

use crate::flow::operator::{context::GuestContext, windowed::guest_as_host::GuestAsHost};

pub struct MemberStore<'a, C: GuestContext> {
	ctx: &'a mut C,
	state: OperatorId,
	index: u8,
}

impl<'a, C: GuestContext> MemberStore<'a, C> {
	pub fn new(ctx: &'a mut C, state: OperatorId, index: u8) -> Self {
		Self {
			ctx,
			state,
			index,
		}
	}

	pub fn state(&self) -> OperatorId {
		self.state
	}

	pub fn index(&self) -> u8 {
		self.index
	}

	fn on_state<R>(
		&mut self,
		call: impl FnOnce(&mut GuestAsHost<'_, C>) -> Result<R, ValueError>,
	) -> Result<R, ValueError> {
		let node = self.ctx.operator_id();
		self.ctx.state_target(self.state)?;
		let result = call(&mut GuestAsHost(&mut *self.ctx));
		let restored = self.ctx.state_target(node);
		let value = result?;
		restored?;
		Ok(value)
	}

	fn on_node(&mut self) -> GuestAsHost<'_, C> {
		GuestAsHost(&mut *self.ctx)
	}
}

impl<C: GuestContext> TimerStore for MemberStore<'_, C> {
	fn arm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		let key = member_timer_key(self.index, key);
		self.on_node().arm_timer(due, kind, &key)
	}

	fn disarm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		let key = member_timer_key(self.index, key);
		self.on_node().disarm_timer(due, kind, &key)
	}

	fn forget_pass_kind(&self) -> TimerKind {
		TimerKind::Tick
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
		self.on_node().rearm_timers(kind, &moves)
	}

	fn flow_watermark(&mut self) -> Result<Option<DateTime>, ValueError> {
		self.on_node().flow_watermark()
	}
}

impl<C: GuestContext> IdentityForgetPass for MemberStore<'_, C> {
	fn forget_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, ValueError> {
		self.on_state(|store| store.forget_identities(groups, limit))
	}

	fn forget_at_flush(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		self.on_state(|store| store.forget_at_flush(groups))
	}
}

impl<C: GuestContext> OperatorQueueAccess for MemberStore<'_, C> {
	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), ValueError> {
		self.on_state(|store| store.operator_queue_push(queue, rows))
	}

	fn operator_queue_pop(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		self.on_state(|store| store.operator_queue_pop(queue, from, through, limit))
	}

	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, ValueError> {
		self.on_state(|store| store.operator_queue_first(queue, from))
	}

	fn operator_queue_peek(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		self.on_state(|store| store.operator_queue_peek(queue, from, limit))
	}

	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		self.on_state(|store| store.operator_queue_remove(queue, keys))
	}
}

impl<C: GuestContext> StateStore for MemberStore<'_, C> {
	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
		self.on_state(|store| store.state_get(keys))
	}

	fn state_forgets_groups(&self) -> bool {
		self.ctx.state_forgets_groups()
	}

	fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), ValueError> {
		self.on_state(|store| store.state_remove(keys))
	}

	fn state_set(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), ValueError> {
		self.on_state(|store| store.state_set(rows))
	}

	fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, ValueError> {
		self.on_state(|store| store.state_batch(keys))
	}

	fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), ValueError> {
		self.on_state(|store| store.state_write_batch(batch))
	}

	fn state_page_inner(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.on_state(|store| store.state_page_inner(range, limit))
	}

	fn group_sweep(
		&mut self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<GroupSweep, ValueError> {
		self.on_state(|store| store.group_sweep(groups, limit, keyspaces))
	}

	fn take_scanned_cells(&mut self) -> Result<Vec<ScannedCell>, ValueError> {
		self.on_state(|store| store.take_scanned_cells())
	}

	fn state_last(&mut self, range: GroupStateRange) -> Result<Option<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.on_state(|store| store.state_last(range))
	}

	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		self.on_state(|store| store.get_or_create_row_numbers(group, keys))
	}

	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		self.on_state(|store| store.get_or_create_row_numbers_for_groups(groups))
	}

	fn get_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<RowNumber>>, ValueError> {
		self.on_state(|store| store.get_row_numbers(group, keys))
	}

	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		self.on_state(|store| store.remove_row_number(group, keys))
	}

	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		self.on_state(|store| store.remove_row_number_for_group(groups))
	}

	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, ValueError> {
		self.on_state(|store| store.mint_row_numbers(count))
	}

	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		self.on_state(|store| store.get_row_numbers_for_groups(groups))
	}

	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), ValueError> {
		self.on_state(|store| store.set_row_numbers_for_groups(rows))
	}

	fn batch_time(&self) -> DateTime {
		self.ctx.batch_time()
	}

	fn batch_place(&self) -> BatchPlace {
		self.ctx.batch_place()
	}
}
