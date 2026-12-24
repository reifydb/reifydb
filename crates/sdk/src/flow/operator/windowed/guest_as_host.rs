// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Bound};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_flow_window::state::{forget_pass::IdentityForgetPass, forget_pass_outcome::ForgetPassOutcome};
use reifydb_model::{
	interface::change::BatchPlace,
	key::operator::state::{
		GroupStateKey, KeyspaceId, group::GroupId, group_key::GroupStateRange, mask::KeyspaceMask,
	},
	state::{
		batch::StateBatch,
		operator_queue::{OperatorQueueAccess, OperatorQueueEntry},
		timer::{GroupSweep, ScannedCell, StateStore, TimerKind, TimerMove, TimerStore, sweep_order},
	},
};
use reifydb_value::{
	error::ValueError,
	util::hash::xxh3_128,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::flow::operator::context::{GuestBound, GuestContext, GuestState};

pub struct GuestAsHost<'a, C: GuestContext>(pub &'a mut C);

fn confine(range: GroupStateRange) -> (GroupId, KeyspaceId, Bound<Vec<u8>>, Bound<Vec<u8>>) {
	match range {
		GroupStateRange::Keyspace {
			group,
			keyspace,
			start,
			end,
		} => (group, keyspace, start, end),
		other => panic!(
			"a guest state scan must stay inside one group and keyspace; the window engine builds only \
			 keyspace ranges, so {other:?} is one a caller invented and the guest boundary cannot admit"
		),
	}
}

fn mapping_key(key: &EncodedKey) -> EncodedKey {
	EncodedKey::builder().u128(xxh3_128(key.as_slice()).0).build()
}

impl<C: GuestContext> TimerStore for GuestAsHost<'_, C> {
	fn arm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		self.0.arm_timer(due, kind, key)?;
		Ok(())
	}

	fn disarm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		self.0.disarm_timer(due, kind, key)?;
		Ok(())
	}

	fn forget_pass_kind(&self) -> TimerKind {
		TimerKind::Tick
	}

	fn rearm_timers(&mut self, kind: TimerKind, moves: &[TimerMove]) -> Result<(), ValueError> {
		if moves.is_empty() {
			return Ok(());
		}
		self.0.rearm_timers(kind, moves)?;
		Ok(())
	}

	fn flow_watermark(&mut self) -> Result<Option<DateTime>, ValueError> {
		Ok(self.0.flow_watermark()?)
	}
}

impl<C: GuestContext> IdentityForgetPass for GuestAsHost<'_, C> {
	fn forget_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, ValueError> {
		Ok(self.0.forget_group_identities(groups, limit)?)
	}

	fn forget_at_flush(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		Ok(self.0.forget_groups_at_flush(groups)?)
	}
}

impl<C: GuestContext> OperatorQueueAccess for GuestAsHost<'_, C> {
	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), ValueError> {
		Ok(self.0.operator_queue_push(queue, rows)?)
	}

	fn operator_queue_pop(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		Ok(self.0.operator_queue_pop(queue, from, through, limit)?)
	}

	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, ValueError> {
		Ok(self.0.operator_queue_first(queue, from)?)
	}

	fn operator_queue_peek(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		Ok(self.0.operator_queue_peek(queue, from, limit)?)
	}

	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		Ok(self.0.operator_queue_remove(queue, keys)?)
	}
}

impl<C: GuestContext> StateStore for GuestAsHost<'_, C> {
	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
		let mut found: HashMap<GroupStateKey, EncodedPodRow> = HashMap::new();
		self.0.window_state().get_bytes(keys, &mut |key, row| {
			found.insert(key, row);
			Ok(())
		})?;
		Ok(keys.iter().map(|key| found.get(key).cloned()).collect())
	}

	fn state_forgets_groups(&self) -> bool {
		self.0.state_forgets_groups()
	}

	fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), ValueError> {
		if keys.is_empty() {
			return Ok(());
		}
		self.0.window_state().remove_bytes(keys)?;
		Ok(())
	}

	fn state_set(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), ValueError> {
		if rows.is_empty() {
			return Ok(());
		}
		self.0.window_state().set_bytes(rows)?;
		Ok(())
	}

	fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, ValueError> {
		Ok(self.0.window_state().batch_bytes(keys)?)
	}

	fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), ValueError> {
		self.0.window_state().write_batch_bytes(batch)?;
		Ok(())
	}

	fn state_page_inner(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		let (group, keyspace, start, end) = confine(range);
		let mut out = Vec::new();
		self.0.window_state().range_bytes_visit(
			group,
			keyspace,
			GuestBound::of(&start),
			GuestBound::of(&end),
			limit,
			&mut |k, v| {
				out.push((k, v));
				Ok(())
			},
		)?;
		Ok(out)
	}

	fn group_sweep(
		&mut self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<GroupSweep, ValueError> {
		let (rows, complete) = self.0.window_state().sweep_bytes(&sweep_order(groups), limit, keyspaces)?;
		Ok(GroupSweep {
			rows,
			complete,
		})
	}

	fn take_scanned_cells(&mut self) -> Result<Vec<ScannedCell>, ValueError> {
		Ok(self.0.window_state().take_scanned_cells()?)
	}

	fn state_last(&mut self, range: GroupStateRange) -> Result<Option<(GroupStateKey, EncodedPodRow)>, ValueError> {
		let (group, keyspace, start, end) = confine(range);
		Ok(self.0.window_state().last_bytes(group, keyspace, GuestBound::of(&start), GuestBound::of(&end))?)
	}

	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		let keys: Vec<EncodedKey> = keys.iter().map(mapping_key).collect();
		Ok(self.0.get_or_create_row_numbers(group, &keys)?)
	}

	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		Ok(self.0.get_or_create_row_numbers_for_groups(groups)?)
	}

	fn get_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<RowNumber>>, ValueError> {
		let keys: Vec<EncodedKey> = keys.iter().map(mapping_key).collect();
		Ok(self.0.get_row_numbers(group, &keys)?)
	}

	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		let keys: Vec<EncodedKey> = keys.iter().map(mapping_key).collect();
		Ok(self.0.remove_row_number(group, &keys)?)
	}

	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		Ok(self.0.remove_row_number_for_group(groups)?)
	}

	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, ValueError> {
		Ok(self.0.mint_row_numbers(count)?)
	}

	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		Ok(self.0.get_row_numbers_for_groups(groups)?)
	}

	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), ValueError> {
		Ok(self.0.set_row_numbers_for_groups(rows)?)
	}

	fn batch_time(&self) -> DateTime {
		self.0.batch_time()
	}

	fn batch_place(&self) -> BatchPlace {
		self.0.batch_place()
	}
}
