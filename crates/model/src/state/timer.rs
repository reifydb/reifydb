// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Reverse, collections::BTreeMap};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::{
	interface::change::BatchPlace,
	internal_err,
	key::operator::{
		keyspace::{RootSibling, root_sibling_of},
		state::{GroupStateKey, KeyspaceId, group::GroupId, group_key::GroupStateRange, mask::KeyspaceMask},
	},
	state::{batch::StateBatch, operator_queue::OperatorQueueAccess},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum TimerKind {
	Seal = 0,
	RowTtl = 1,
	Tick = 2,
	ForgetPass = 3,
	SealSlice = 4,
	CellClose = 5,
}

impl TimerKind {
	pub fn is_unique(&self) -> bool {
		matches!(self, Self::RowTtl | Self::Tick | Self::ForgetPass | Self::CellClose)
	}

	pub fn name(&self) -> &'static str {
		match self {
			TimerKind::Seal => "Seal",
			TimerKind::RowTtl => "RowTtl",
			TimerKind::Tick => "Tick",
			TimerKind::ForgetPass => "ForgetPass",
			TimerKind::SealSlice => "SealSlice",
			TimerKind::CellClose => "CellClose",
		}
	}

	pub fn from_u8(value: u8) -> Option<Self> {
		match value {
			0 => Some(TimerKind::Seal),
			1 => Some(TimerKind::RowTtl),
			2 => Some(TimerKind::Tick),
			3 => Some(TimerKind::ForgetPass),
			4 => Some(TimerKind::SealSlice),
			5 => Some(TimerKind::CellClose),
			_ => None,
		}
	}
}

pub struct GroupSweep {
	pub rows: Vec<(GroupStateKey, EncodedPodRow)>,
	pub complete: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScannedCell {
	pub group: GroupId,
	pub rows: Vec<(GroupStateKey, EncodedPodRow)>,
}

pub fn sweep_order(groups: &[GroupId]) -> Vec<GroupId> {
	let mut ordered = groups.to_vec();
	ordered.sort_by_key(|group| Reverse(*group.as_bytes()));
	ordered.dedup();
	ordered
}

pub trait StateStore: OperatorQueueAccess {
	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, ValueError>;

	fn state_classify(&mut self, _key: &GroupStateKey, _exists: bool) {}

	fn state_forgets_groups(&self) -> bool {
		false
	}

	fn state_set(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), ValueError>;

	fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), ValueError>;

	fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, ValueError>;

	fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), ValueError>;

	fn state_page(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		debug_assert!(
			matches!(range, GroupStateRange::Keyspace { .. }),
			"a state page must stay inside one group and one keyspace; {range:?} spans more than one"
		);
		self.state_page_inner(range, limit)
	}

	fn state_page_inner(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError>;

	fn group_sweep(
		&mut self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<GroupSweep, ValueError>;

	fn take_scanned_cells(&mut self) -> Result<Vec<ScannedCell>, ValueError> {
		internal_err!("this state store hands over no scanned cells, so no queued pair could ever be closed")
	}

	fn remove_root_siblings(&mut self, swept: &[(GroupStateKey, EncodedPodRow)]) -> Result<(), ValueError> {
		let mut siblings = Vec::new();
		let mut queued: BTreeMap<KeyspaceId, Vec<EncodedKey>> = BTreeMap::new();
		for (key, row) in swept {
			match root_sibling_of(key, row) {
				Some(RootSibling::Derived(sibling)) => siblings.push(sibling),
				Some(RootSibling::OperatorQueue {
					queue,
					key,
				}) => queued.entry(queue).or_default().push(key),
				_ => {}
			}
		}
		for (queue, keys) in queued {
			self.operator_queue_remove(queue, &keys)?;
		}
		if siblings.is_empty() {
			return Ok(());
		}
		self.state_remove(&siblings)
	}

	fn state_last(&mut self, range: GroupStateRange) -> Result<Option<(GroupStateKey, EncodedPodRow)>, ValueError> {
		Ok(self.state_page(range, None)?.pop())
	}

	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError>;

	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, ValueError>;

	fn get_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<RowNumber>>, ValueError>;

	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), ValueError>;

	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), ValueError>;

	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, ValueError>;

	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, ValueError>;

	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), ValueError>;

	fn batch_time(&self) -> DateTime;

	fn batch_place(&self) -> BatchPlace {
		BatchPlace::default()
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimerMove {
	pub key: EncodedKey,
	pub before: Option<DateTime>,
	pub after: Option<DateTime>,
}

pub trait TimerStore {
	fn arm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError>;

	fn disarm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError>;

	fn flow_watermark(&mut self) -> Result<Option<DateTime>, ValueError>;

	fn forget_pass_kind(&self) -> TimerKind {
		TimerKind::ForgetPass
	}

	fn rearm_timers(&mut self, kind: TimerKind, moves: &[TimerMove]) -> Result<(), ValueError> {
		for timer in moves.iter().filter(|timer| timer.before != timer.after) {
			if let Some(before) = timer.before {
				self.disarm_timer(before, kind, &timer.key)?;
			}
			if let Some(after) = timer.after {
				self.arm_timer(after, kind, &timer.key)?;
			}
		}
		Ok(())
	}
}

pub fn member_timer_key(index: u8, key: &EncodedKey) -> EncodedKey {
	let mut bytes = Vec::with_capacity(key.len() + 1);
	bytes.push(index);
	bytes.extend_from_slice(key.as_slice());
	EncodedKey::new(bytes)
}

pub fn split_member_timer_key(key: &[u8]) -> Option<(u8, &[u8])> {
	key.split_first().map(|(index, rest)| (*index, rest))
}
