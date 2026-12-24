// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	ops::Bound,
};

use reifydb_codec::row::{operator::state::OperatorState, pod::EncodedPodRow};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::join::{
				JoinForgetDue, JoinForgetDueKey, JoinRowForget as JoinRowForgetSpace,
				JoinRowForgetState, JoinRowForgetSuffix,
			},
			state::{GroupStateKey, KeyspaceId, group::GroupId, group_key::GroupStateRange},
		},
		typed::direction::{Asc, Desc},
	},
	state::{operator_queue::DueOperatorQueue, typed::typed_key},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::transaction::{FlowTransaction, operator_queue::TxnOperatorQueue, state::StateExtension};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JoinDueEntry {
	pub at: DateTime,
	pub group: GroupId,
	pub side: u8,
	pub row_number: RowNumber,
}

pub fn join_forget_key(group: GroupId, side: u8, row_number: RowNumber) -> GroupStateKey {
	typed_key::<JoinRowForgetSpace>(
		group,
		&JoinRowForgetSuffix {
			side: Asc(side),
			row: Asc(row_number),
		},
	)
}

pub fn join_forget_range(group: GroupId) -> GroupStateRange {
	GroupStateRange::Keyspace {
		group,
		keyspace: KeyspaceId::JOIN_ROW_FORGET,
		start: Bound::Unbounded,
		end: Bound::Unbounded,
	}
}

pub trait JoinRowForgetExtension: FlowTransaction + Sized {
	fn join_forget_clear(
		&mut self,
		id: OperatorId,
		side: u8,
		rows: &[(GroupId, RowNumber)],
	) -> Result<Vec<Option<DateTime>>, ValueError> {
		let keys: Vec<GroupStateKey> =
			rows.iter().map(|&(group, row_number)| join_forget_key(group, side, row_number)).collect();
		let stored = self.state_get(id, &keys)?;
		let mut seen = HashSet::with_capacity(keys.len());
		let mut doomed = Vec::with_capacity(keys.len());
		let mut dues = Vec::with_capacity(keys.len());
		let mut cleared = Vec::with_capacity(keys.len());
		for ((&(group, row_number), key), row) in rows.iter().zip(&keys).zip(&stored) {
			let at = match row {
				Some(row) if seen.insert(key.clone()) => {
					JoinRowForgetState::decode_state(row).map_err(ValueError::from)?.at
				}
				_ => {
					cleared.push(None);
					continue;
				}
			};
			doomed.push(key.clone());
			dues.push(due_key(at, group, side, row_number));
			cleared.push(Some(at));
		}
		self.state_remove(id, &doomed)?;
		DueOperatorQueue::<JoinForgetDue>::remove(&mut queue(self, id), &dues)?;
		Ok(cleared)
	}

	fn join_forget_arm(
		&mut self,
		id: OperatorId,
		side: u8,
		rows: &[(GroupId, RowNumber, DateTime)],
	) -> Result<(), ValueError> {
		let mut latest: Vec<(GroupId, RowNumber, DateTime)> = Vec::with_capacity(rows.len());
		let mut slot: HashMap<(GroupId, RowNumber), usize> = HashMap::with_capacity(rows.len());
		for &(group, row_number, at) in rows {
			match slot.get(&(group, row_number)) {
				Some(&index) => latest[index].2 = at,
				None => {
					slot.insert((group, row_number), latest.len());
					latest.push((group, row_number, at));
				}
			}
		}
		let keys: Vec<GroupStateKey> =
			latest.iter().map(|&(group, row_number, _)| join_forget_key(group, side, row_number)).collect();
		let stored = self.state_get(id, &keys)?;
		let mut stale = Vec::new();
		let mut armed = Vec::with_capacity(latest.len());
		let mut dues = Vec::with_capacity(latest.len());
		for ((&(group, row_number, at), key), row) in latest.iter().zip(keys).zip(&stored) {
			if let Some(row) = row {
				let previous = JoinRowForgetState::decode_state(row).map_err(ValueError::from)?.at;
				if previous == at {
					continue;
				}
				stale.push(due_key(previous, group, side, row_number));
			}
			armed.push((
				key,
				JoinRowForgetState {
					at,
				}
				.encode_state()
				.map_err(ValueError::from)?,
			));
			dues.push((due_key(at, group, side, row_number), EncodedPodRow::new(&[])));
		}
		DueOperatorQueue::<JoinForgetDue>::remove(&mut queue(self, id), &stale)?;
		DueOperatorQueue::<JoinForgetDue>::arm(&mut queue(self, id), dues)?;
		self.state_set(id, armed)
	}

	fn join_forget_free(&mut self, id: OperatorId, entries: &[JoinDueEntry]) -> Result<(), ValueError> {
		let doomed: Vec<GroupStateKey> = entries
			.iter()
			.map(|entry| join_forget_key(entry.group, entry.side, entry.row_number))
			.collect();
		self.state_remove(id, &doomed)
	}

	fn join_forget_min(&mut self, id: OperatorId) -> Result<Option<DateTime>, ValueError> {
		Ok(DueOperatorQueue::<JoinForgetDue>::earliest(&mut queue(self, id))?.map(|key| key.at.0))
	}

	fn join_due_pop(
		&mut self,
		id: OperatorId,
		at: DateTime,
		budget: usize,
	) -> Result<Vec<JoinDueEntry>, ValueError> {
		if budget == 0 {
			return Ok(Vec::new());
		}
		Ok(DueOperatorQueue::<JoinForgetDue>::pop_due(&mut queue(self, id), &at, budget)?
			.into_iter()
			.map(|(key, _)| JoinDueEntry {
				at: key.at.0,
				group: key.group.0,
				side: key.side.0,
				row_number: key.row.0,
			})
			.collect())
	}
}

impl<T: FlowTransaction> JoinRowForgetExtension for T {}

fn queue<T: FlowTransaction>(txn: &mut T, operator: OperatorId) -> TxnOperatorQueue<'_, T> {
	TxnOperatorQueue {
		txn,
		operator,
	}
}

fn due_key(at: DateTime, group: GroupId, side: u8, row: RowNumber) -> JoinForgetDueKey {
	JoinForgetDueKey {
		at: Asc(at),
		group: Desc(group),
		side: Asc(side),
		row: Asc(row),
	}
}
