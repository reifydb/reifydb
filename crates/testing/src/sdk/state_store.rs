// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Bound};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{
		GroupStateKey, KeyspaceId, group::GroupId, group_key::GroupStateRange, mask::KeyspaceMask,
		range::inner_range,
	},
	state::{
		batch::StateBatch,
		operator_queue::{OperatorQueueAccess, OperatorQueueEntry},
		timer::{GroupSweep, StateStore, TimerKind, TimerStore},
	},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::per_key;

#[derive(Default)]
pub struct MemoryStateStore {
	data: HashMap<Vec<u8>, EncodedPodRow>,
	rows: HashMap<(GroupId, Vec<u8>), u64>,
	next_row: u64,
	armed: Vec<(DateTime, TimerKind, EncodedKey)>,
}

impl MemoryStateStore {
	pub fn armed(&self) -> &[(DateTime, TimerKind, EncodedKey)] {
		&self.armed
	}

	fn row_number_for(&mut self, group: GroupId, key: &EncodedKey) -> (RowNumber, bool) {
		let slot = (group, key.as_bytes().to_vec());
		if let Some(rn) = self.rows.get(&slot) {
			return (RowNumber(*rn), false);
		}
		self.next_row += 1;
		self.rows.insert(slot, self.next_row);
		(RowNumber(self.next_row), true)
	}
}

impl TimerStore for MemoryStateStore {
	fn arm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		self.armed.push((due, kind, key.clone()));
		Ok(())
	}

	fn disarm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		self.armed.retain(|(d, k, armed_key)| !(*d == due && *k == kind && armed_key == key));
		Ok(())
	}

	fn flow_watermark(&mut self) -> Result<Option<DateTime>, ValueError> {
		Ok(None)
	}
}

impl OperatorQueueAccess for MemoryStateStore {
	fn operator_queue_push(
		&mut self,
		_queue: KeyspaceId,
		_rows: Vec<OperatorQueueEntry>,
	) -> Result<(), ValueError> {
		unreachable!("the memory state store holds no operator queue")
	}

	fn operator_queue_pop(
		&mut self,
		_queue: KeyspaceId,
		_from: Bound<&[u8]>,
		_through: &[u8],
		_limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		unreachable!("the memory state store holds no operator queue")
	}

	fn operator_queue_first(
		&mut self,
		_queue: KeyspaceId,
		_from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, ValueError> {
		unreachable!("the memory state store holds no operator queue")
	}

	fn operator_queue_peek(
		&mut self,
		_queue: KeyspaceId,
		_from: Bound<&[u8]>,
		_limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		unreachable!("the memory state store holds no operator queue")
	}

	fn operator_queue_remove(&mut self, _queue: KeyspaceId, _keys: &[EncodedKey]) -> Result<(), ValueError> {
		unreachable!("the memory state store holds no operator queue")
	}
}

impl StateStore for MemoryStateStore {
	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
		Ok(keys.iter().map(|key| self.data.get(key.as_slice()).cloned()).collect())
	}

	fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), ValueError> {
		for key in keys {
			self.data.remove(key.as_slice());
		}
		Ok(())
	}

	fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, ValueError> {
		per_key::read_batch(self, keys)
	}

	fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), ValueError> {
		per_key::write_batch(self, batch)
	}

	fn state_set(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), ValueError> {
		for (key, payload) in rows {
			self.data.insert(key.as_slice().to_vec(), payload);
		}
		Ok(())
	}

	fn state_page_inner(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		let (_, range) = inner_range(&range.for_operator(OperatorId(0)))
			.expect("a group state range addresses operator state");
		let after_start = |k: &[u8]| match &range.start {
			Bound::Included(s) => k >= s.as_bytes(),
			Bound::Excluded(s) => k > s.as_bytes(),
			Bound::Unbounded => true,
		};
		let before_end = |k: &[u8]| match &range.end {
			Bound::Included(e) => k <= e.as_bytes(),
			Bound::Excluded(e) => k < e.as_bytes(),
			Bound::Unbounded => true,
		};
		let mut matched: Vec<(Vec<u8>, EncodedPodRow)> = self
			.data
			.iter()
			.filter(|(k, _)| after_start(k) && before_end(k))
			.map(|(k, v)| (k.clone(), v.clone()))
			.collect();
		matched.sort_by(|a, b| a.0.cmp(&b.0));
		if let Some(limit) = limit {
			matched.truncate(limit);
		}
		Ok(matched
			.into_iter()
			.map(|(k, payload)| {
				let key = GroupStateKey::from_framed(EncodedKey::new(k))
					.expect("memory state store holds only framed state keys");
				(key, payload)
			})
			.collect())
	}

	fn group_sweep(
		&mut self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<GroupSweep, ValueError> {
		per_key::group_sweep(self, groups, limit, keyspaces)
	}

	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		Ok(keys.iter().map(|key| self.row_number_for(group, key)).collect())
	}

	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		Ok(groups.iter().map(|group| self.row_number_for(*group, &EncodedKey::new(Vec::new()))).collect())
	}

	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, ValueError> {
		let first = self.next_row + 1;
		self.next_row += count as u64;
		Ok(RowNumber(first))
	}

	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		Ok(groups.iter().map(|group| self.rows.get(&(*group, Vec::new())).map(|rn| RowNumber(*rn))).collect())
	}

	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), ValueError> {
		for (group, row) in rows {
			self.rows.insert((*group, Vec::new()), row.0);
		}
		Ok(())
	}

	fn get_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<RowNumber>>, ValueError> {
		Ok(keys.iter()
			.map(|key| self.rows.get(&(group, key.as_bytes().to_vec())).map(|rn| RowNumber(*rn)))
			.collect())
	}

	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		for key in keys {
			self.rows.remove(&(group, key.as_bytes().to_vec()));
		}
		Ok(())
	}

	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		for group in groups {
			self.rows.remove(&(*group, Vec::new()));
		}
		Ok(())
	}

	fn batch_time(&self) -> DateTime {
		DateTime::default()
	}
}
