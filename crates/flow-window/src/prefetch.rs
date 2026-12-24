// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	ops::Bound,
};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_model::{
	actors::pending::PendingWrite,
	interface::change::BatchPlace,
	key::operator::state::{
		GroupStateKey, KeyspaceId, group::GroupId, group_key::GroupStateRange, mask::KeyspaceMask,
	},
	state::{
		batch::StateBatch,
		operator_queue::{OperatorQueueAccess, OperatorQueueEntry},
		timer::{GroupSweep, ScannedCell, StateStore},
	},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, row_number::RowNumber},
};

pub struct Prefetched<'a> {
	store: &'a mut dyn StateStore,
	batch: StateBatch,
	slots: HashMap<GroupStateKey, usize>,
	blind: BTreeMap<GroupStateKey, Option<EncodedPodRow>>,
	ahead: HashMap<GroupStateKey, Option<EncodedPodRow>>,
}

impl<'a> Prefetched<'a> {
	pub fn read(store: &'a mut dyn StateStore, keys: Vec<GroupStateKey>) -> Result<Self, ValueError> {
		let mut slots = HashMap::with_capacity(keys.len());
		let mut distinct = Vec::with_capacity(keys.len());
		for key in keys {
			if !slots.contains_key(&key) {
				slots.insert(key.clone(), distinct.len());
				distinct.push(key);
			}
		}
		let batch = store.state_batch(distinct)?;
		Ok(Self {
			store,
			batch,
			slots,
			blind: BTreeMap::new(),
			ahead: HashMap::new(),
		})
	}

	pub fn read_ahead(&mut self, keys: Vec<GroupStateKey>) -> Result<(), ValueError> {
		let mut distinct = Vec::with_capacity(keys.len());
		for key in keys {
			if !self.slots.contains_key(&key) && !self.blind.contains_key(&key) && !distinct.contains(&key)
			{
				distinct.push(key);
			}
		}
		if distinct.is_empty() {
			return Ok(());
		}
		let batch = self.store.state_batch(distinct)?;
		for slot in 0..batch.len() {
			self.ahead.insert(batch.key(slot).clone(), batch.value(slot).cloned());
		}
		Ok(())
	}

	pub fn write(self) -> Result<(), ValueError> {
		self.store.state_write_batch(self.batch)?;
		let mut sets = Vec::new();
		let mut removes = Vec::new();
		for (key, row) in self.blind {
			match row {
				Some(row) => sets.push((key, row)),
				None => removes.push(key),
			}
		}
		if !sets.is_empty() {
			self.store.state_set(sets)?;
		}
		if !removes.is_empty() {
			self.store.state_remove(&removes)?;
		}
		Ok(())
	}
}

impl OperatorQueueAccess for Prefetched<'_> {
	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), ValueError> {
		self.store.operator_queue_push(queue, rows)
	}

	fn operator_queue_pop(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		self.store.operator_queue_pop(queue, from, through, limit)
	}

	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, ValueError> {
		self.store.operator_queue_first(queue, from)
	}

	fn operator_queue_peek(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		self.store.operator_queue_peek(queue, from, limit)
	}

	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		self.store.operator_queue_remove(queue, keys)
	}
}

impl StateStore for Prefetched<'_> {
	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
		let mut answers = Vec::with_capacity(keys.len());
		let mut missed = Vec::new();
		let mut misses = Vec::new();
		for (index, key) in keys.iter().enumerate() {
			let answer = match self.slots.get(key) {
				Some(&slot) => Some(match self.batch.op(slot) {
					Some(PendingWrite::Set(row)) => Some(EncodedPodRow::from(row.clone())),
					Some(PendingWrite::Remove {
						..
					}) => None,
					None => self.batch.value(slot).cloned(),
				}),
				None => self.blind.get(key).or_else(|| self.ahead.get(key)).cloned(),
			};
			if answer.is_none() {
				missed.push(index);
				misses.push(key.clone());
			}
			answers.push(answer.flatten());
		}
		if !misses.is_empty() {
			for (index, row) in missed.into_iter().zip(self.store.state_get(&misses)?) {
				answers[index] = row;
			}
		}
		Ok(answers)
	}

	fn state_classify(&mut self, key: &GroupStateKey, exists: bool) {
		if !self.slots.contains_key(key) {
			self.store.state_classify(key, exists);
		}
	}

	fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), ValueError> {
		for key in keys {
			match self.slots.get(key) {
				Some(&slot) => self.batch.remove(slot),
				None => {
					self.blind.insert(key.clone(), None);
				}
			}
		}
		Ok(())
	}

	fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, ValueError> {
		self.store.state_batch(keys)
	}

	fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), ValueError> {
		self.store.state_write_batch(batch)
	}

	fn state_set(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), ValueError> {
		for (key, payload) in rows {
			match self.slots.get(&key) {
				Some(&slot) => self.batch.set(slot, payload),
				None => {
					self.blind.insert(key, Some(payload));
				}
			}
		}
		Ok(())
	}

	fn state_page_inner(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.store.state_page_inner(range, limit)
	}

	fn group_sweep(
		&mut self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<GroupSweep, ValueError> {
		self.store.group_sweep(groups, limit, keyspaces)
	}

	fn take_scanned_cells(&mut self) -> Result<Vec<ScannedCell>, ValueError> {
		self.store.take_scanned_cells()
	}

	fn state_last(&mut self, range: GroupStateRange) -> Result<Option<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.store.state_last(range)
	}

	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		self.store.get_or_create_row_numbers(group, keys)
	}

	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		self.store.get_or_create_row_numbers_for_groups(groups)
	}

	fn get_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<RowNumber>>, ValueError> {
		self.store.get_row_numbers(group, keys)
	}

	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		self.store.remove_row_number(group, keys)
	}

	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		self.store.remove_row_number_for_group(groups)
	}

	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, ValueError> {
		self.store.mint_row_numbers(count)
	}

	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		self.store.get_row_numbers_for_groups(groups)
	}

	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), ValueError> {
		self.store.set_row_numbers_for_groups(rows)
	}

	fn batch_time(&self) -> DateTime {
		self.store.batch_time()
	}

	fn batch_place(&self) -> BatchPlace {
		self.store.batch_place()
	}
}
