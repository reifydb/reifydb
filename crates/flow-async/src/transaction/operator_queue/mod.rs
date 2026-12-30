// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Bound};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_model::{
	actors::pending::PendingWrite,
	delta::RemoveVisibility,
	interface::catalog::flow::OperatorId,
	key::operator::state::{GroupStateKey, KeyspaceId},
	state::{
		operator_queue::{OperatorQueueAccess, OperatorQueueEntry},
		timer::TimerKind,
	},
};
use reifydb_store_api::operator::operator_queue::map::OperatorQueue;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition},
};

use crate::transaction::{FlowTransaction, scope::scoped_key};

#[derive(Clone, Default)]
pub struct TxnOperatorQueues {
	copies: HashMap<(OperatorId, KeyspaceId), OperatorQueue>,
}

impl TxnOperatorQueues {
	pub fn touches(&self, id: OperatorId, queue: KeyspaceId) -> bool {
		self.copies.contains_key(&(id, queue))
	}
}

fn copy_of<T: FlowTransaction + ?Sized>(txn: &mut T, id: OperatorId, queue: KeyspaceId) -> &mut OperatorQueue {
	if !txn.operator_queues_mut().copies.contains_key(&(id, queue)) {
		let snapshot = txn.operator_queue_snapshot(id, queue);
		txn.operator_queues_mut().copies.insert((id, queue), snapshot);
	}
	txn.operator_queues_mut().copies.get_mut(&(id, queue)).expect("the copy was just taken")
}

fn scoped_entry(id: OperatorId, queue: KeyspaceId, key: &[u8]) -> EncodedKey {
	scoped_key(id, &GroupStateKey::root(queue, key))
}

fn removed() -> PendingWrite {
	PendingWrite::Remove {
		announce: RemoveVisibility::Silent,
	}
}

pub trait OperatorQueueExtension: FlowTransaction {
	fn operator_queue_push(&mut self, id: OperatorId, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) {
		let mut writes = Vec::with_capacity(rows.len());
		for (key, row) in rows {
			let scoped = scoped_entry(id, queue, key.as_slice());
			let existed = copy_of(self, id, queue).get(key.as_slice()).is_some();
			self.pending_mut().classify(scoped.clone(), existed);
			copy_of(self, id, queue).push(key.as_slice(), row.clone());
			writes.push((scoped, PendingWrite::Set(row.into_bytes())));
		}
		self.pending_mut().put(writes);
	}

	fn operator_queue_pop(
		&mut self,
		id: OperatorId,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Vec<OperatorQueueEntry> {
		let popped = copy_of(self, id, queue).pop_through(from, through, limit);
		let mut writes = Vec::with_capacity(popped.len());
		for (key, _) in &popped {
			let scoped = scoped_entry(id, queue, key.as_slice());
			self.pending_mut().classify(scoped.clone(), true);
			writes.push((scoped, removed()));
		}
		self.pending_mut().put(writes);
		popped
	}

	fn operator_queue_first(
		&mut self,
		id: OperatorId,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Option<OperatorQueueEntry> {
		copy_of(self, id, queue).peek(from, 1).pop()
	}

	fn operator_queue_peek(
		&mut self,
		id: OperatorId,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Vec<OperatorQueueEntry> {
		copy_of(self, id, queue).peek(from, limit)
	}

	fn operator_queue_last_in_lead(
		&mut self,
		id: OperatorId,
		queue: KeyspaceId,
		key: &[u8],
	) -> Option<OperatorQueueEntry> {
		copy_of(self, id, queue).last_in_lead(key).map(|(key, row)| (key, row.clone()))
	}

	fn operator_queue_first_after(
		&mut self,
		id: OperatorId,
		queue: KeyspaceId,
		key: &[u8],
	) -> Option<OperatorQueueEntry> {
		copy_of(self, id, queue).first_after(key).map(|(key, row)| (key, row.clone()))
	}

	fn operator_queue_holds(&mut self, id: OperatorId, queue: KeyspaceId, partition: &Partition) -> bool {
		copy_of(self, id, queue).holds(partition)
	}

	fn operator_queue_unique_due(&mut self, id: OperatorId, kind: TimerKind, timer: &[u8; 16]) -> Option<DateTime> {
		copy_of(self, id, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL).unique_due(kind, timer)
	}

	fn operator_queue_walk(
		&mut self,
		id: OperatorId,
		queue: KeyspaceId,
		visit: &mut dyn FnMut(EncodedKey, &EncodedPodRow) -> bool,
	) {
		copy_of(self, id, queue).walk(visit);
	}

	fn operator_queue_remove(&mut self, id: OperatorId, queue: KeyspaceId, keys: &[EncodedKey]) {
		let mut writes = Vec::with_capacity(keys.len());
		for key in keys {
			if copy_of(self, id, queue).remove(key.as_slice()).is_none() {
				continue;
			}
			let scoped = scoped_entry(id, queue, key.as_slice());
			self.pending_mut().classify(scoped.clone(), true);
			writes.push((scoped, removed()));
		}
		self.pending_mut().put(writes);
	}
}

impl<T: FlowTransaction> OperatorQueueExtension for T {}

pub struct TxnOperatorQueue<'a, T: FlowTransaction> {
	pub txn: &'a mut T,
	pub operator: OperatorId,
}

impl<T: FlowTransaction> OperatorQueueAccess for TxnOperatorQueue<'_, T> {
	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), ValueError> {
		self.txn.operator_queue_push(self.operator, queue, rows);
		Ok(())
	}

	fn operator_queue_pop(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		Ok(self.txn.operator_queue_pop(self.operator, queue, from, through, limit))
	}

	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, ValueError> {
		Ok(self.txn.operator_queue_first(self.operator, queue, from))
	}

	fn operator_queue_peek(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		Ok(self.txn.operator_queue_peek(self.operator, queue, from, limit))
	}

	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		self.txn.operator_queue_remove(self.operator, queue, keys);
		Ok(())
	}
}

#[cfg(test)]
mod tests;
