// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeSet, ops::Bound, slice::from_ref, sync::Arc};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::interface::store::SingleVersionRange;
use reifydb_model::{
	interface::catalog::{
		id::buffer::QueueId,
		queue::{
			QueueItemState, QueueItemStatus, decode_queue_item_state, encode_queue_item_state,
			encode_queue_partition_counters,
		},
	},
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		queue::{QueueDueKey, QueueItemStateKey, QueueKeyActiveKey, QueuePartitionKey},
	},
	return_internal_error,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};
use tracing::debug;

use crate::{
	change::{QueueAckTransition, QueueRowAck},
	queue::{
		chain::{ChainHead, ChainOverlay, chain_add, chain_peek},
		scheduling::{
			counters::{lower_counter, partition_ranges, queue_partition_counters, shift_counter},
			transitions::{
				SettledItems, TransitionTarget, adjust_counters, apply_state_transition, expose_due,
				read_counters,
			},
		},
	},
	single::SingleTransaction,
};

pub mod counters;
pub(crate) mod transitions;

pub struct QueueAdmission {
	pub row: RowNumber,
	pub key_hash: Option<u64>,
	pub not_before: Option<DateTime>,
}

pub(crate) enum TransitionEnd {
	Done,
	Dead,
	Requeued,
}

pub(crate) struct TransitionEffect {
	end: TransitionEnd,
	blocked_delta: i64,
}

pub fn admit_ready_items(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
	queue: QueueId,
	partition: Partition,
	items: &[QueueAdmission],
) -> Result<u64, ValueError> {
	if items.is_empty() {
		return Ok(0);
	}

	let lock_key = QueuePartitionKey::new(queue, partition.clone());
	let mut tx =
		single.begin_command_ranged(ctx, [&lock_key.encode()], partition_ranges(queue, partition.clone()))?;

	let mut keys: Vec<_> =
		items.iter().map(|item| QueueItemStateKey::new(queue, partition.clone(), item.row).into()).collect();
	keys.push(lock_key.clone().into());
	tx.get::<TaggedKey>(&keys)?;

	let mut overlay = ChainOverlay::default();
	let mut admitted = 0u64;
	let mut blocked_delta = 0i64;
	for item in items {
		let state_key = QueueItemStateKey::new(queue, partition.clone(), item.row);
		if tx.get(from_ref(&state_key))?.remove(0).is_some() {
			continue;
		}

		let mut state = QueueItemState::ready(item.not_before);
		state.key_hash = item.key_hash.unwrap_or_default();

		if let Some(key_hash) = item.key_hash {
			match chain_peek(ctx, single, &mut overlay, queue, partition.clone(), key_hash)? {
				ChainHead::Empty => {}
				ChainHead::Single(_) => {
					state.status = QueueItemStatus::Parked;
					blocked_delta += 1;
				}
				ChainHead::Multiple(_) => state.status = QueueItemStatus::Parked,
			}
			chain_add(&mut tx, &mut overlay, queue, partition.clone(), key_hash, item.row)?;
		}

		tx.set(vec![(state_key.clone(), encode_queue_item_state(&state))])?;
		if state.status == QueueItemStatus::Ready {
			expose_due(&mut tx, queue, partition.clone(), item.row, &state)?;
		}
		admitted += 1;
	}

	if admitted > 0 {
		let mut counters = read_counters(&mut tx, &lock_key)?;
		counters.depth += admitted;
		counters.blocked_keys =
			shift_counter(queue, partition, "blocked_keys", counters.blocked_keys, blocked_delta)?;
		tx.set(vec![(lock_key.clone(), encode_queue_partition_counters(&counters))])?;
	}

	tx.commit()?;

	Ok(admitted)
}

pub fn apply_ack_transitions(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
	queue: QueueId,
	partition: Partition,
	acks: &[QueueRowAck],
) -> Result<u64, ValueError> {
	if acks.is_empty() {
		return Ok(0);
	}

	let lock_key = QueuePartitionKey::new(queue, partition.clone());
	let mut tx =
		single.begin_command_ranged(ctx, [&lock_key.encode()], partition_ranges(queue, partition.clone()))?;

	let mut keys: Vec<_> = acks
		.iter()
		.map(|ack| QueueItemStateKey::new(queue, partition.clone(), ack.row_number).into())
		.collect();
	keys.push(lock_key.clone().into());
	tx.get::<TaggedKey>(&keys)?;

	let mut overlay = ChainOverlay::default();
	let mut settled = SettledItems::default();
	for ack in acks {
		let state_key = QueueItemStateKey::new(queue, partition.clone(), ack.row_number);
		let Some(stored) = tx.get(from_ref(&state_key))?.remove(0) else {
			debug!(
				queue = queue.0,
				partition = ?partition,
				item = ack.row_number.0,
				"ack has no item state"
			);
			continue;
		};
		let Some(mut state) = decode_queue_item_state(EncodedPodRow::view(&stored.bytes)) else {
			continue;
		};

		if state.status != QueueItemStatus::Leased || state.attempt != ack.attempt {
			debug!(
				queue = queue.0,
				partition = ?partition,
				item = ack.row_number.0,
				attempt = ack.attempt,
				"ack no longer matches the lease it was issued for"
			);
			continue;
		}

		let effect = apply_state_transition(
			ctx,
			single,
			&mut tx,
			&mut overlay,
			TransitionTarget::for_ack(queue, partition.clone(), ack),
			&mut state,
			&ack.transition,
		)?;
		settled.record(&effect);
	}

	if settled.applied() > 0 {
		adjust_counters(&mut tx, &lock_key, &settled)?;
	}

	tx.commit()?;

	Ok(settled.applied())
}

pub struct ExpiredLease {
	pub row: RowNumber,
	pub attempt: u32,
	pub key_hash: Option<u64>,
	pub lease_deadline: DateTime,
}

pub fn apply_timeout_transitions(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
	queue: QueueId,
	partition: Partition,
	timeouts: &[(ExpiredLease, QueueAckTransition)],
	now: DateTime,
) -> Result<Vec<bool>, ValueError> {
	if timeouts.is_empty() {
		return Ok(Vec::new());
	}

	let lock_key = QueuePartitionKey::new(queue, partition.clone());
	let mut tx =
		single.begin_command_ranged(ctx, [&lock_key.encode()], partition_ranges(queue, partition.clone()))?;

	let mut keys: Vec<_> = timeouts
		.iter()
		.map(|(lease, _)| QueueItemStateKey::new(queue, partition.clone(), lease.row).into())
		.collect();
	keys.push(lock_key.clone().into());
	tx.get::<TaggedKey>(&keys)?;

	let mut overlay = ChainOverlay::default();
	let mut applied = Vec::with_capacity(timeouts.len());
	for (lease, transition) in timeouts {
		let state_key = QueueItemStateKey::new(queue, partition.clone(), lease.row);
		let Some(stored) = tx.get(from_ref(&state_key))?.remove(0) else {
			applied.push(false);
			continue;
		};
		let Some(mut state) = decode_queue_item_state(EncodedPodRow::view(&stored.bytes)) else {
			applied.push(false);
			continue;
		};

		if state.status != QueueItemStatus::Leased
			|| state.attempt != lease.attempt
			|| state.lease_deadline != Some(lease.lease_deadline)
			|| lease.lease_deadline > now
		{
			debug!(
				queue = queue.0,
				partition = ?partition,
				item = lease.row.0,
				attempt = lease.attempt,
				"the lease moved between the lease timeout's scan and its compare-and-set"
			);
			applied.push(false);
			continue;
		}

		let effect = apply_state_transition(
			ctx,
			single,
			&mut tx,
			&mut overlay,
			TransitionTarget::for_lease(queue, partition.clone(), lease),
			&mut state,
			transition,
		)?;
		let mut settled = SettledItems::default();
		settled.record(&effect);
		adjust_counters(&mut tx, &lock_key, &settled)?;
		applied.push(true);
	}
	tx.commit()?;

	Ok(applied)
}

pub enum ReplayOutcome {
	Ready,
	Parked,
	Unknown,
	Unreadable,
	NotDead(QueueItemStatus),
}

pub fn apply_replay_transition(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
	queue: QueueId,
	partition: Partition,
	row: RowNumber,
	key_hash: Option<u64>,
) -> Result<ReplayOutcome, ValueError> {
	let lock_key = QueuePartitionKey::new(queue, partition.clone());
	let mut tx =
		single.begin_command_ranged(ctx, [&lock_key.encode()], partition_ranges(queue, partition.clone()))?;

	let state_key = QueueItemStateKey::new(queue, partition.clone(), row);
	let Some(stored) = tx.get(from_ref(&state_key))?.remove(0) else {
		return Ok(ReplayOutcome::Unknown);
	};
	let Some(mut state) = decode_queue_item_state(EncodedPodRow::view(&stored.bytes)) else {
		return Ok(ReplayOutcome::Unreadable);
	};

	if state.status != QueueItemStatus::Dead {
		return Ok(ReplayOutcome::NotDead(state.status));
	}

	state.status = QueueItemStatus::Ready;
	state.budget_base = state.attempt;
	state.backoff_until = None;
	state.lease_deadline = None;

	let mut overlay = ChainOverlay::default();
	let mut blocked_delta = 0i64;
	if let Some(key_hash) = key_hash {
		match chain_peek(ctx, single, &mut overlay, queue, partition.clone(), key_hash)? {
			ChainHead::Empty => {}
			ChainHead::Single(_) => {
				state.status = QueueItemStatus::Parked;
				blocked_delta += 1;
			}
			ChainHead::Multiple(_) => state.status = QueueItemStatus::Parked,
		}
		chain_add(&mut tx, &mut overlay, queue, partition.clone(), key_hash, row)?;
	}

	tx.set(vec![(state_key.clone(), encode_queue_item_state(&state))])?;
	if state.status == QueueItemStatus::Ready {
		expose_due(&mut tx, queue, partition.clone(), row, &state)?;
	}

	let mut counters = read_counters(&mut tx, &lock_key)?;
	counters.depth += 1;
	counters.blocked_keys =
		shift_counter(queue, partition.clone(), "blocked_keys", counters.blocked_keys, blocked_delta)?;
	counters.dead = lower_counter(queue, partition, "dead", counters.dead, 1)?;
	tx.set(vec![(lock_key.clone(), encode_queue_partition_counters(&counters))])?;

	tx.commit()?;

	Ok(if state.status == QueueItemStatus::Parked {
		ReplayOutcome::Parked
	} else {
		ReplayOutcome::Ready
	})
}

pub fn remove_item_states(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
	queue: QueueId,
	partition: Partition,
	rows: &[RowNumber],
) -> Result<u64, ValueError> {
	if rows.is_empty() {
		return Ok(0);
	}

	let lock_key = QueuePartitionKey::new(queue, partition.clone());
	let mut tx =
		single.begin_command_ranged(ctx, [&lock_key.encode()], partition_ranges(queue, partition.clone()))?;

	let mut keys: Vec<_> =
		rows.iter().map(|row| QueueItemStateKey::new(queue, partition.clone(), *row).into()).collect();
	keys.push(lock_key.clone().into());
	tx.get::<TaggedKey>(&keys)?;

	let mut dead = 0u64;
	let mut done = 0u64;
	for row in rows {
		let state_key = QueueItemStateKey::new(queue, partition.clone(), *row);
		let Some(stored) = tx.get(from_ref(&state_key))?.remove(0) else {
			continue;
		};
		let Some(state) = decode_queue_item_state(EncodedPodRow::view(&stored.bytes)) else {
			return_internal_error!(
				"queue {} partition {:?} item {} holds an item state that does not decode",
				queue.0,
				partition,
				row.0
			);
		};

		match state.status {
			QueueItemStatus::Done => done += 1,
			QueueItemStatus::Dead => dead += 1,
			QueueItemStatus::Ready | QueueItemStatus::Leased | QueueItemStatus::Parked => {
				debug!(
					queue = queue.0,
					partition = ?partition,
					item = row.0,
					"queue expire skipped an item that stopped being terminal under it"
				);
				continue;
			}
		}

		tx.remove(from_ref(&state_key))?;
	}

	if dead + done > 0 {
		let mut counters = read_counters(&mut tx, &lock_key)?;
		counters.dead = lower_counter(queue, partition.clone(), "dead", counters.dead, dead)?;
		counters.done = lower_counter(queue, partition, "done", counters.done, done)?;
		tx.set(vec![(lock_key.clone(), encode_queue_partition_counters(&counters))])?;
	}

	tx.commit()?;

	Ok(dead + done)
}

pub fn stored_queues(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
) -> Result<BTreeSet<QueueId>, ValueError> {
	let store = single.read_store();
	let mut stored = BTreeSet::new();
	let mut range = TaggedKeyBoundRange::kind(QueuePartitionKey::TAG).encode();
	loop {
		let Some(row) = SingleVersionRange::range_batch(&store, ctx, range.clone(), 1)?.items.pop() else {
			return Ok(stored);
		};
		let Some(key) = QueuePartitionKey::decode(&row.key) else {
			return_internal_error!("a queue partition scan yielded a key that is not a QueuePartitionKey");
		};
		stored.insert(key.queue);
		let Bound::Excluded(next) = QueuePartitionKey::queue_scan(key.queue).encode().end else {
			return Ok(stored);
		};
		range.start = Bound::Included(next);
	}
}

pub fn remove_queue_scheduling_state(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
	queue: QueueId,
) -> Result<(), ValueError> {
	let lock_keys: Vec<EncodedKey> = queue_partition_counters(ctx, single, queue)?
		.into_iter()
		.map(|(partition, _)| QueuePartitionKey::encoded(queue, partition))
		.collect();
	if lock_keys.is_empty() {
		return Ok(());
	}
	let ranges = vec![
		QueueItemStateKey::queue_scan(queue).encode(),
		QueueDueKey::queue_scan(queue).encode(),
		QueueKeyActiveKey::queue_scan(queue).encode(),
		QueuePartitionKey::queue_scan(queue).encode(),
	];

	for range in &ranges {
		loop {
			let store = single.read_store();
			let batch = SingleVersionRange::range_batch(&store, ctx, range.clone(), 1024)?;
			if batch.items.is_empty() {
				break;
			}

			let mut tx = single.begin_command_ranged(ctx, lock_keys.iter(), ranges.clone())?;
			let mut keys = Vec::with_capacity(batch.items.len());
			for item in &batch.items {
				let Some(key) = TaggedKey::decode(&item.key) else {
					return_internal_error!("scan yielded a key no typed key decodes");
				};
				keys.push(key);
			}
			tx.remove(&keys)?;
			tx.commit()?;
		}
	}

	Ok(())
}
