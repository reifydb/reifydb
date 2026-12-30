// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::from_ref, sync::Arc};

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_model::{
	interface::catalog::{
		id::buffer::QueueId,
		queue::{
			QueueItemState, QueueItemStatus, QueuePartitionCounters, decode_queue_item_state,
			decode_queue_partition_counters, encode_queue_item_state, encode_queue_partition_counters,
		},
	},
	key::queue::{QueueDueKey, QueueItemStateKey, QueuePartitionKey},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber},
};
use tracing::debug;

use crate::{
	change::{QueueAckTransition, QueueRowAck},
	queue::{
		chain::{ChainHead, ChainOverlay, chain_peek, chain_remove},
		scheduling::{
			ExpiredLease, TransitionEffect, TransitionEnd,
			counters::{lower_counter, shift_counter},
		},
	},
	single::{SingleTransaction, write::SingleWriteTransaction},
};

pub(crate) struct TransitionTarget {
	queue: QueueId,
	partition: Partition,
	row: RowNumber,
	key_hash: Option<u64>,
}

impl TransitionTarget {
	pub(crate) fn for_ack(queue: QueueId, partition: Partition, ack: &QueueRowAck) -> Self {
		Self {
			queue,
			partition,
			row: ack.row_number,
			key_hash: ack.key_hash,
		}
	}

	pub(crate) fn for_lease(queue: QueueId, partition: Partition, lease: &ExpiredLease) -> Self {
		Self {
			queue,
			partition,
			row: lease.row,
			key_hash: lease.key_hash,
		}
	}
}

pub(crate) fn apply_state_transition(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
	tx: &mut SingleWriteTransaction<'_>,
	overlay: &mut ChainOverlay,
	target: TransitionTarget,
	state: &mut QueueItemState,
	transition: &QueueAckTransition,
) -> Result<TransitionEffect, ValueError> {
	let TransitionTarget {
		queue,
		partition,
		row,
		key_hash,
	} = target;

	state.lease_deadline = None;

	let end = match transition {
		QueueAckTransition::Done => {
			state.status = QueueItemStatus::Done;
			TransitionEnd::Done
		}
		QueueAckTransition::Dead => {
			state.status = QueueItemStatus::Dead;
			TransitionEnd::Dead
		}
		QueueAckTransition::Retry {
			backoff_until,
		} => {
			state.status = QueueItemStatus::Ready;
			state.backoff_until = Some(*backoff_until);
			expose_due(tx, queue, partition.clone(), row, state)?;
			TransitionEnd::Requeued
		}
	};

	tx.set(vec![(QueueItemStateKey::new(queue, partition.clone(), row), encode_queue_item_state(state))])?;

	let blocked_delta = match (&end, key_hash) {
		(TransitionEnd::Done | TransitionEnd::Dead, Some(key_hash)) => {
			chain_remove(tx, overlay, queue, partition.clone(), key_hash, row)?;
			promote_next(ctx, single, tx, overlay, queue, partition, key_hash)?
		}
		_ => 0,
	};

	Ok(TransitionEffect {
		end,
		blocked_delta,
	})
}

fn promote_next(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
	tx: &mut SingleWriteTransaction<'_>,
	overlay: &mut ChainOverlay,
	queue: QueueId,
	partition: Partition,
	key_hash: u64,
) -> Result<i64, ValueError> {
	let (successor, blocked_delta) = match chain_peek(ctx, single, overlay, queue, partition.clone(), key_hash)? {
		ChainHead::Empty => return Ok(0),
		ChainHead::Single(row) => (row, -1),
		ChainHead::Multiple(row) => (row, 0),
	};

	let state_key = QueueItemStateKey::new(queue, partition.clone(), successor);
	let Some(stored) = tx.get(from_ref(&state_key))?.remove(0) else {
		debug!(
			queue = queue.0,
			partition = ?partition,
			item = successor.0,
			"the successor of a key has no item state"
		);
		return Ok(blocked_delta);
	};
	let Some(mut state) = decode_queue_item_state(EncodedPodRow::view(&stored.bytes)) else {
		return Ok(blocked_delta);
	};

	if state.status != QueueItemStatus::Parked {
		debug!(
			queue = queue.0,
			partition = ?partition,
			item = successor.0,
			"the successor of a key was not parked when its predecessor finished"
		);
		return Ok(blocked_delta);
	}

	state.status = QueueItemStatus::Ready;
	tx.set(vec![(state_key.clone(), encode_queue_item_state(&state))])?;
	expose_due(tx, queue, partition, successor, &state)?;

	Ok(blocked_delta)
}

pub(crate) fn expose_due(
	tx: &mut SingleWriteTransaction<'_>,
	queue: QueueId,
	partition: Partition,
	row: RowNumber,
	state: &QueueItemState,
) -> Result<(), ValueError> {
	tx.set(vec![(QueueDueKey::new(queue, partition, state.due(), row), EncodedPodRow::new(&[]).into_bytes())])
}

pub(crate) fn read_counters(
	tx: &mut SingleWriteTransaction<'_>,
	lock_key: &QueuePartitionKey,
) -> Result<QueuePartitionCounters, ValueError> {
	Ok(tx.get(from_ref(lock_key))?
		.remove(0)
		.map(|stored| decode_queue_partition_counters(EncodedPodRow::view(&stored.bytes)))
		.unwrap_or_default())
}

#[derive(Default)]
pub(crate) struct SettledItems {
	applied: u64,
	requeued: u64,
	dead: u64,
	done: u64,
	blocked_delta: i64,
}

impl SettledItems {
	pub(crate) fn record(&mut self, effect: &TransitionEffect) {
		self.applied += 1;
		match effect.end {
			TransitionEnd::Done => self.done += 1,
			TransitionEnd::Dead => self.dead += 1,
			TransitionEnd::Requeued => self.requeued += 1,
		}
		self.blocked_delta += effect.blocked_delta;
	}

	pub(crate) fn applied(&self) -> u64 {
		self.applied
	}
}

pub(crate) fn adjust_counters(
	tx: &mut SingleWriteTransaction<'_>,
	lock_key: &QueuePartitionKey,
	settled: &SettledItems,
) -> Result<(), ValueError> {
	let queue = lock_key.queue;
	let partition = lock_key.partition.clone();
	let mut counters = read_counters(tx, lock_key)?;
	counters.in_flight = lower_counter(queue, partition.clone(), "in_flight", counters.in_flight, settled.applied)?;
	counters.depth += settled.requeued;
	counters.blocked_keys =
		shift_counter(queue, partition, "blocked_keys", counters.blocked_keys, settled.blocked_delta)?;
	counters.dead += settled.dead;
	counters.done += settled.done;
	tx.set(vec![(lock_key.clone(), encode_queue_partition_counters(&counters))])?;

	Ok(())
}
