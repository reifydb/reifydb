// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, slice, sync::Arc};

use reifydb_codec::{key::encoded::EncodedKeyRange, row::pod::EncodedPodRow};
use reifydb_core::interface::store::SingleVersionRangeRev;
use reifydb_model::{
	interface::catalog::queue::{
		Queue, QueueItemStatus, decode_queue_item_state, decode_queue_partition_counters,
		encode_queue_item_state, encode_queue_partition_counters,
	},
	key::{
		any::TaggedKey,
		queue::{QueueDueKey, QueueItemStateKey, QueuePartitionKey},
		row::RowKey,
	},
};
use reifydb_routine_abi::error::RoutineError;
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_transaction_api::{
	queue::scheduling::counters::{lower_counter, partition_counters_page},
	single::SingleTransaction,
	transaction::Transaction,
};
use reifydb_value::{
	util::hash::xxh3_64,
	value::{
		datetime::DateTime, duration::Duration, partition::Partition, queue::claim_count::ClaimCount,
		row_number::RowNumber,
	},
};
use tracing::{debug, instrument};

use crate::procedure::queue::claim::Lease;

const CONTENTION_RETRIES: usize = 3;

pub(crate) fn lease_due_items(
	tx: &mut Transaction<'_>,
	single: &SingleTransaction,
	queue: &Queue,
	worker: &str,
	count_max: ClaimCount,
	lease_ttl: Duration,
	now: DateTime,
) -> Result<Vec<Lease>, RoutineError> {
	let context = tx.context().clone();
	let mut leases = Vec::new();
	for range in worker_partition_walk(queue, worker) {
		let mut next = Some(range);
		while let Some(range) = next {
			let page = partition_counters_page(&context, single, range)?;
			for (partition, counters) in page.counters {
				if leases.len() >= count_max.count() as usize {
					return Ok(leases);
				}
				if counters.depth == 0 {
					continue;
				}

				let need = count_max.count() as usize - leases.len();
				leases.extend(lease_from_partition(
					tx, single, queue, partition, need, lease_ttl, now,
				)?);
			}
			next = page.next;
		}
	}

	Ok(leases)
}

fn worker_partition_walk(queue: &Queue, worker: &str) -> [EncodedKeyRange; 2] {
	let start_key = QueuePartitionKey::spread_start(queue.id, xxh3_64(worker.as_bytes()).0).encode();

	let mut from_start = QueuePartitionKey::queue_scan(queue.id).encode();
	let mut wrapped = from_start.clone();
	from_start.start = Bound::Included(start_key.clone());
	wrapped.end = Bound::Excluded(start_key);
	[from_start, wrapped]
}

fn lease_from_partition(
	tx: &mut Transaction<'_>,
	single: &SingleTransaction,
	queue: &Queue,
	partition: Partition,
	need: usize,
	lease_ttl: Duration,
	now: DateTime,
) -> Result<Vec<Lease>, RoutineError> {
	let context = tx.context().clone();
	for _ in 0..=CONTENTION_RETRIES {
		let candidates = due_candidates(&context, single, queue, partition.clone(), now, need)?;
		if candidates.is_empty() {
			return Ok(Vec::new());
		}

		let readable = readable_candidates(tx, queue, &candidates)?;
		if readable.is_empty() {
			return Ok(Vec::new());
		}

		let leases = lease_candidates(tx, single, queue, partition.clone(), &readable, lease_ttl, now)?;
		if !leases.is_empty() {
			return Ok(leases);
		}
	}

	Ok(Vec::new())
}

fn readable_candidates(
	tx: &mut Transaction<'_>,
	queue: &Queue,
	candidates: &[RowNumber],
) -> Result<Vec<RowNumber>, RoutineError> {
	let keys: Vec<TaggedKey> = candidates.iter().map(|row| RowKey::new(queue.id, *row).into()).collect();
	let stored = tx.get(&keys)?;
	let mut readable = Vec::with_capacity(candidates.len());
	for (row, stored) in candidates.iter().zip(stored) {
		if stored.is_some() {
			readable.push(*row);
		} else {
			debug!(
				queue = queue.id.0,
				item = row.0,
				"the item row is not visible to this claim yet; leaving it for a later one"
			);
		}
	}

	Ok(readable)
}

#[instrument(name = "queue::claim::scan", level = "trace", skip_all, fields(queue = queue.id.0, partition = ?partition))]
fn due_candidates(
	context: &Arc<TransactionContext>,
	single: &SingleTransaction,
	queue: &Queue,
	partition: Partition,
	now: DateTime,
	need: usize,
) -> Result<Vec<RowNumber>, RoutineError> {
	let store = single.read_store();
	let batch = SingleVersionRangeRev::range_rev_batch(
		&store,
		context,
		QueueDueKey::partition_scan(queue.id, &partition).encode(),
		need as u64,
	)?;

	Ok(batch.items
		.iter()
		.filter_map(|item| QueueDueKey::decode(&item.key))
		.take_while(|due| due.due <= now)
		.map(|due| due.row)
		.collect())
}

fn lease_candidates(
	request: &Transaction<'_>,
	single: &SingleTransaction,
	queue: &Queue,
	partition: Partition,
	candidates: &[RowNumber],
	lease_ttl: Duration,
	now: DateTime,
) -> Result<Vec<Lease>, RoutineError> {
	let lock_key = QueuePartitionKey::new(queue.id, partition.clone());
	let mut tx = single.begin_command_ranged(
		request.context(),
		[&lock_key.encode()],
		vec![
			QueueItemStateKey::partition_scan(queue.id, &partition).encode(),
			QueueDueKey::partition_scan(queue.id, &partition).encode(),
		],
	)?;

	let mut keys: Vec<TaggedKey> =
		candidates.iter().map(|row| QueueItemStateKey::new(queue.id, partition.clone(), *row).into()).collect();
	keys.push(lock_key.clone().into());
	tx.get(&keys)?;

	let mut leases = Vec::new();
	for row in candidates {
		let state_key = QueueItemStateKey::new(queue.id, partition.clone(), *row);
		let Some(stored) = tx.get(slice::from_ref(&state_key))?.remove(0) else {
			continue;
		};
		let Some(mut state) = decode_queue_item_state(EncodedPodRow::view(&stored.bytes)) else {
			continue;
		};
		if state.status != QueueItemStatus::Ready || state.due() > now {
			continue;
		}

		let due = state.due();
		let deadline = now.add_duration(&lease_ttl)?;

		state.status = QueueItemStatus::Leased;
		state.attempt += 1;
		state.lease_deadline = Some(deadline);

		tx.set(vec![(state_key.clone(), encode_queue_item_state(&state))])?;
		tx.remove(slice::from_ref(&QueueDueKey::new(queue.id, partition.clone(), due, *row)))?;

		leases.push(Lease {
			partition: partition.clone(),
			row: *row,
			attempt: state.attempt,
			deadline,
		});
	}

	if !leases.is_empty() {
		let mut counters = tx
			.get(slice::from_ref(&lock_key))?
			.remove(0)
			.map(|stored| decode_queue_partition_counters(EncodedPodRow::view(&stored.bytes)))
			.unwrap_or_default();
		counters.depth = lower_counter(queue.id, partition, "depth", counters.depth, leases.len() as u64)?;
		counters.in_flight += leases.len() as u64;
		tx.set(vec![(lock_key.clone(), encode_queue_partition_counters(&counters))])?;
		request.start_lasting_save()?;
	}

	tx.commit()?;

	Ok(leases)
}
