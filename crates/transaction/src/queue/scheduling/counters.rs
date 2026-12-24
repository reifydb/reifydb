// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, sync::Arc};

use reifydb_codec::{key::encoded::EncodedKeyRange, row::pod::EncodedPodRow};
use reifydb_core::interface::store::SingleVersionRange;
use reifydb_model::{
	error::diagnostic::queue::counter_underflow,
	interface::catalog::{
		id::buffer::QueueId,
		queue::{QueuePartitionCounters, decode_queue_partition_counters},
	},
	key::queue::{QueueDueKey, QueueItemStateKey, QueueKeyActiveKey, QueuePartitionKey},
	return_internal_error,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::{error::ValueError, return_error, value::partition::Partition};

use crate::single::SingleTransaction;

const PARTITION_COUNTER_PAGE: u64 = 1024;

pub fn lower_counter(
	queue: QueueId,
	partition: Partition,
	counter: &'static str,
	current: u64,
	delta: u64,
) -> Result<u64, ValueError> {
	let Some(lowered) = current.checked_sub(delta) else {
		return_error!(counter_underflow(queue, partition, counter, current, delta));
	};
	Ok(lowered)
}

pub(crate) fn shift_counter(
	queue: QueueId,
	partition: Partition,
	counter: &'static str,
	current: u64,
	delta: i64,
) -> Result<u64, ValueError> {
	if delta < 0 {
		lower_counter(queue, partition, counter, current, delta.unsigned_abs())
	} else {
		Ok(current + delta.unsigned_abs())
	}
}

pub struct PartitionCounterPage {
	pub counters: Vec<(Partition, QueuePartitionCounters)>,
	pub next: Option<EncodedKeyRange>,
}

pub fn partition_counters_page(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
	range: EncodedKeyRange,
) -> Result<PartitionCounterPage, ValueError> {
	let store = single.read_store();
	let batch = SingleVersionRange::range_batch(&store, ctx, range.clone(), PARTITION_COUNTER_PAGE)?;
	let next = match (batch.has_more, batch.items.last()) {
		(true, Some(last)) => Some(EncodedKeyRange::new(Bound::Excluded(last.key.clone()), range.end)),
		_ => None,
	};
	let mut counters = Vec::with_capacity(batch.items.len());
	for item in &batch.items {
		let Some(key) = QueuePartitionKey::decode(&item.key) else {
			return_internal_error!("a queue partition scan yielded a key that is not a QueuePartitionKey");
		};
		counters.push((key.partition, decode_queue_partition_counters(EncodedPodRow::view(&item.bytes))));
	}
	Ok(PartitionCounterPage {
		counters,
		next,
	})
}

pub fn queue_partition_counters(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
	queue: QueueId,
) -> Result<Vec<(Partition, QueuePartitionCounters)>, ValueError> {
	let mut counters = Vec::new();
	let mut next = Some(QueuePartitionKey::queue_scan(queue).encode());
	while let Some(range) = next {
		let page = partition_counters_page(ctx, single, range)?;
		counters.extend(page.counters);
		next = page.next;
	}
	Ok(counters)
}

pub(crate) fn partition_ranges(queue: QueueId, partition: Partition) -> Vec<EncodedKeyRange> {
	vec![
		QueueItemStateKey::partition_scan(queue, &partition).encode(),
		QueueDueKey::partition_scan(queue, &partition).encode(),
		QueueKeyActiveKey::partition_scan(queue, &partition).encode(),
	]
}
