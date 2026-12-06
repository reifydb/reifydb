// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	interface::catalog::vtable::VTable,
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};

use crate::{
	CatalogStore,
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext, system::queue_stats::partition_stats},
};

pub struct SystemQueuePartitions {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemQueuePartitions {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemQueuePartitions {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_queue_partitions_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemQueuePartitions {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let queues = CatalogStore::list_queues(txn)?;

		let mut queue_ids = ColumnBuilder::with_capacity(ValueType::Uint64, queues.len());
		let mut partitions = ColumnBuilder::with_capacity(ValueType::Uint128, queues.len());
		let mut depths = ColumnBuilder::with_capacity(ValueType::Uint64, queues.len());
		let mut in_flights = ColumnBuilder::with_capacity(ValueType::Uint64, queues.len());
		let mut blocked_keys = ColumnBuilder::with_capacity(ValueType::Uint64, queues.len());
		let mut oldest_due_at = ColumnBuilder::with_capacity(ValueType::DateTime, queues.len());

		for queue in queues {
			let stats = partition_stats(txn, &queue)?;

			for partition in stats {
				queue_ids.push(queue.id.0);
				partitions.push(partition.partition.0);
				depths.push(partition.counters.depth);
				in_flights.push(partition.counters.in_flight);
				blocked_keys.push(partition.counters.blocked_keys);
				oldest_due_at.push_value(
					partition
						.oldest_due_at
						.map(Value::DateTime)
						.unwrap_or(Value::none_of(ValueType::DateTime)),
				);
			}
		}

		let columns = vec![
			queue_ids.finish("queue_id"),
			partitions.finish("partition"),
			depths.finish("depth"),
			in_flights.finish("in_flight"),
			blocked_keys.finish("blocked_keys"),
			oldest_due_at.finish("oldest_due_at"),
		];

		self.exhausted = true;
		Ok(Some(Batch {
			batch: batch(columns)?,
		}))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
