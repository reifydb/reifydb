// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, blob::Blob, value_type::ValueType},
};

use crate::{CatalogStore, system::SystemCatalog, vtable::system::queue_stats::partition_stats};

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

		let mut rows = Vec::new();
		for queue in queues {
			for partition in partition_stats(txn, &queue)? {
				rows.push(vec![
					Value::uint64(queue.id.0),
					Value::Blob(Blob::from(partition.partition.as_bytes().to_vec())),
					Value::uint64(partition.counters.depth),
					Value::uint64(partition.counters.in_flight),
					Value::uint64(partition.counters.blocked_keys),
					Value::uint64(partition.counters.dead),
					Value::uint64(partition.counters.done),
					partition
						.oldest_due_at
						.map(Value::DateTime)
						.unwrap_or(Value::none_of(ValueType::DateTime)),
				]);
			}
		}

		self.exhausted = true;
		Ok(Some(Batch::new(
			&self.vtable,
			&[
				"queue_id",
				"partition",
				"depth",
				"in_flight",
				"blocked_keys",
				"dead",
				"done",
				"oldest_due_at",
			],
			rows,
		)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
