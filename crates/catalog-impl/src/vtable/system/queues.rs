// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::{partition::declare_partition_by, vtable::VTable};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};

use crate::{
	CatalogStore,
	system::SystemCatalog,
	vtable::system::queue_stats::{earliest, partition_stats},
};

pub struct SystemQueueQueues {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemQueueQueues {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemQueueQueues {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_queues_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemQueueQueues {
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
			let mut depth = 0u64;
			let mut in_flight = 0u64;
			let mut blocked = 0u64;
			let mut dead = 0u64;
			let mut done = 0u64;
			let mut oldest = None;
			for partition in partition_stats(txn, &queue)? {
				depth += partition.counters.depth;
				in_flight += partition.counters.in_flight;
				blocked += partition.counters.blocked_keys;
				dead += partition.counters.dead;
				done += partition.counters.done;
				oldest = earliest(oldest, partition.oldest_due_at);
			}
			let (deduplicate_by, deduplicate_ttl) = match &queue.deduplicate {
				Some(deduplicate) if deduplicate.is_forever() => {
					(Value::Utf8(deduplicate.by.join(",")), Value::none())
				}
				Some(deduplicate) => {
					(Value::Utf8(deduplicate.by.join(",")), Value::Duration(deduplicate.ttl))
				}
				None => (Value::none_of(ValueType::Utf8), Value::none()),
			};
			rows.push(vec![
				Value::uint64(queue.id.0),
				Value::uint64(queue.namespace.0),
				Value::utf8(queue.name.as_str()),
				if queue.partition_by.is_empty() {
					Value::none_of(ValueType::Utf8)
				} else {
					Value::Utf8(declare_partition_by(&queue.partition_by, &queue.columns))
				},
				queue.ordered_by()
					.map(|column| Value::Utf8(column.to_string()))
					.unwrap_or(Value::none_of(ValueType::Utf8)),
				deduplicate_by,
				deduplicate_ttl,
				Value::utf8(queue.time.domain().as_str()),
				queue.time.ts().map_or(Value::none(), Value::utf8),
				Value::Uint64(depth),
				Value::Uint64(in_flight),
				Value::Uint64(blocked),
				Value::Uint64(dead),
				Value::Uint64(done),
				oldest.map(Value::DateTime).unwrap_or(Value::none_of(ValueType::DateTime)),
			]);
		}

		self.exhausted = true;
		Ok(Some(Batch::new(
			&self.vtable,
			&[
				"id",
				"namespace_id",
				"name",
				"partition_by",
				"ordered_by",
				"deduplicate_by",
				"deduplicate_ttl",
				"time_domain",
				"time_column",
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
