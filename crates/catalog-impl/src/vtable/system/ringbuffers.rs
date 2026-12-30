// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemRingBuffers {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemRingBuffers {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemRingBuffers {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_ringbuffers_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemRingBuffers {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let ringbuffers = CatalogStore::list_ringbuffers(txn)?;

		let rows = ringbuffers
			.into_iter()
			.map(|ringbuffer| {
				vec![
					Value::uint64(ringbuffer.id.number()),
					Value::uint64(ringbuffer.namespace.0),
					Value::utf8(ringbuffer.name.as_str()),
					Value::uint64(ringbuffer.capacity),
					ringbuffer
						.primary_key
						.as_ref()
						.map(|pk| pk.id.0)
						.map(Value::Uint64)
						.unwrap_or(Value::none_of(ValueType::Uint64)),
					Value::utf8(ringbuffer.time.domain().as_str()),
					ringbuffer.time.ts().map_or(Value::none(), Value::utf8),
					Value::utf8(ringbuffer.id.durability().as_str()),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(
			&self.vtable,
			&[
				"id",
				"namespace_id",
				"name",
				"capacity",
				"primary_key_id",
				"time_domain",
				"time_column",
				"durability",
			],
			rows,
		)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
