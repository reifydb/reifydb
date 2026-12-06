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
	vtable::{BaseVTable, Batch, VTableContext},
};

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

		let mut ids = ColumnBuilder::with_capacity(ValueType::Uint64, ringbuffers.len());
		let mut namespaces = ColumnBuilder::with_capacity(ValueType::Uint64, ringbuffers.len());
		let mut names = ColumnBuilder::with_capacity(ValueType::Utf8, ringbuffers.len());
		let mut capacities = ColumnBuilder::with_capacity(ValueType::Uint64, ringbuffers.len());
		let mut primary_keys = ColumnBuilder::with_capacity(ValueType::Uint64, ringbuffers.len());
		let mut times = ColumnBuilder::with_capacity(ValueType::Utf8, ringbuffers.len());
		let mut timestamps = ColumnBuilder::with_capacity(ValueType::Utf8, ringbuffers.len());

		for ringbuffer in ringbuffers {
			ids.push(ringbuffer.id.0);
			namespaces.push(ringbuffer.namespace.0);
			names.push(ringbuffer.name.as_str());
			capacities.push(ringbuffer.capacity);
			primary_keys.push_value(
				ringbuffer
					.primary_key
					.map(|pk| pk.id.0)
					.map(Value::Uint64)
					.unwrap_or(Value::none_of(ValueType::Uint64)),
			);
			times.push(ringbuffer.time.domain().as_str());
			match ringbuffer.time.ts() {
				Some(value) => timestamps.push(value),
				None => timestamps.push_none(),
			}
		}

		let columns = vec![
			ids.finish("id"),
			namespaces.finish("namespace_id"),
			names.finish("name"),
			capacities.finish("capacity"),
			primary_keys.finish("primary_key_id"),
			times.finish("time_domain"),
			timestamps.finish("time_column"),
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
