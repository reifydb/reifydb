// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::system::SystemCatalog;

const OPERATOR_TYPE_NAMES: [&str; 23] = [
	"source_inline_data",
	"source_table",
	"source_view",
	"source_flow",
	"filter",
	"map",
	"extend",
	"join",
	"aggregate",
	"union",
	"sort",
	"take",
	"distinct",
	"apply",
	"sink_ephemeral_subscription",
	"window",
	"source_ring_buffer",
	"source_series",
	"gate",
	"sink_table_view",
	"sink_ring_buffer_view",
	"sink_series_view",
	"lookup",
];

pub struct SystemOperatorTypes {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemOperatorTypes {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemOperatorTypes {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_operator_types_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemOperatorTypes {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, _txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let rows = OPERATOR_TYPE_NAMES
			.iter()
			.enumerate()
			.map(|(i, name)| vec![Value::uint8(i as u8), Value::utf8(*name)])
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "name"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

#[cfg(test)]
mod tests;
