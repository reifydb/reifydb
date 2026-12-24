// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{
	CatalogStore,
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext},
};

pub struct SystemRelationships {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemRelationships {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemRelationships {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_relationships_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemRelationships {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let rels = CatalogStore::list_relationships(txn)?;
		let rows = rels
			.into_iter()
			.map(|r| {
				let (junction_table, junction_source, junction_target) = match r.junction {
					Some(j) => (j.table.number(), j.source_column.0, j.target_column.0),
					None => (0, 0, 0),
				};
				vec![
					Value::uint64(r.id.0),
					Value::uint64(r.namespace.0),
					Value::utf8(r.name),
					Value::uint64(r.source_table.number()),
					Value::uint64(r.source_column.0),
					Value::uint64(r.target_table.number()),
					Value::uint64(r.target_column.0),
					Value::uint64(junction_table),
					Value::uint64(junction_source),
					Value::uint64(junction_target),
					Value::utf8(r.cardinality.as_str()),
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
				"source_table_id",
				"source_column_id",
				"target_table_id",
				"target_column_id",
				"junction_table_id",
				"junction_source_column_id",
				"junction_target_column_id",
				"cardinality",
			],
			rows,
		)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
