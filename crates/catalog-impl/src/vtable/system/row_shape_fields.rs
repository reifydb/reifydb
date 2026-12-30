// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{catalog::CatalogImpl, system::SystemCatalog, vtable::system::type_constraint_text};

pub struct SystemRowShapeFields {
	pub(crate) vtable: Arc<VTable>,
	pub(crate) catalog: CatalogImpl,
	exhausted: bool,
}

impl SystemRowShapeFields {
	pub fn new(catalog: CatalogImpl) -> Self {
		Self {
			vtable: SystemCatalog::get_system_row_shape_fields_table().clone(),
			catalog,
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemRowShapeFields {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let shapes = self.catalog.list_row_shapes(txn);

		let rows = shapes
			.iter()
			.flat_map(|shape| {
				let id = shape.id().0;
				shape.fields().iter().enumerate().map(move |(idx, field)| {
					vec![
						Value::uint32(id),
						Value::uint16(idx as u16),
						Value::utf8(field.name.as_str()),
						Value::utf8(type_constraint_text(&field.constraint)),
						Value::uint32(field.offset),
						Value::uint32(field.size),
					]
				})
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(
			&self.vtable,
			&["shape_id", "field_index", "name", "type", "offset", "size"],
			rows,
		)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
