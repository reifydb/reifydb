// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	interface::catalog::vtable::VTable,
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use crate::{
	catalog::Catalog,
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext},
};

pub struct SystemRowShapes {
	pub(crate) vtable: Arc<VTable>,
	pub(crate) catalog: Catalog,
	exhausted: bool,
}

impl SystemRowShapes {
	pub fn new(catalog: Catalog) -> Self {
		Self {
			vtable: SystemCatalog::get_system_row_shapes_table().clone(),
			catalog,
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemRowShapes {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, _txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let shapes = self.catalog.cache.list_row_shapes();

		let mut fingerprints = ColumnBuilder::with_capacity(ValueType::Uint64, shapes.len());
		let mut field_counts = ColumnBuilder::with_capacity(ValueType::Uint16, shapes.len());

		for shape in shapes {
			fingerprints.push(*shape.fingerprint());
			field_counts.push(shape.field_count() as u16);
		}

		let columns = vec![fingerprints.finish("fingerprint"), field_counts.finish("field_count")];

		self.exhausted = true;
		Ok(Some(Batch {
			batch: batch(columns)?,
		}))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
