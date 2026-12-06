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
	vtable::{BaseVTable, Batch, VTableContext, system::type_constraint_text},
};

pub struct SystemRowShapeFields {
	pub(crate) vtable: Arc<VTable>,
	pub(crate) catalog: Catalog,
	exhausted: bool,
}

impl SystemRowShapeFields {
	pub fn new(catalog: Catalog) -> Self {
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

	fn next(&mut self, _txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let shapes = self.catalog.cache.list_row_shapes();

		let total_fields: usize = shapes.iter().map(|s| s.field_count()).sum();

		let mut fingerprints = ColumnBuilder::with_capacity(ValueType::Uint64, total_fields);
		let mut field_indices = ColumnBuilder::with_capacity(ValueType::Uint16, total_fields);
		let mut names = ColumnBuilder::with_capacity(ValueType::Utf8, total_fields);
		let mut types = ColumnBuilder::with_capacity(ValueType::Utf8, total_fields);
		let mut offsets = ColumnBuilder::with_capacity(ValueType::Uint32, total_fields);
		let mut sizes = ColumnBuilder::with_capacity(ValueType::Uint32, total_fields);

		for shape in shapes {
			let fingerprint = *shape.fingerprint();

			for (idx, field) in shape.fields().iter().enumerate() {
				fingerprints.push(fingerprint);
				field_indices.push(idx as u16);
				names.push(field.name.as_str());
				types.push(type_constraint_text(&field.constraint).as_str());
				offsets.push(field.offset);
				sizes.push(field.size);
			}
		}

		let columns = vec![
			fingerprints.finish("fingerprint"),
			field_indices.finish("field_index"),
			names.finish("name"),
			types.finish("type"),
			offsets.finish("offset"),
			sizes.finish("size"),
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
