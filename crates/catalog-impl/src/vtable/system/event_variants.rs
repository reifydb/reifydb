// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::{sumtype::SumTypeKind, vtable::VTable};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog, vtable::system::type_constraint_text};

pub struct SystemEventVariants {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemEventVariants {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemEventVariants {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_event_variants_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemEventVariants {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let sumtypes: Vec<_> = CatalogStore::list_all_sumtypes(txn)?
			.into_iter()
			.filter(|st| st.kind == SumTypeKind::Event)
			.collect();

		let mut rows = Vec::new();
		for st in &sumtypes {
			for variant in &st.variants {
				if variant.fields.is_empty() {
					rows.push(vec![
						Value::uint64(st.id.0),
						Value::uint8(variant.tag),
						Value::utf8(variant.name.as_str()),
						Value::uint16(0u16),
						Value::none(),
						Value::none(),
						Value::none(),
					]);
				} else {
					for (idx, field) in variant.fields.iter().enumerate() {
						rows.push(vec![
							Value::uint64(st.id.0),
							Value::uint8(variant.tag),
							Value::utf8(variant.name.as_str()),
							Value::uint16(variant.fields.len() as u16),
							Value::uint16(idx as u16),
							Value::utf8(field.name.as_str()),
							Value::utf8(type_constraint_text(&field.field_type)),
						]);
					}
				}
			}
		}

		self.exhausted = true;
		Ok(Some(Batch::new(
			&self.vtable,
			&[
				"id",
				"variant_tag",
				"variant_name",
				"field_count",
				"field_index",
				"field_name",
				"field_type",
			],
			rows,
		)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
