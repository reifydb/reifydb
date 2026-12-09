// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::tag::value_type_from_tag_byte;
use reifydb_core::interface::catalog::vtable::VTable;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext},
};

const TYPE_COUNT: usize = 25;

pub struct SystemTypes {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemTypes {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemTypes {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_types_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemTypes {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, _txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let rows = (1..=TYPE_COUNT as u8)
			.map(|i| {
				vec![
					Value::uint8(i),
					Value::utf8(value_type_from_tag_byte(i).to_string().to_lowercase()),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "name"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
