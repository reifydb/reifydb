// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemWindowedViewGroupMembers {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemWindowedViewGroupMembers {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemWindowedViewGroupMembers {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_windowed_view_group_members_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemWindowedViewGroupMembers {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let rows = CatalogStore::list_windowed_view_groups_all(txn)?
			.into_iter()
			.flat_map(|group| {
				let group_id = group.id.0;
				group.members
					.into_iter()
					.map(move |member| vec![Value::uint64(group_id), Value::uint64(member.0)])
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["group_id", "view_id"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
