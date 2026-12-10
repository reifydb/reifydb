// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::interface::catalog::vtable::VTable;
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

pub struct SystemSubscriptionDurable {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemSubscriptionDurable {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemSubscriptionDurable {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_subscriptions_durable_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemSubscriptionDurable {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let rows = CatalogStore::list_durable_subscriptions_all(txn)?
			.into_iter()
			.map(|subscription| {
				vec![
					Value::uint64(subscription.id.0),
					Value::uint64(subscription.namespace.0),
					Value::utf8(subscription.name),
					Value::IdentityId(subscription.owner),
					Value::uint64(subscription.view.0),
					Value::none_of(ValueType::Utf8),
					Value::none_of(ValueType::IdentityId),
					Value::none_of(ValueType::Utf8),
					Value::none_of(ValueType::DateTime),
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
				"owner_id",
				"view_id",
				"consumer_id",
				"consumer_identity",
				"worker",
				"consumer_since",
			],
			rows,
		)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
