// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_core::util::ioc::IocContainer;
use reifydb_model::interface::catalog::{ephemeral_subscription::EphemeralSubscriptionInspectorRef, vtable::VTable};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemSubscriptions {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
	ioc: IocContainer,
}

impl SystemSubscriptions {
	pub fn new(ioc: IocContainer) -> Self {
		Self {
			vtable: SystemCatalog::get_system_subscriptions_table().clone(),
			exhausted: false,
			ioc,
		}
	}
}

impl BaseVTable for SystemSubscriptions {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let subscriptions = match self.ioc.try_resolve::<EphemeralSubscriptionInspectorRef>() {
			Some(inspector) => inspector.active_ephemeral_subscriptions(),
			None => vec![],
		};

		let mut rows: Vec<Vec<Value>> = subscriptions
			.into_iter()
			.map(|id| vec![Value::uint64(id.0), Value::utf8("ephemeral")])
			.collect();
		rows.extend(CatalogStore::list_durable_subscriptions_all(txn)?
			.into_iter()
			.map(|subscription| vec![Value::uint64(subscription.id.0), Value::utf8("durable")]));

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "kind"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
