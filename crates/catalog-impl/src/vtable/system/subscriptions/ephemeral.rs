// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_core::util::ioc::IocContainer;
use reifydb_model::interface::catalog::{ephemeral_subscription::EphemeralSubscriptionInspectorRef, vtable::VTable};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};

use crate::system::SystemCatalog;

pub struct SystemSubscriptionEphemeral {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
	ioc: IocContainer,
}

impl SystemSubscriptionEphemeral {
	pub fn new(ioc: IocContainer) -> Self {
		Self {
			vtable: SystemCatalog::get_system_subscriptions_ephemeral_table().clone(),
			exhausted: false,
			ioc,
		}
	}
}

impl BaseVTable for SystemSubscriptionEphemeral {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, _txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let stats = match self.ioc.try_resolve::<EphemeralSubscriptionInspectorRef>() {
			Some(inspector) => inspector.ephemeral_subscription_stats(),
			None => vec![],
		};

		let rows = stats
			.into_iter()
			.map(|row| {
				vec![
					Value::uint64(row.id.0),
					Value::uint64(row.capacity),
					Value::uint64(row.pending),
					row.overrun.map(Value::Uint16).unwrap_or(Value::none_of(ValueType::Uint16)),
					Value::bool(row.hydrating),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "capacity", "pending", "overrun", "hydrating"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
