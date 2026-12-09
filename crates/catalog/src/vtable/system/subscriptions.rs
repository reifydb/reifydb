// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	interface::catalog::{ephemeral_subscription::EphemeralSubscriptionInspectorRef, vtable::VTable},
	util::ioc::IocContainer,
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use crate::{
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext},
};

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

	fn next(&mut self, _txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let subscriptions = match self.ioc.try_resolve::<EphemeralSubscriptionInspectorRef>() {
			Some(inspector) => inspector.active_ephemeral_subscriptions(),
			None => vec![],
		};

		let mut id_col = ColumnBuilder::with_capacity(ValueType::Uint64, subscriptions.len());

		for id in subscriptions {
			id_col.push(id.0);
		}

		let columns = vec![id_col.finish("id")];

		self.exhausted = true;
		Ok(Some(Batch {
			batch: batch(columns)?,
		}))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
