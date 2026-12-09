// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	interface::{catalog::vtable::VTable, subscription::SubscriptionPositionSampler},
	util::ioc::IocContainer,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext},
};

pub struct SystemSubscriptionPositions {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
	ioc: IocContainer,
}

impl SystemSubscriptionPositions {
	pub fn new(ioc: IocContainer) -> Self {
		Self {
			vtable: SystemCatalog::get_system_subscription_positions_table().clone(),
			exhausted: false,
			ioc,
		}
	}
}

impl BaseVTable for SystemSubscriptionPositions {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, _txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let rows = match self.ioc.try_resolve::<SubscriptionPositionSampler>() {
			Some(source) => source.all(),
			None => vec![],
		};

		let rows = rows
			.into_iter()
			.map(|row| {
				vec![
					Value::uint64(row.subscription_id.0),
					Value::uint64(row.object_id.as_u64()),
					Value::uint64(row.lag),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["subscription_id", "object_id", "lag"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
