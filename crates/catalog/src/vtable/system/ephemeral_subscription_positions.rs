// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	interface::{catalog::vtable::VTable, ephemeral_subscription::EphemeralSubscriptionPositionSampler},
	util::ioc::IocContainer,
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use crate::{
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext},
};

pub struct SystemEphemeralSubscriptionPositions {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
	ioc: IocContainer,
}

impl SystemEphemeralSubscriptionPositions {
	pub fn new(ioc: IocContainer) -> Self {
		Self {
			vtable: SystemCatalog::get_system_ephemeral_subscription_positions_table().clone(),
			exhausted: false,
			ioc,
		}
	}
}

impl BaseVTable for SystemEphemeralSubscriptionPositions {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, _txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let rows = match self.ioc.try_resolve::<EphemeralSubscriptionPositionSampler>() {
			Some(source) => source.all(),
			None => vec![],
		};

		let mut ephemeral_subscription_ids = ColumnBuilder::with_capacity(ValueType::Uint64, rows.len());
		let mut object_ids = ColumnBuilder::with_capacity(ValueType::Uint64, rows.len());
		let mut lags = ColumnBuilder::with_capacity(ValueType::Uint64, rows.len());

		for row in rows {
			ephemeral_subscription_ids.push(row.ephemeral_subscription_id.0);
			object_ids.push(row.object_id.as_u64());
			lags.push(row.lag);
		}

		let columns = vec![
			ephemeral_subscription_ids.finish("ephemeral_subscription_id"),
			object_ids.finish("object_id"),
			lags.finish("lag"),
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
