// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_core::util::ioc::IocContainer;
use reifydb_model::interface::{catalog::vtable::VTable, flow::FlowUnitSampler};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::system::SystemCatalog;

pub struct SystemFlowUnits {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
	ioc: IocContainer,
}

impl SystemFlowUnits {
	pub fn new(ioc: IocContainer) -> Self {
		Self {
			vtable: SystemCatalog::get_system_flow_units_table().clone(),
			exhausted: false,
			ioc,
		}
	}
}

impl BaseVTable for SystemFlowUnits {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, _txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let rows = match self.ioc.try_resolve::<FlowUnitSampler>() {
			Some(source) => source.all(),
			None => vec![],
		};

		let rows = rows
			.into_iter()
			.map(|row| vec![Value::uint64(row.flow_id.0), Value::uint64(row.unit.0)])
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["flow_id", "unit"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
