// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	interface::catalog::{procedure::Procedure, vtable::VTable},
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};
use serde_json::to_string;

use crate::{
	CatalogStore,
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext},
};

pub struct SystemProcedureTest {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemProcedureTest {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemProcedureTest {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_procedures_test_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemProcedureTest {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let procs: Vec<_> = CatalogStore::list_procedures_all(txn)?
			.into_iter()
			.filter(|p| matches!(p, Procedure::Test { .. }))
			.collect();

		let mut ids = ColumnBuilder::with_capacity(ValueType::Uint64, procs.len());
		let mut namespace_ids = ColumnBuilder::with_capacity(ValueType::Uint64, procs.len());
		let mut names = ColumnBuilder::with_capacity(ValueType::Utf8, procs.len());
		let mut return_types = ColumnBuilder::with_capacity(ValueType::Utf8, procs.len());
		let mut bodies = ColumnBuilder::with_capacity(ValueType::Utf8, procs.len());
		let mut run_ases = ColumnBuilder::with_capacity(ValueType::Utf8, procs.len());

		for p in procs {
			let Procedure::Test {
				id,
				namespace,
				name,
				return_type,
				body,
				run_as,
				..
			} = p
			else {
				continue;
			};
			ids.push(*id);
			namespace_ids.push(namespace.0);
			names.push(name.as_str());
			return_types.push_value(match return_type {
				Some(rt) => Value::Utf8(to_string(&rt).expect("TypeConstraint serializes")),
				None => Value::none_of(ValueType::Utf8),
			});
			bodies.push(body.as_str());
			run_ases.push(run_as.as_str());
		}

		let columns = vec![
			ids.finish("id"),
			namespace_ids.finish("namespace_id"),
			names.finish("name"),
			return_types.finish("return_type"),
			bodies.finish("body"),
			run_ases.finish("run_as"),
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
